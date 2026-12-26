import {
  BadRequestException,
  Injectable,
  NotFoundException,
} from '@nestjs/common';
import { pool, withTransaction } from '../db/pool';
import { CreateOpportunityDto } from './dto';

@Injectable()
export class OpportunitiesService {
  async create(workspaceId: string, dto: CreateOpportunityDto) {
    await this.assertStage(workspaceId, dto.stageId);
    const result = await pool.query(
      `INSERT INTO opportunities (workspace_id, name, value, status, owner_id, stage_id)
       VALUES ($1, $2, $3, $4, $5, $6)
       RETURNING *`,
      [workspaceId, dto.name, dto.value, dto.status, dto.ownerId, dto.stageId],
    );
    return this.mapOpportunity(result.rows[0]);
  }

  async move(workspaceId: string, opportunityId: string, toStageId: string) {
    await this.assertStage(workspaceId, toStageId);

    return withTransaction(async (client) => {
      const current = await client.query(
        `SELECT * FROM opportunities
         WHERE id = $1 AND workspace_id = $2
         FOR UPDATE`,
        [opportunityId, workspaceId],
      );
      if (current.rowCount === 0) {
        throw new NotFoundException('Opportunity not found');
      }

      const row = current.rows[0];
      if (row.stage_id === toStageId) {
        return this.mapOpportunity(row);
      }

      const updated = await client.query(
        `UPDATE opportunities
         SET stage_id = $1, version = version + 1, updated_at = now()
         WHERE id = $2 AND workspace_id = $3
         RETURNING *`,
        [toStageId, opportunityId, workspaceId],
      );

      await client.query(
        `INSERT INTO transitions
           (workspace_id, opportunity_id, from_stage_id, to_stage_id, source)
         VALUES ($1, $2, $3, $4, 'manual')`,
        [workspaceId, opportunityId, row.stage_id, toStageId],
      );

      return this.mapOpportunity(updated.rows[0]);
    });
  }

  async listByStage(
    workspaceId: string,
    stageId: string,
    cursor: string | undefined,
    limit = 50,
  ) {
    await this.assertStage(workspaceId, stageId);
    const pageSize = Math.min(Math.max(limit, 1), 200);
    const result = await pool.query(
      `SELECT * FROM opportunities
       WHERE workspace_id = $1
         AND stage_id = $2
         AND ($3::uuid IS NULL OR id > $3)
       ORDER BY id
       LIMIT $4`,
      [workspaceId, stageId, cursor ?? null, pageSize + 1],
    );

    const rows = result.rows.slice(0, pageSize).map((row) => this.mapOpportunity(row));
    const nextCursor =
      result.rows.length > pageSize ? rows[rows.length - 1]?.id ?? null : null;
    return { items: rows, nextCursor };
  }

  async assertStage(workspaceId: string, stageId: string) {
    const result = await pool.query(
      `SELECT id FROM stages WHERE id = $1 AND workspace_id = $2`,
      [stageId, workspaceId],
    );
    if (result.rowCount === 0) {
      throw new BadRequestException('Stage not found in workspace');
    }
  }

  private mapOpportunity(row: Record<string, unknown>) {
    return {
      id: row.id,
      workspaceId: row.workspace_id,
      name: row.name,
      value: Number(row.value),
      status: row.status,
      ownerId: row.owner_id,
      stageId: row.stage_id,
      version: row.version,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }
}
