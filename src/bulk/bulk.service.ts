import {
  BadRequestException,
  ConflictException,
  Injectable,
  NotFoundException,
} from '@nestjs/common';
import { PoolClient } from 'pg';
import { hashRequest } from '../common/hash';
import { config } from '../config';
import { pool, withTransaction } from '../db/pool';
import { BulkFilterDto, CreateBulkMoveDto } from './dto';

type JobRow = {
  id: string;
  workspace_id: string;
  idempotency_key: string;
  request_hash: string;
  filter: BulkFilterDto;
  to_stage_id: string;
  status: string;
  snapshot_complete: boolean;
  total_count: number;
  last_error: string | null;
  attempt_count: number;
  worker_id: string | null;
  heartbeat_at: Date | null;
  created_at: Date;
  updated_at: Date;
  started_at: Date | null;
  completed_at: Date | null;
};

@Injectable()
export class BulkService {
  async createJob(
    workspaceId: string,
    idempotencyKey: string,
    dto: CreateBulkMoveDto,
  ) {
    if (!idempotencyKey) {
      throw new BadRequestException('Idempotency-Key header is required');
    }

    await this.assertStage(workspaceId, dto.toStageId);
    if (dto.filter.stageId) {
      await this.assertStage(workspaceId, dto.filter.stageId);
    }

    const requestHash = hashRequest({
      filter: dto.filter ?? {},
      toStageId: dto.toStageId,
    });

    const job = await withTransaction(async (client) => {
      const inserted = await client.query<JobRow>(
        `INSERT INTO bulk_jobs
           (workspace_id, idempotency_key, request_hash, filter, to_stage_id, status)
         VALUES ($1, $2, $3, $4::jsonb, $5, 'queued')
         ON CONFLICT (workspace_id, idempotency_key) DO NOTHING
         RETURNING *`,
        [
          workspaceId,
          idempotencyKey,
          requestHash,
          JSON.stringify(dto.filter ?? {}),
          dto.toStageId,
        ],
      );

      if (inserted.rowCount && inserted.rows[0]) {
        await this.snapshotJob(client, inserted.rows[0]);
        const refreshed = await client.query<JobRow>(
          `SELECT * FROM bulk_jobs WHERE id = $1`,
          [inserted.rows[0].id],
        );
        return refreshed.rows[0];
      }

      const existing = await client.query<JobRow>(
        `SELECT * FROM bulk_jobs
         WHERE workspace_id = $1 AND idempotency_key = $2
         FOR UPDATE`,
        [workspaceId, idempotencyKey],
      );
      const row = existing.rows[0];
      if (!row) {
        throw new ConflictException('Idempotency race, retry the same request');
      }
      if (row.request_hash !== requestHash) {
        throw new ConflictException(
          'Idempotency-Key was reused with a different payload',
        );
      }
      if (!row.snapshot_complete && row.status !== 'failed') {
        await this.snapshotJob(client, row);
        const refreshed = await client.query<JobRow>(
          `SELECT * FROM bulk_jobs WHERE id = $1`,
          [row.id],
        );
        return refreshed.rows[0];
      }
      return row;
    });

    return this.toAccepted(job);
  }

  async getJob(workspaceId: string, jobId: string) {
    const jobResult = await pool.query<JobRow>(
      `SELECT * FROM bulk_jobs WHERE id = $1 AND workspace_id = $2`,
      [jobId, workspaceId],
    );
    if (jobResult.rowCount === 0) {
      throw new NotFoundException('Job not found');
    }
    const job = jobResult.rows[0];
    const counts = await this.itemCounts(job.id);
    const processed = counts.moved + counts.skipped + counts.failed;
    const heartbeatAgeMs = job.heartbeat_at
      ? Date.now() - new Date(job.heartbeat_at).getTime()
      : null;
    const stuck =
      job.status === 'processing' &&
      heartbeatAgeMs !== null &&
      heartbeatAgeMs > config.heartbeatStaleMs;

    return {
      jobId: job.id,
      status: job.status,
      snapshotComplete: job.snapshot_complete,
      total: counts.total,
      pending: counts.pending,
      processed,
      moved: counts.moved,
      skipped: counts.skipped,
      failed: counts.failed,
      percent:
        counts.total === 0
          ? job.status === 'completed'
            ? 100
            : 0
          : Math.floor((processed / counts.total) * 100),
      lastError: job.last_error,
      heartbeatAt: job.heartbeat_at,
      stuck,
      createdAt: job.created_at,
      startedAt: job.started_at,
      completedAt: job.completed_at,
    };
  }

  async snapshotJob(client: PoolClient, job: JobRow): Promise<void> {
    if (job.snapshot_complete) {
      return;
    }

    const filter = job.filter ?? {};
    const matched = await client.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count
       FROM opportunities o
       WHERE o.workspace_id = $1
         AND ($2::uuid IS NULL OR o.stage_id = $2)
         AND ($3::text IS NULL OR o.owner_id = $3)
         AND ($4::text IS NULL OR o.status = $4)
         AND ($5::numeric IS NULL OR o.value >= $5)
         AND ($6::numeric IS NULL OR o.value <= $6)
         AND ($7::timestamptz IS NULL OR o.created_at >= $7)
         AND ($8::timestamptz IS NULL OR o.created_at <= $8)`,
      [
        job.workspace_id,
        filter.stageId ?? null,
        filter.ownerId ?? null,
        filter.status ?? null,
        filter.minValue ?? null,
        filter.maxValue ?? null,
        filter.createdFrom ?? null,
        filter.createdTo ?? null,
      ],
    );

    const matchCount = Number(matched.rows[0].count);
    if (matchCount > config.bulkLimit) {
      await client.query(
        `UPDATE bulk_jobs
         SET status = 'failed',
             last_error = $2,
             snapshot_complete = true,
             updated_at = now(),
             completed_at = now()
         WHERE id = $1`,
        [job.id, `Filter matched ${matchCount} opportunities; limit is ${config.bulkLimit}`],
      );
      return;
    }

    await client.query(
      `INSERT INTO bulk_job_items
         (job_id, opportunity_id, from_stage_id, from_version, status)
       SELECT $1, o.id, o.stage_id, o.version, 'pending'
       FROM opportunities o
       WHERE o.workspace_id = $2
         AND o.stage_id <> $3
         AND ($4::uuid IS NULL OR o.stage_id = $4)
         AND ($5::text IS NULL OR o.owner_id = $5)
         AND ($6::text IS NULL OR o.status = $6)
         AND ($7::numeric IS NULL OR o.value >= $7)
         AND ($8::numeric IS NULL OR o.value <= $8)
         AND ($9::timestamptz IS NULL OR o.created_at >= $9)
         AND ($10::timestamptz IS NULL OR o.created_at <= $10)
       ON CONFLICT DO NOTHING`,
      [
        job.id,
        job.workspace_id,
        job.to_stage_id,
        filter.stageId ?? null,
        filter.ownerId ?? null,
        filter.status ?? null,
        filter.minValue ?? null,
        filter.maxValue ?? null,
        filter.createdFrom ?? null,
        filter.createdTo ?? null,
      ],
    );

    const total = await client.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM bulk_job_items WHERE job_id = $1`,
      [job.id],
    );

    await client.query(
      `UPDATE bulk_jobs
       SET snapshot_complete = true,
           total_count = $2,
           status = CASE WHEN $2 = 0 THEN 'completed' ELSE status END,
           completed_at = CASE WHEN $2 = 0 THEN now() ELSE completed_at END,
           updated_at = now()
       WHERE id = $1`,
      [job.id, Number(total.rows[0].count)],
    );
  }

  async itemCounts(jobId: string) {
    const result = await pool.query<{
      total: string;
      pending: string;
      moved: string;
      skipped: string;
      failed: string;
    }>(
      `SELECT
         COUNT(*)::text AS total,
         COUNT(*) FILTER (WHERE status = 'pending')::text AS pending,
         COUNT(*) FILTER (WHERE status = 'moved')::text AS moved,
         COUNT(*) FILTER (WHERE status = 'skipped')::text AS skipped,
         COUNT(*) FILTER (WHERE status = 'failed')::text AS failed
       FROM bulk_job_items
       WHERE job_id = $1`,
      [jobId],
    );
    const row = result.rows[0];
    return {
      total: Number(row.total),
      pending: Number(row.pending),
      moved: Number(row.moved),
      skipped: Number(row.skipped),
      failed: Number(row.failed),
    };
  }

  private async assertStage(workspaceId: string, stageId: string) {
    const result = await pool.query(
      `SELECT id FROM stages WHERE id = $1 AND workspace_id = $2`,
      [stageId, workspaceId],
    );
    if (result.rowCount === 0) {
      throw new BadRequestException('Stage not found in workspace');
    }
  }

  private toAccepted(job: JobRow) {
    return {
      jobId: job.id,
      status: job.status,
      total: job.total_count,
    };
  }
}
