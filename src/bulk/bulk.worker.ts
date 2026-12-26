import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { config } from '../config';
import { pool, withTransaction } from '../db/pool';
import { BulkService } from './bulk.service';

type ClaimedJob = {
  id: string;
  workspace_id: string;
  to_stage_id: string;
  snapshot_complete: boolean;
  attempt_count: number;
  filter: Record<string, unknown>;
  status: string;
};

@Injectable()
export class BulkWorker implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(BulkWorker.name);
  private running = false;
  private loopPromise: Promise<void> | null = null;
  private activeJobs = 0;

  constructor(private readonly bulk: BulkService) {}

  onModuleInit() {
    if (config.workerEnabled) {
      this.start();
    }
  }

  async onModuleDestroy() {
    await this.stop();
  }

  start() {
    if (this.running) {
      return;
    }
    this.running = true;
    this.loopPromise = this.loop();
  }

  async stop() {
    this.running = false;
    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }
  }

  private async loop() {
    while (this.running) {
      try {
        await this.reclaimStaleJobs();
        if (this.activeJobs < config.maxGlobalJobs) {
          const job = await this.claimJob();
          if (job) {
            this.activeJobs += 1;
            void this.runJob(job).finally(() => {
              this.activeJobs -= 1;
            });
            continue;
          }
        }
      } catch (error) {
        this.logger.error('Worker loop error', error as Error);
      }
      await sleep(config.pollIntervalMs);
    }

    while (this.activeJobs > 0) {
      await sleep(25);
    }
  }

  private async reclaimStaleJobs() {
    // Stale jobs that already used up every attempt can never be claimed again
    // (claimJob requires attempt_count < MAX_JOB_ATTEMPTS), so fail them visibly.
    await pool.query(
      `UPDATE bulk_jobs
       SET status = 'failed',
           completed_at = now(),
           last_error = 'Job exceeded maximum worker attempts after repeated worker crashes or timeouts',
           worker_id = NULL,
           updated_at = now()
       WHERE status = 'processing'
         AND heartbeat_at < now() - ($1::text || ' milliseconds')::interval
         AND attempt_count >= $2`,
      [config.heartbeatStaleMs, config.maxJobAttempts],
    );

    await pool.query(
      `UPDATE bulk_jobs
       SET status = 'queued',
           worker_id = NULL,
           updated_at = now()
       WHERE status = 'processing'
         AND heartbeat_at < now() - ($1::text || ' milliseconds')::interval
         AND attempt_count < $2`,
      [config.heartbeatStaleMs, config.maxJobAttempts],
    );
  }

  private async claimJob(): Promise<ClaimedJob | null> {
    const result = await pool.query<ClaimedJob>(
      `WITH candidate AS (
         SELECT j.id
         FROM bulk_jobs j
         WHERE (
             j.status = 'queued'
             OR (
               j.status = 'processing'
               AND j.heartbeat_at < now() - ($1::text || ' milliseconds')::interval
             )
           )
           AND j.attempt_count < $2
           AND NOT EXISTS (
             SELECT 1
             FROM bulk_jobs other
             WHERE other.workspace_id = j.workspace_id
               AND other.id <> j.id
               AND other.status = 'processing'
               AND other.heartbeat_at >= now() - ($1::text || ' milliseconds')::interval
           )
         ORDER BY j.created_at
         FOR UPDATE SKIP LOCKED
         LIMIT 1
       )
       UPDATE bulk_jobs b
       SET status = 'processing',
           worker_id = $3,
           heartbeat_at = now(),
           started_at = COALESCE(b.started_at, now()),
           attempt_count = b.attempt_count + 1,
           updated_at = now()
       WHERE b.id = (SELECT id FROM candidate)
       RETURNING b.id, b.workspace_id, b.to_stage_id, b.snapshot_complete,
                 b.attempt_count, b.filter, b.status`,
      [config.heartbeatStaleMs, config.maxJobAttempts, config.workerId],
    );
    return result.rows[0] ?? null;
  }

  private async runJob(job: ClaimedJob) {
    try {
      if (!job.snapshot_complete) {
        await withTransaction(async (client) => {
          const current = await client.query(
            `SELECT * FROM bulk_jobs WHERE id = $1 FOR UPDATE`,
            [job.id],
          );
          await this.bulk.snapshotJob(client, current.rows[0]);
        });
      }

      while (this.running) {
        await this.heartbeat(job.id);
        const processed = await this.processChunk(job);
        if (processed === 0) {
          await this.finishIfDone(job.id);
          return;
        }
        if (config.chunkPauseMs > 0) {
          await sleep(config.chunkPauseMs);
        }
      }

      await pool.query(
        `UPDATE bulk_jobs
         SET status = 'queued', worker_id = NULL, updated_at = now()
         WHERE id = $1 AND status = 'processing'`,
        [job.id],
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      this.logger.error(`Job ${job.id} failed transiently: ${message}`);
      const failedPermanently = job.attempt_count >= config.maxJobAttempts;
      await pool.query(
        `UPDATE bulk_jobs
         SET status = $2,
             last_error = $3,
             worker_id = NULL,
             updated_at = now(),
             completed_at = CASE WHEN $2 = 'failed' THEN now() ELSE completed_at END
         WHERE id = $1`,
        [job.id, failedPermanently ? 'failed' : 'queued', message],
      );
      if (!failedPermanently) {
        await sleep(Math.min(1000 * job.attempt_count, 5000));
      }
    }
  }

  private async processChunk(job: ClaimedJob): Promise<number> {
    return withTransaction(async (client) => {
      const items = await client.query<{
        opportunity_id: string;
        from_stage_id: string;
        from_version: number;
      }>(
        `SELECT opportunity_id, from_stage_id, from_version
         FROM bulk_job_items
         WHERE job_id = $1 AND status = 'pending'
         ORDER BY opportunity_id
         LIMIT $2
         FOR UPDATE SKIP LOCKED`,
        [job.id, config.chunkSize],
      );

      if (items.rowCount === 0) {
        return 0;
      }

      for (const item of items.rows) {
        const updated = await client.query(
          `UPDATE opportunities
           SET stage_id = $1,
               version = version + 1,
               updated_at = now()
           WHERE id = $2
             AND workspace_id = $3
             AND stage_id = $4
             AND version = $5
           RETURNING id`,
          [
            job.to_stage_id,
            item.opportunity_id,
            job.workspace_id,
            item.from_stage_id,
            item.from_version,
          ],
        );

        if (updated.rowCount && updated.rows[0]) {
          await client.query(
            `INSERT INTO transitions
               (workspace_id, opportunity_id, from_stage_id, to_stage_id, source, job_id)
             VALUES ($1, $2, $3, $4, 'bulk', $5)`,
            [
              job.workspace_id,
              item.opportunity_id,
              item.from_stage_id,
              job.to_stage_id,
              job.id,
            ],
          );
          await client.query(
            `UPDATE bulk_job_items
             SET status = 'moved', processed_at = now()
             WHERE job_id = $1 AND opportunity_id = $2`,
            [job.id, item.opportunity_id],
          );
          continue;
        }

        const current = await client.query<{
          stage_id: string;
          version: number;
        }>(
          `SELECT stage_id, version FROM opportunities
           WHERE id = $1 AND workspace_id = $2`,
          [item.opportunity_id, job.workspace_id],
        );

        let reason = 'missing';
        if (current.rowCount && current.rows[0]) {
          if (current.rows[0].stage_id === job.to_stage_id) {
            reason = 'already_in_target';
          } else if (current.rows[0].version !== item.from_version) {
            reason = 'concurrent_edit';
          } else {
            reason = 'stage_changed';
          }
        }

        await client.query(
          `UPDATE bulk_job_items
           SET status = 'skipped', skip_reason = $3, processed_at = now()
           WHERE job_id = $1 AND opportunity_id = $2`,
          [job.id, item.opportunity_id, reason],
        );
      }

      await client.query(
        `UPDATE bulk_jobs SET heartbeat_at = now(), updated_at = now() WHERE id = $1`,
        [job.id],
      );

      return items.rowCount ?? 0;
    });
  }

  private async finishIfDone(jobId: string) {
    const counts = await this.bulk.itemCounts(jobId);
    if (counts.pending > 0) {
      return;
    }
    await pool.query(
      `UPDATE bulk_jobs
       SET status = 'completed',
           worker_id = NULL,
           heartbeat_at = now(),
           completed_at = now(),
           updated_at = now()
       WHERE id = $1 AND snapshot_complete = true`,
      [jobId],
    );
  }

  private async heartbeat(jobId: string) {
    await pool.query(
      `UPDATE bulk_jobs SET heartbeat_at = now(), updated_at = now() WHERE id = $1`,
      [jobId],
    );
  }
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
