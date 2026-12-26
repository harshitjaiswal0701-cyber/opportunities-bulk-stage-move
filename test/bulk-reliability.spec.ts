import { config } from '../src/config';
import { pool } from '../src/db/pool';
import {
  countTransitions,
  createFixture,
  request,
  startTestApp,
  stopTestApp,
  TestApp,
  waitForJob,
} from './helpers';

describe('bulk stage move reliability', () => {
  let testApp: TestApp;

  beforeAll(async () => {
    testApp = await startTestApp();
  });

  afterAll(async () => {
    await stopTestApp(testApp);
    await pool.end();
  });

  it('retries the same idempotent request and returns the same job, never 409', async () => {
    const { workspaceId, stageIds } = await createFixture(80);
    const key = `idem-${workspaceId}`;
    const body = {
      filter: { stageId: stageIds[0] },
      toStageId: stageIds[1],
    };

    const first = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': key },
      body,
    });
    const second = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': key },
      body,
    });

    expect(first.status).toBe(202);
    expect(second.status).toBe(202);
    expect(second.body.jobId).toBe(first.body.jobId);

    const jobs = await pool.query(
      `SELECT COUNT(*)::int AS count FROM bulk_jobs WHERE workspace_id = $1`,
      [workspaceId],
    );
    expect(jobs.rows[0].count).toBe(1);
  });

  it('accepts concurrent identical submissions as one job', async () => {
    const { workspaceId, stageIds } = await createFixture(60);
    const key = `concurrent-${workspaceId}`;
    const body = {
      filter: { stageId: stageIds[0] },
      toStageId: stageIds[2],
    };

    const results = await Promise.all(
      Array.from({ length: 8 }, () =>
        request(testApp.baseUrl, '/bulk-stage-moves', {
          method: 'POST',
          workspaceId,
          headers: { 'idempotency-key': key },
          body,
        }),
      ),
    );

    expect(results.every((result) => result.status === 202)).toBe(true);
    expect(new Set(results.map((result) => result.body.jobId)).size).toBe(1);
  });

  it('returns 409 only when the same key is reused with a different payload', async () => {
    const { workspaceId, stageIds } = await createFixture(20);
    const key = `conflict-${workspaceId}`;

    const first = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': key },
      body: { filter: { stageId: stageIds[0] }, toStageId: stageIds[1] },
    });
    const conflict = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': key },
      body: { filter: { stageId: stageIds[0] }, toStageId: stageIds[2] },
    });

    expect(first.status).toBe(202);
    expect(conflict.status).toBe(409);
  });

  it('resumes after a worker crash without double-applying moves', async () => {
    const { workspaceId, stageIds } = await createFixture(400);
    await testApp.worker.stop();
    const created = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': `resume-${workspaceId}` },
      body: { filter: { stageId: stageIds[0] }, toStageId: stageIds[1] },
    });
    expect(created.status).toBe(202);
    testApp.worker.start();

    const partial = await waitForJob(
      testApp.baseUrl,
      workspaceId,
      created.body.jobId,
      (job) => job.moved > 0 && job.pending > 0,
    );
    expect(partial.moved).toBeGreaterThan(0);

    await testApp.worker.stop();
    await pool.query(
      `UPDATE bulk_jobs
       SET heartbeat_at = now() - interval '10 seconds', status = 'processing'
       WHERE id = $1`,
      [created.body.jobId],
    );

    const mid = await request(
      testApp.baseUrl,
      `/bulk-stage-moves/${created.body.jobId}`,
      { workspaceId },
    );
    expect(mid.body.pending).toBeGreaterThan(0);
    expect(mid.body.moved).toBeGreaterThan(0);

    testApp.worker.start();
    const done = await waitForJob(
      testApp.baseUrl,
      workspaceId,
      created.body.jobId,
      (job) => job.status === 'completed',
    );

    expect(done.pending).toBe(0);
    expect(done.moved + done.skipped).toBe(done.total);

    const transitions = await countTransitions(workspaceId, created.body.jobId);
    expect(transitions).toBe(done.moved);

    const dupes = await pool.query(
      `SELECT opportunity_id, COUNT(*)
       FROM transitions
       WHERE job_id = $1
       GROUP BY opportunity_id
       HAVING COUNT(*) > 1`,
      [created.body.jobId],
    );
    expect(dupes.rowCount).toBe(0);
  });

  it('marks a stale job failed once it has exhausted MAX_JOB_ATTEMPTS', async () => {
    const { workspaceId, stageIds } = await createFixture(40);
    await testApp.worker.stop();

    const created = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': `exhausted-${workspaceId}` },
      body: { filter: { stageId: stageIds[0] }, toStageId: stageIds[1] },
    });
    expect(created.status).toBe(202);

    // Simulate a worker that was hard-killed (SIGKILL) on its final allowed attempt.
    await pool.query(
      `UPDATE bulk_jobs
       SET status = 'processing',
           attempt_count = $2,
           worker_id = 'dead-worker',
           heartbeat_at = now() - interval '10 seconds'
       WHERE id = $1`,
      [created.body.jobId, config.maxJobAttempts],
    );

    const stale = await request(
      testApp.baseUrl,
      `/bulk-stage-moves/${created.body.jobId}`,
      { workspaceId },
    );
    expect(stale.body.status).toBe('processing');
    expect(stale.body.stuck).toBe(true);

    testApp.worker.start();
    const failed = await waitForJob(
      testApp.baseUrl,
      workspaceId,
      created.body.jobId,
      (job) => job.status === 'failed',
    );

    expect(failed.status).toBe('failed');
    expect(failed.lastError).not.toBeNull();
    expect(failed.lastError).toContain('maximum worker attempts');
    expect(failed.stuck).toBe(false);
    expect(failed.completedAt).not.toBeNull();

    const row = await pool.query(
      `SELECT status, worker_id, attempt_count FROM bulk_jobs WHERE id = $1`,
      [created.body.jobId],
    );
    expect(row.rows[0].status).toBe('failed');
    expect(row.rows[0].worker_id).toBeNull();
    expect(row.rows[0].attempt_count).toBe(config.maxJobAttempts);

    // The job must stay failed and must not have moved any opportunities.
    await new Promise((resolve) => setTimeout(resolve, 500));
    const later = await request(
      testApp.baseUrl,
      `/bulk-stage-moves/${created.body.jobId}`,
      { workspaceId },
    );
    expect(later.body.status).toBe('failed');
    expect(later.body.moved).toBe(0);
  });

  it('does not overwrite a manual move that happens during the bulk job', async () => {
    const { workspaceId, stageIds } = await createFixture(120);
    const listed = await request(
      testApp.baseUrl,
      `/stages/${stageIds[0]}/opportunities?limit=1`,
      { workspaceId },
    );
    const victim = listed.body.items[0];

    await testApp.worker.stop();
    const created = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': `manual-${workspaceId}` },
      body: { filter: { stageId: stageIds[0] }, toStageId: stageIds[1] },
    });

    const moved = await request(
      testApp.baseUrl,
      `/opportunities/${victim.id}/move`,
      {
        method: 'POST',
        workspaceId,
        body: { toStageId: stageIds[3] },
      },
    );
    expect(moved.status).toBe(201);
    testApp.worker.start();

    const done = await waitForJob(
      testApp.baseUrl,
      workspaceId,
      created.body.jobId,
      (job) => job.status === 'completed',
    );
    expect(done.skipped).toBeGreaterThan(0);

    const current = await pool.query(
      `SELECT stage_id FROM opportunities WHERE id = $1`,
      [victim.id],
    );
    expect(current.rows[0].stage_id).toBe(stageIds[3]);
  });

  it('keeps workspace data isolated', async () => {
    const a = await createFixture(40);
    const b = await createFixture(40);

    const beforeB = await pool.query(
      `SELECT COUNT(*)::int AS count FROM opportunities WHERE workspace_id = $1 AND stage_id = $2`,
      [b.workspaceId, b.stageIds[0]],
    );

    const created = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId: a.workspaceId,
      headers: { 'idempotency-key': `iso-${a.workspaceId}` },
      body: { filter: { stageId: a.stageIds[0] }, toStageId: a.stageIds[1] },
    });
    await waitForJob(
      testApp.baseUrl,
      a.workspaceId,
      created.body.jobId,
      (job) => job.status === 'completed',
    );

    const afterB = await pool.query(
      `SELECT COUNT(*)::int AS count FROM opportunities WHERE workspace_id = $1 AND stage_id = $2`,
      [b.workspaceId, b.stageIds[0]],
    );
    expect(afterB.rows[0].count).toBe(beforeB.rows[0].count);
  });

  it('rejects an unknown filter field instead of moving the whole workspace', async () => {
    const { workspaceId, stageIds } = await createFixture(40);
    const before = await pool.query(
      `SELECT COUNT(*)::int AS count FROM opportunities
       WHERE workspace_id = $1 AND stage_id = $2`,
      [workspaceId, stageIds[0]],
    );

    const rejected = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': `typo-${workspaceId}` },
      body: { filter: { stage: stageIds[0] }, toStageId: stageIds[1] },
    });

    expect(rejected.status).toBe(400);

    const jobs = await pool.query(
      `SELECT COUNT(*)::int AS count FROM bulk_jobs WHERE workspace_id = $1`,
      [workspaceId],
    );
    expect(jobs.rows[0].count).toBe(0);

    const after = await pool.query(
      `SELECT COUNT(*)::int AS count FROM opportunities
       WHERE workspace_id = $1 AND stage_id = $2`,
      [workspaceId, stageIds[0]],
    );
    expect(after.rows[0].count).toBe(before.rows[0].count);
  });

  it('returns 400 when the bulk filter is missing', async () => {
    const { workspaceId, stageIds } = await createFixture(8);
    const res = await request(testApp.baseUrl, '/bulk-stage-moves', {
      method: 'POST',
      workspaceId,
      headers: { 'idempotency-key': `nofilter-${workspaceId}` },
      body: { toStageId: stageIds[1] },
    });
    expect(res.status).toBe(400);
  });

  it('returns 400 for non-UUID path ids', async () => {
    const { workspaceId, stageIds } = await createFixture(4);

    const move = await request(testApp.baseUrl, '/opportunities/abc/move', {
      method: 'POST',
      workspaceId,
      body: { toStageId: stageIds[1] },
    });
    const list = await request(testApp.baseUrl, '/stages/abc/opportunities', {
      workspaceId,
    });
    const job = await request(testApp.baseUrl, '/bulk-stage-moves/abc', {
      workspaceId,
    });

    expect(move.status).toBe(400);
    expect(list.status).toBe(400);
    expect(job.status).toBe(400);
  });
});
