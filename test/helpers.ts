import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { randomUUID } from 'crypto';
import { AppModule } from '../src/app.module';
import { BulkWorker } from '../src/bulk/bulk.worker';
import { createValidationPipe } from '../src/common/validation';
import { migrate } from '../src/db/migrate';
import { pool } from '../src/db/pool';
import { seedWorkspace } from '../src/db/seed';

export type TestApp = {
  app: INestApplication;
  worker: BulkWorker;
  baseUrl: string;
};

export async function startTestApp(): Promise<TestApp> {
  process.env.WORKER_ENABLED = 'true';
  process.env.CHUNK_SIZE = process.env.CHUNK_SIZE ?? '20';
  process.env.CHUNK_PAUSE_MS = process.env.CHUNK_PAUSE_MS ?? '15';
  process.env.HEARTBEAT_STALE_MS = process.env.HEARTBEAT_STALE_MS ?? '1000';
  process.env.DATABASE_URL =
    process.env.DATABASE_URL ??
    'postgres://app:app@localhost:5433/opportunities_test';
  await migrate();
  const moduleRef = await Test.createTestingModule({
    imports: [AppModule],
  }).compile();

  const app = moduleRef.createNestApplication();
  app.useGlobalPipes(createValidationPipe());
  await app.listen(0);
  const server = app.getHttpServer();
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : 3000;
  return {
    app,
    worker: app.get(BulkWorker),
    baseUrl: `http://127.0.0.1:${port}`,
  };
}

export async function stopTestApp(testApp: TestApp) {
  await testApp.worker.stop();
  await testApp.app.close();
}

export async function createFixture(opportunityCount: number) {
  const workspaceId = randomUUID();
  const { stageIds } = await seedWorkspace({
    name: `test-${workspaceId}`,
    opportunityCount,
    owners: 3,
    workspaceId,
  });
  return { workspaceId, stageIds };
}

export async function request(
  baseUrl: string,
  path: string,
  opts: {
    method?: string;
    workspaceId: string;
    body?: unknown;
    headers?: Record<string, string>;
  },
) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: opts.method ?? 'GET',
    headers: {
      'content-type': 'application/json',
      'x-workspace-id': opts.workspaceId,
      ...(opts.headers ?? {}),
    },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const text = await response.text();
  const json = text ? JSON.parse(text) : null;
  return { status: response.status, body: json };
}

export async function waitForJob(
  baseUrl: string,
  workspaceId: string,
  jobId: string,
  predicate: (job: any) => boolean,
  timeoutMs = 30000,
) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const res = await request(baseUrl, `/bulk-stage-moves/${jobId}`, {
      workspaceId,
    });
    if (res.status === 200 && predicate(res.body)) {
      return res.body;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`Timed out waiting for job ${jobId}`);
}

export async function countTransitions(workspaceId: string, jobId?: string) {
  const result = jobId
    ? await pool.query(
        `SELECT COUNT(*)::int AS count FROM transitions WHERE workspace_id = $1 AND job_id = $2`,
        [workspaceId, jobId],
      )
    : await pool.query(
        `SELECT COUNT(*)::int AS count FROM transitions WHERE workspace_id = $1`,
        [workspaceId],
      );
  return result.rows[0].count as number;
}
