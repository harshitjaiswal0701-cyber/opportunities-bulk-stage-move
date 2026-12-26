function envNumber(name: string, fallback: number): number {
  const raw = process.env[name];
  return raw === undefined || raw === '' ? fallback : Number(raw);
}

export const config = {
  get port() {
    return envNumber('PORT', 3000);
  },
  get databaseUrl() {
    return (
      process.env.DATABASE_URL ??
      'postgres://app:app@localhost:5433/opportunities'
    );
  },
  get workerEnabled() {
    return (process.env.WORKER_ENABLED ?? 'true') === 'true';
  },
  get workerId() {
    return process.env.WORKER_ID ?? `worker-${process.pid}`;
  },
  get chunkSize() {
    return envNumber('CHUNK_SIZE', 100);
  },
  get chunkPauseMs() {
    return envNumber('CHUNK_PAUSE_MS', 25);
  },
  get maxGlobalJobs() {
    return envNumber('MAX_GLOBAL_JOBS', 4);
  },
  get heartbeatStaleMs() {
    return envNumber('HEARTBEAT_STALE_MS', 15000);
  },
  get pollIntervalMs() {
    return envNumber('WORKER_POLL_MS', 250);
  },
  get maxJobAttempts() {
    return envNumber('MAX_JOB_ATTEMPTS', 8);
  },
  bulkLimit: 50_000,
};
