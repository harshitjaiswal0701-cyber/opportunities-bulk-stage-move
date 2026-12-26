export const SCHEMA_SQL = `
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS workspaces (
  id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stages (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id),
  name TEXT NOT NULL,
  position INT NOT NULL,
  UNIQUE (workspace_id, position),
  UNIQUE (workspace_id, name)
);

CREATE TABLE IF NOT EXISTS opportunities (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL REFERENCES workspaces(id),
  name TEXT NOT NULL,
  value NUMERIC(14,2) NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK (status IN ('open', 'won', 'lost', 'abandoned')),
  owner_id TEXT NOT NULL,
  stage_id UUID NOT NULL REFERENCES stages(id),
  version INT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS opportunities_ws_stage_id_idx
  ON opportunities (workspace_id, stage_id, id);
CREATE INDEX IF NOT EXISTS opportunities_ws_owner_idx
  ON opportunities (workspace_id, owner_id);
CREATE INDEX IF NOT EXISTS opportunities_ws_status_idx
  ON opportunities (workspace_id, status);
CREATE INDEX IF NOT EXISTS opportunities_ws_value_idx
  ON opportunities (workspace_id, value);
CREATE INDEX IF NOT EXISTS opportunities_ws_created_idx
  ON opportunities (workspace_id, created_at);
CREATE INDEX IF NOT EXISTS opportunities_filter_idx
  ON opportunities (workspace_id, stage_id, owner_id, status, value, created_at, id);

CREATE TABLE IF NOT EXISTS transitions (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL,
  opportunity_id UUID NOT NULL REFERENCES opportunities(id),
  from_stage_id UUID NOT NULL,
  to_stage_id UUID NOT NULL,
  source TEXT NOT NULL CHECK (source IN ('manual', 'bulk')),
  job_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS transitions_opp_idx
  ON transitions (workspace_id, opportunity_id, created_at);

CREATE TABLE IF NOT EXISTS bulk_jobs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id UUID NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  filter JSONB NOT NULL,
  to_stage_id UUID NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('queued', 'processing', 'completed', 'failed')),
  snapshot_complete BOOLEAN NOT NULL DEFAULT false,
  total_count INT NOT NULL DEFAULT 0,
  last_error TEXT,
  attempt_count INT NOT NULL DEFAULT 0,
  worker_id TEXT,
  heartbeat_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  UNIQUE (workspace_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS bulk_jobs_claim_idx
  ON bulk_jobs (status, created_at);
CREATE INDEX IF NOT EXISTS bulk_jobs_ws_status_idx
  ON bulk_jobs (workspace_id, status);

CREATE TABLE IF NOT EXISTS bulk_job_items (
  job_id UUID NOT NULL REFERENCES bulk_jobs(id) ON DELETE CASCADE,
  opportunity_id UUID NOT NULL,
  from_stage_id UUID NOT NULL,
  from_version INT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'moved', 'skipped', 'failed')),
  skip_reason TEXT,
  processed_at TIMESTAMPTZ,
  PRIMARY KEY (job_id, opportunity_id)
);

CREATE INDEX IF NOT EXISTS bulk_job_items_pending_idx
  ON bulk_job_items (job_id, status, opportunity_id);
`;
