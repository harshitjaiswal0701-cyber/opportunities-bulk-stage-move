# Design — Opportunities Bulk Stage Move

This service adds reliable, multi-tenant bulk stage moves (up to 50,000 opportunities per job) on top of a core CRM opportunities API using NestJS and PostgreSQL 16. The central design goal is **database-backed durability without external queue infrastructure**: every job's idempotency record, frozen worklist, progress cursor, and lease live in PostgreSQL so process crashes, client retries, and concurrent manual edits remain safe by construction.

---

## 1. Job Chunking, Durable Cursor & Restart Recovery

### Data Model & Indexes
Two tables coordinate bulk execution alongside `opportunities` and `transitions`:

- **`bulk_jobs`**: Stores job metadata, `idempotency_key`, `request_hash`, `filter` (JSONB), `to_stage_id`, `status` (`queued | processing | completed | failed`), `snapshot_complete`, `total_count`, `attempt_count`, `worker_id`, `heartbeat_at`, and `last_error`. Indexed on `(status, created_at)` (`bulk_jobs_claim_idx`) and `(workspace_id, status)` (`bulk_jobs_ws_status_idx`).
- **`bulk_job_items`**: Stores the durable worklist and per-item cursor — `(job_id, opportunity_id, from_stage_id, from_version, status, skip_reason, processed_at)` with `PRIMARY KEY (job_id, opportunity_id)` and a composite index `bulk_job_items_pending_idx (job_id, status, opportunity_id)`.

On `opportunities`, interactive reads use `opportunities_ws_stage_id_idx (workspace_id, stage_id, id)` for O(log N) keyset pagination (`id > $cursor ORDER BY id LIMIT $pageSize + 1`), avoiding `OFFSET` degradation. Filter queries are supported by `opportunities_filter_idx (workspace_id, stage_id, owner_id, status, value, created_at, id)` plus targeted composite indexes on `owner_id`, `status`, `value`, and `created_at`. The explicit tradeoff is write amplification: every `UPDATE opportunities` during a bulk move must maintain these secondary indexes, which is why chunk size and inter-chunk pacing matter.

### Atomic Chunk Processing & Recovery
`BulkWorker` polls PostgreSQL every `WORKER_POLL_MS` (250 ms). Each chunk runs inside a single `withTransaction()` block (`BulkWorker.processChunk`):

1. Selects up to `CHUNK_SIZE` (100) rows from `bulk_job_items` with `WHERE job_id = $1 AND status = 'pending' ORDER BY opportunity_id LIMIT $2 FOR UPDATE SKIP LOCKED`.
2. For each item, attempts a conditional `UPDATE opportunities` matching `(id, workspace_id, stage_id = from_stage_id, version = from_version)`.
3. On match, inserts a `source = 'bulk'` row into `transitions` with `job_id` and marks the `bulk_job_items` row `moved`. On mismatch, classifies the skip reason and marks the item `skipped`.
4. Updates `bulk_jobs.heartbeat_at = now()` and commits.

Because the opportunity update, audit transition, and item cursor transition commit in one ACID transaction, a `SIGKILL` mid-chunk rolls back the uncommitted chunk cleanly. Already-committed chunks stay `moved` in `bulk_job_items`, so a resumed worker never re-processes them and never emits duplicate transitions.

Restart recovery uses a heartbeat lease: `reclaimStaleJobs()` inspects every `processing` job whose `heartbeat_at < now() - HEARTBEAT_STALE_MS` (15 s). Stale jobs with `attempt_count < MAX_JOB_ATTEMPTS` are reset to `queued`, while stale jobs that have already used all `MAX_JOB_ATTEMPTS` (8) attempts are marked `failed` (`completed_at = now()`, `worker_id = NULL`, and `last_error = 'Job exceeded maximum worker attempts after repeated worker crashes or timeouts'`). `claimJob()` then atomically claims eligible jobs using `FOR UPDATE SKIP LOCKED` while incrementing `attempt_count`.

---

## 2. Idempotency Model

`POST /bulk-stage-moves` requires an `Idempotency-Key` header. Enforcement is backed by `UNIQUE (workspace_id, idempotency_key)` on `bulk_jobs` and a canonical SHA-256 hash of `{ filter, toStageId }` (`hashRequest()` in `src/common/hash.ts`, which strips `undefined` fields and recursively sorts object keys).

On submission, `BulkService.createJob()` runs inside a transaction:
1. Executes `INSERT INTO bulk_jobs (...) ON CONFLICT (workspace_id, idempotency_key) DO NOTHING RETURNING *`.
2. If inserted, snapshots matching opportunities and returns `202 Accepted`.
3. If a conflict occurs (duplicate or concurrent submit), executes `SELECT * FROM bulk_jobs WHERE workspace_id = $1 AND idempotency_key = $2 FOR UPDATE`, serializing racing requests:
   - **Same `request_hash`:** Returns `202 Accepted` with the existing `jobId` (if a previous attempt crashed before `snapshot_complete = true`, it finishes snapshotting first).
   - **Different `request_hash`:** Rejects with `409 Conflict`, preventing silent misuse of an old key for a different move.

Because the key and hash live in PostgreSQL, idempotency survives process restarts and horizontal replicas.

**Where retries can still slip through:**
- If a client omits `Idempotency-Key`, the request is rejected with `400 Bad Request`.
- If a client experiences a network timeout before receiving the `202` response and retries with a **newly generated** `Idempotency-Key`, the server treats it as a new job (though opportunities already moved by Job 1 are safely skipped as `already_in_target` or `concurrent_edit`).
- Two different keys with overlapping filters are intentionally allowed as distinct user requests; optimistic locking ensures neither corrupts the other.

---

## 3. Observability & Progress (Slow vs. Stuck vs. Failed)

`GET /bulk-stage-moves/:jobId` reads directly from committed PostgreSQL state (`bulk_jobs` plus `COUNT(*)` grouped by status on `bulk_job_items`), never from in-memory worker counters. That guarantees accurate, monotonic reporting across restarts and across multiple API instances.

The response exposes `status`, `snapshotComplete`, `total`, `pending`, `processed`, `moved`, `skipped`, `failed`, `percent`, `heartbeatAt`, `stuck`, `lastError`, `createdAt`, `startedAt`, and `completedAt`. An operator or UI distinguishes the three failure/latency modes unambiguously:

- **Slow:** `status === "processing"`, `stuck === false` (`Date.now() - heartbeatAt <= HEARTBEAT_STALE_MS`), and `processed` / `moved` continue rising across polls. The worker is healthy and actively committing chunks.
- **Stuck:** `status === "processing"` and `stuck === true` (`heartbeatAt` is older than `HEARTBEAT_STALE_MS`). This tells the user the owning worker crashed or stalled and the job is waiting for stale-lease reclaim.
- **Failed:** `status === "failed"` with a populated `lastError` and `completedAt`. This occurs at submission when the filter exceeds the 50,000-opportunity cap, when runtime errors exhaust `MAX_JOB_ATTEMPTS` (8) inside `BulkWorker.runJob()`, or when `reclaimStaleJobs()` finds a stale `processing` job whose `attempt_count >= MAX_JOB_ATTEMPTS` (for example after repeated `SIGKILL` crashes that never reach `runJob()`'s `catch` block).

**Crash-exhausted jobs:** If a worker is repeatedly hard-killed (`SIGKILL`) without ever entering `runJob()`'s `catch` block, each restart reclaims and re-claims the job, incrementing `attempt_count`. Once the job is stale with `attempt_count >= MAX_JOB_ATTEMPTS`, `reclaimStaleJobs()` transitions it to `failed` with a clear `last_error` instead of requeueing it. The status endpoint then reports `status: "failed"`, a populated `lastError`, a `completedAt` timestamp, and `stuck: false`, so the job never sits in `queued` forever and the user can see exactly why it stopped. Already-committed chunks remain applied, and the remaining items stay `pending` in `bulk_job_items`, so the partial progress is still visible in the counts.

**Half-applied state UX:** While a job is in flight (or paused between a crash and reclaim), the pipeline is legitimately half-applied: committed chunks have moved deals to `to_stage_id` with matching `transitions` rows, while remaining deals stay in their original stage. Rather than hiding partial progress behind a giant lock, the API surfaces exact `moved`, `skipped`, `pending`, and `percent` counts so the UI can render a live progress bar and a clear "Resuming..." state if `stuck === true`.

---

## 4. Concurrency Control on a Single Opportunity

Every opportunity carries an integer `version` column (starting at `1`).

- **Manual move (`OpportunitiesService.move`):** Runs in a transaction with `SELECT * FROM opportunities WHERE id = $1 AND workspace_id = $2 FOR UPDATE`, updates `stage_id` and `version = version + 1`, and inserts a `source = 'manual'` transition.
- **Bulk move (`BulkWorker.processChunk`):** Never overwrites blindly. It executes:
  ```sql
  UPDATE opportunities
  SET stage_id = $1, version = version + 1, updated_at = now()
  WHERE id = $2 AND workspace_id = $3 AND stage_id = $4 AND version = $5
  ```
  using the `from_stage_id` and `from_version` captured at snapshot time.

If 0 rows match, the worker inspects the current opportunity row and marks the `bulk_job_items` row `skipped` with a structured `skip_reason`: `concurrent_edit` (version changed), `already_in_target` (already in `to_stage_id`), `stage_changed`, or `missing`.

**Policy: manual edits win.** A rep explicitly dragging a specific deal during a 30-second bulk job expresses fresher, higher-intent state than a batch filter submitted earlier. Optimistic locking guarantees zero lost updates, zero duplicate transitions, and full auditability of why any deal was skipped.

---

## 5. Snapshot vs. Live Filter Set

This design uses a **submission-time frozen snapshot**: `BulkService.snapshotJob()` materializes matching opportunity IDs (excluding deals already in `to_stage_id`) plus their `(from_stage_id, from_version)` into `bulk_job_items` before processing starts.

**Consequences:**
- Opportunities created or edited to match the filter *after* submission are **not** pulled into the running job.
- Opportunities edited *out* of the snapshot stage or version before their chunk runs are **skipped** (`concurrent_edit` / `stage_changed`) rather than moved.

**Why frozen snapshot over live re-evaluation:**
1. **Deterministic progress & cap enforcement:** `total` is known up front, `percent` never jumps backward, and the 50,000 cap is enforced cleanly before modifying a single deal.
2. **Crash-resume determinism:** Resuming scans `bulk_job_items WHERE status = 'pending'` instead of re-evaluating mutable filter predicates that might match different rows after a crash.
3. **No oscillation:** Re-evaluating a live filter on mutable columns (`stage_id`, `status`, `value`) risks missing rows or looping indefinitely when concurrent edits occur.

---

## 6. Isolation & Well-Behaved Execution

Four mechanisms protect interactive traffic and neighboring workspaces:

1. **Per-workspace concurrency cap (1 active job):** `claimJob()` includes a `NOT EXISTS` predicate preventing a workspace from having more than one `processing` job with a fresh heartbeat. A single tenant cannot monopolize all worker slots.
2. **Global concurrency cap:** `MAX_GLOBAL_JOBS` (default `4`) bounds total concurrent bulk jobs in the process.
3. **Small chunks + deliberate pacing:** `CHUNK_SIZE = 100` keeps lock hold times short (~37 ms measured), and `CHUNK_PAUSE_MS = 25` yields DB connections and CPU between chunks.
4. **Index-backed interactive reads:** Keyset pagination uses `opportunities_ws_stage_id_idx` without table scans.

**Honest holes that remain:**
- **Shared DB & process:** HTTP handlers and `BulkWorker` run in the same Node.js process and share one `pg.Pool` (`max: 20`), and all workspaces share one PostgreSQL instance (CPU, buffer cache, WAL, autovacuum). Our 50k benchmark confirmed this: interactive p95/p99 rose nearly identically on both `bench-large` (7.82 / 14.60 ms) and `bench-small-1` (6.79 / 13.90 ms).
- **Synchronous snapshot contention:** `POST /bulk-stage-moves` executes `COUNT(*)` and `INSERT INTO bulk_job_items` synchronously (~424 ms at 50k rows), temporarily holding a pool connection and scanning `opportunities` during the HTTP request.

---

## 7. What Breaks at 10× (500,000-Record Move, 20M Opportunities in One Workspace)

Scaling both the job cap (50k → 500k) and workspace size (500k → 20M) exposes four ordered bottlenecks:

1. **First to fail — Synchronous snapshotting in `POST /bulk-stage-moves`:** Running `COUNT(*)` and `INSERT INTO bulk_job_items SELECT ...` for 500,000 rows over a 20M-row table inside one HTTP transaction will exceed API gateway timeouts, hold a long transaction that blocks autovacuum, and spill large sort/hash buffers to disk.
   - *Fix:* Persist the `bulk_jobs` row and return `202` immediately (`snapshot_complete = false`). Have the worker build `bulk_job_items` asynchronously in keyset-paginated batches (`WHERE id > $last_id ORDER BY id LIMIT 5000`), enforcing the cap incrementally.
2. **Second — Progress polling via `COUNT(*)` on `bulk_job_items`:** Every `GET /bulk-stage-moves/:jobId` currently aggregates all rows for `job_id`. At 500k items per job and frequent UI polling, this wastes index-scan I/O.
   - *Fix:* Store `moved_count`, `skipped_count`, and `failed_count` columns on `bulk_jobs` and increment them atomically at the end of each chunk transaction so status reads become O(1) primary-key lookups.
3. **Third — Row-by-row loop inside `processChunk()`:** Each 100-row chunk currently issues ~300 sequential SQL statements (update opportunity, insert transition, update item). At 500,000 rows that is 1.5M DB round-trips, turning network/protocol overhead into the dominant cost.
   - *Fix:* Rewrite `processChunk()` as a single set-based CTE (`UPDATE opportunities ... FROM batch RETURNING`, `INSERT INTO transitions SELECT ...`, `UPDATE bulk_job_items ...`), collapsing 300 round-trips per chunk to 1.
4. **Fourth — Table/index bloat, WAL, and autovacuum on 20M rows:** Updating 500k rows across 6 secondary indexes generates heavy WAL and dead tuples, starving interactive reads of shared buffers and causing autovacuum lag.
   - *Fix:* Partition `opportunities` and `transitions` (e.g., hash by `workspace_id` or range by time for `transitions`), drop redundant secondary indexes in favor of tighter composite/partial indexes, set `fillfactor = 85` on `opportunities` for HOT updates where possible, prune completed `bulk_job_items` via TTL, and move workers into a dedicated deployment with a separate `pg.Pool` (or PgBouncer pool) capped below interactive capacity.

---

## 8. What I Would Do With Another Week (Ranked)

1. **Set-based chunk execution + persisted progress counters on `bulk_jobs`:** Eliminates the 300-query/chunk round-trip overhead and O(N) progress `COUNT(*)` scans — biggest throughput and DB-load win for minimal complexity.
2. **Asynchronous batched snapshotting:** Moves `snapshotJob()` out of the `POST` request path so `202 Accepted` stays sub-20 ms regardless of match size.
3. **Separate worker process & dedicated connection pool:** Isolates Node.js event loop and PostgreSQL connection budgets so interactive p99 cannot be starved by background jobs.
4. **Cancellation and retry controls:** Add a `POST /bulk-stage-moves/:jobId/cancel` endpoint, and optionally an operator retry that resets `attempt_count` on a crash-exhausted `failed` job so it can be resumed from its `pending` items.
5. **Adaptive chunk pacing:** Dynamically widen `CHUNK_PAUSE_MS` when DB query latency or active connection count rises, instead of using a static 25 ms sleep.
6. **Operational retention & observability:** Add structured metrics (chunk duration, skip-reason counts, reclaim rate) and a background cleanup job to purge old `bulk_job_items` rows after retention expiry.
