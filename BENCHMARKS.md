# Benchmarks

All numbers below were measured directly against the running Docker Compose stack (`app` + `db`) seeded with the `--full` dataset (`500,000` opportunities in `bench-large` across 12 stages plus 5 smaller workspaces of `3,000` opportunities each).

## Hardware & Runtime Environment

- **Host machine:** Apple M5, 10 logical cores (4 performance, 6 efficiency), 16 GB RAM, macOS 26.0 (Build `25A8353`)
- **Container runtime:** Docker `29.1.4-rd` (Rancher Desktop), Docker Compose `v5.0.1`
- **Linux VM allocation:** 2 vCPUs, 3.83 GiB RAM (`4,108,996,608` bytes) shared between `app` and `db` containers
- **Application runtime:** Node.js `v22.24.0` (`node:22-alpine`), NestJS + `pg.Pool` (`max: 20`)
- **Database:** PostgreSQL `16.16` (`postgres:16`), default container settings (`shared_buffers = 128MB`, `work_mem = 4MB`, `max_connections = 100`)

## Configuration & Measurement Method

Worker and pacing defaults from `docker-compose.yml` and `src/config.ts`:

| Setting | Value |
| --- | --- |
| `CHUNK_SIZE` | `100` rows per transaction |
| `CHUNK_PAUSE_MS` | `25` ms sleep between chunks |
| `MAX_GLOBAL_JOBS` | `4` concurrent jobs per process |
| `HEARTBEAT_STALE_MS` | `15000` ms (15 s) |
| `WORKER_POLL_MS` | `250` ms |
| `MAX_JOB_ATTEMPTS` | `8` |

**Dataset (`node dist/db/seed.js --full`):**
- `bench-large`: `500,000` opportunities distributed across 12 stages (Stage 1 `New Lead`: 140,000; Stage 4 `Discovery`: 50,000; Stage 5 `Proposal Sent`: 40,000; Stage 6 `Negotiation`: 30,000; Stage 7 `Verbal Commit`: 20,000).
- `bench-small-1` through `bench-small-5`: `3,000` opportunities each (Stage 1 `New Lead`: 840).

**Methodology:**
1. **Baseline interactive latency:** After 5 warm-up calls, ran 100 sequential `GET /stages/:stageId/opportunities?limit=50` requests from the host against `http://localhost:3000` on both `bench-large` (Stage 1 `New Lead`, 140,000 rows) and `bench-small-1` (Stage 1 `New Lead`, 840 rows) with no bulk jobs running.
2. **50,000 bulk move + concurrent interactive load:** Submitted `POST /bulk-stage-moves` on `bench-large` moving all `50,000` opportunities from `Discovery` to `Proposal Sent` (`filter: { stageId: <Discovery> }`). Immediately started two concurrent host-side loops sending `GET /stages/:stageId/opportunities?limit=50` every 50 ms to `bench-large` and `bench-small-1` until `GET /bulk-stage-moves/:jobId` reported `status: "completed"`.
3. **Kill and resume:** Submitted a `30,000`-opportunity move on `bench-large` (`Negotiation` → `Verbal Commit`), polled until progress reached `35%` (`10,600` moved), sent an uncatchable `SIGKILL` (`docker kill -s KILL`) to the `app` container, restarted it 1 second later (`docker start`), waited for automatic stale-heartbeat reclaim and completion, and verified final state directly in PostgreSQL.

## Summary Results

| Metric | Measured Result |
| --- | --- |
| 50,000 bulk move — wall-clock time | **31.57 s** (DB `completed_at - created_at`: **31.52 s**; `POST` `202` accept/snapshot: **424.1 ms**) |
| 50,000 bulk move — sustained throughput | **1,583.7 opps/sec** wall-clock (**1,618.3 opps/sec** during worker execution) |
| Interactive list p95 / p99 — same workspace (`bench-large`, during 50k bulk) | **p95: 7.82 ms** / **p99: 14.60 ms** (n = 575, 0 errors) |
| Interactive list p95 / p99 — other workspace (`bench-small-1`, during 50k bulk) | **p95: 6.79 ms** / **p99: 13.90 ms** (n = 575, 0 errors) |
| Kill and resume — total time to completion (30,000 opps, `SIGKILL` at 35%) | **48.69 s** end-to-end (11.22 s pre-kill + 15.77 s restart & stale-lease reclaim + 21.70 s resumed work) |
| Kill and resume — correctness proof | **30,000 / 30,000 moved**, `0` pending, `0` skipped, **30,000 transitions**, **0 duplicate transitions**, `attempt_count = 2` |

---

## Detailed Breakdown

### 1. 50,000-Opportunity Bulk Move (`bench-large`: Discovery → Proposal Sent)

- **Job ID:** `6b32cdfa-9a0a-41f8-89d1-a77e63d7cc02` (`Idempotency-Key: bench-50k-move-001`)
- **HTTP response:** `202 Accepted` in **424.06 ms** (includes synchronous `COUNT(*)` cap check and `INSERT INTO bulk_job_items` for 50,000 rows)
- **Total wall-clock time (client submit → completed):** `31.572 s`
- **DB timestamps:** `completed_at - created_at = 31.519 s`, `completed_at - started_at = 30.897 s`
- **Pacing breakdown:** 500 chunks × `25 ms` `CHUNK_PAUSE_MS` = **12.50 s** of intentional inter-chunk yield; the remaining **~18.40 s** is actual DB execution (~**36.8 ms** per 100-row chunk transaction).
- **SQL verification:** `bulk_job_items` = `50,000 moved / 0 pending / 0 skipped`; `transitions` for `job_id` = `50,000` (`0` duplicates); `Discovery` = `0`, `Proposal Sent` = `90,000` (40,000 existing + 50,000 moved).

### 2. Interactive List Latency (`GET /stages/:stageId/opportunities?limit=50`)

| Scenario | Workspace (Stage Size) | Samples | Errors | Min | p50 | p95 | p99 | Max | Mean |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline (idle) | `bench-large` (140,000) | 100 | 0 | 0.92 ms | 1.27 ms | 3.40 ms | 12.67 ms | 26.77 ms | 1.90 ms |
| **During 50k bulk** | **`bench-large` (140,000)** | **575** | **0** | **1.30 ms** | **2.64 ms** | **7.82 ms** | **14.60 ms** | **71.77 ms** | **3.49 ms** |
| Baseline (idle) | `bench-small-1` (840) | 100 | 0 | 0.87 ms | 1.24 ms | 4.50 ms | 7.18 ms | 25.59 ms | 1.89 ms |
| **During 50k bulk** | **`bench-small-1` (840)** | **575** | **0** | **1.38 ms** | **2.67 ms** | **6.79 ms** | **13.90 ms** | **69.39 ms** | **3.45 ms** |

### 3. Kill and Resume (`bench-large`: Negotiation → Verbal Commit, 30,000 Opps)

- **Job ID:** `94e0355c-3303-4138-9037-c07bb36fc7df` (`Idempotency-Key: bench-kill-resume-001`)
- **Timeline:**
  1. `t = 0.00 s`: `POST /bulk-stage-moves` returned `202 Accepted` in **441.52 ms** (`total = 30,000`).
  2. `t = 11.22 s`: Progress reached `10,600 / 30,000` (`35%`). Executed `docker kill -s KILL opportunities-bulk-stage-move-app-1` (uncatchable `SIGKILL`, bypassing NestJS `onModuleDestroy`).
  3. `t = 12.22 s`: Executed `docker start opportunities-bulk-stage-move-app-1`. HTTP server responded in **3.21 s** showing `moved = 10,700`, `pending = 19,300` (the in-flight 100-row chunk committed atomically right before `SIGKILL`; no partial chunk state).
  4. `t = 26.99 s` (**15.77 s** after `SIGKILL`): Stale lease expired (`HEARTBEAT_STALE_MS = 15000`), `reclaimStaleJobs()` reset the job to `queued`, and the new worker claimed it (`attempt_count = 2`) and resumed from `pending` items.
  5. `t = 48.69 s` (**21.70 s** after resume): Job reached `status = "completed"` (DB `completed_at - created_at = 48.140 s`).

**PostgreSQL correctness proof (after both runs):**

```text
    idempotency_key    |  status   | total_count | attempt_count | transition_count | distinct_opps | duplicate_transitions
-----------------------+-----------+-------------+---------------+------------------+---------------+-----------------------
 bench-50k-move-001    | completed |       50000 |             1 |            50000 |         50000 |                     0
 bench-kill-resume-001 | completed |       30000 |             2 |            30000 |         30000 |                     0
```

- `bulk_job_items` for `bench-kill-resume-001`: `30,000 moved`, `0 pending`, `0 skipped`, `0 failed`.
- Stage counts in `bench-large` after completion: `Negotiation = 0`, `Verbal Commit = 50,000` (20,000 original + 30,000 moved).

## Honest Observations

- **Interactive reads stayed fast (< 15 ms p99) under a 50k bulk move**, even inside a constrained 2-vCPU / 3.83 GiB Docker VM, because keyset pagination uses `opportunities_ws_stage_id_idx (workspace_id, stage_id, id)` and each bulk chunk commits in ~37 ms then yields for 25 ms.
- **Same-workspace and cross-workspace latencies rose by nearly the same amount** (p50 ~1.25 ms → ~2.65 ms; max ~26 ms → ~70 ms). That confirms the bottleneck during a bulk run is shared infrastructure (the single 2-vCPU VM, single Node.js process, and shared 20-connection `pg.Pool`), not row-level lock contention on `bench-large`.
- **Snapshot latency on `POST` is already 424–442 ms at 30k–50k rows** because `BulkService.snapshotJob()` runs synchronously inside the `POST` transaction. This is acceptable up to the 50k cap, but it is the first thing that breaks at 10× scale (see `DESIGN.md`).
- **Kill-and-resume recovery time is dominated by `HEARTBEAT_STALE_MS`** (15 s). Lowering it speeds up crash detection, but setting it too close to worst-case chunk duration risks false reclaims under heavy DB load.
