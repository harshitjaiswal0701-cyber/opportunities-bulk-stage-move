# Opportunities bulk stage move

NestJS + TypeScript + PostgreSQL take-home: move up to 50,000 opportunities as an idempotent, resumable background job.

## Run

```bash
docker compose up --build
```

This starts Postgres and the API on [http://localhost:3000](http://localhost:3000), applies migrations, and seeds a small dataset.

## Test

```bash
docker compose --profile test run --rm --build tests
```

The hard-path tests cover idempotent retries, concurrent duplicate submits, crash/resume, manual-edit collisions, and workspace isolation.

## Seed

Small seed runs automatically on API startup.

Full benchmark seed:

```bash
docker compose exec app node dist/db/seed.js --full
```

If you are running locally:

```bash
export DATABASE_URL=postgres://app:app@localhost:5433/opportunities
npm install
npm run migrate
npm run seed:small
DATABASE_URL=postgres://app:app@localhost:5433/opportunities_test npm test
```

## API

All routes except `/health` require `X-Workspace-Id`.

- `POST /opportunities`
- `POST /opportunities/:id/move`
- `GET /stages/:stageId/opportunities?limit=&cursor=`
- `POST /bulk-stage-moves` with `Idempotency-Key`
- `GET /bulk-stage-moves/:jobId`

Retrying the same bulk request with the same key and payload returns `202` and the original job. `409` is used only when the same key is reused with a different payload.

Unknown body or filter fields, a missing `filter`, and non-UUID path ids return `400`. An empty `filter: {}` is valid and matches every opportunity in the workspace.

## What is implemented

- Tenant-scoped opportunities and transitions
- Snapshot bulk jobs, chunked worker, durable progress
- Idempotency, crash resume, retry/backoff
- Optimistic concurrency so manual edits win
- Per-workspace job cap and chunk pacing

## What is not implemented

UI, auth, board rollups, rich search, downstream events, CI/Kubernetes.
