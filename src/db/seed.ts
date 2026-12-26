import { pool } from './pool';
import { migrate } from './migrate';

export const STAGE_NAMES = [
  'New Lead',
  'Contacted',
  'Qualified',
  'Discovery',
  'Proposal Sent',
  'Negotiation',
  'Verbal Commit',
  'Contracting',
  'Closed Won',
  'Closed Lost',
  'On Hold',
  'Nurture',
];

const STATUSES = ['open', 'open', 'open', 'won', 'lost', 'abandoned'] as const;

export async function seedSmallIfEmpty(): Promise<void> {
  const existing = await pool.query(
    `SELECT 1 FROM workspaces WHERE name = 'demo-large' LIMIT 1`,
  );
  if (existing.rowCount) {
    return;
  }
  await seedSmall();
}

export async function seedSmall(): Promise<void> {
  await seedWorkspace({
    name: 'demo-large',
    opportunityCount: 2000,
    owners: 8,
  });
  for (let i = 1; i <= 5; i += 1) {
    await seedWorkspace({
      name: `demo-small-${i}`,
      opportunityCount: 400,
      owners: 4,
    });
  }
}

export async function seedFull(): Promise<void> {
  await pool.query(
    `TRUNCATE transitions, bulk_job_items, bulk_jobs, opportunities, stages, workspaces CASCADE`,
  );
  await seedWorkspace({
    name: 'bench-large',
    opportunityCount: 500_000,
    owners: 40,
  });
  for (let i = 1; i <= 5; i += 1) {
    await seedWorkspace({
      name: `bench-small-${i}`,
      opportunityCount: 3000,
      owners: 6,
    });
  }
}

export async function seedWorkspace(opts: {
  name: string;
  opportunityCount: number;
  owners: number;
  workspaceId?: string;
}): Promise<{ workspaceId: string; stageIds: string[] }> {
  const workspaceId =
    opts.workspaceId ??
    (
      await pool.query<{ id: string }>(
        `INSERT INTO workspaces (id, name) VALUES (gen_random_uuid(), $1) RETURNING id`,
        [opts.name],
      )
    ).rows[0].id;

  if (opts.workspaceId) {
    await pool.query(
      `INSERT INTO workspaces (id, name) VALUES ($1, $2)
       ON CONFLICT (id) DO NOTHING`,
      [workspaceId, opts.name],
    );
  }

  const stageIds: string[] = [];
  for (let i = 0; i < STAGE_NAMES.length; i += 1) {
    const inserted = await pool.query<{ id: string }>(
      `INSERT INTO stages (workspace_id, name, position)
       VALUES ($1, $2, $3)
       ON CONFLICT (workspace_id, name) DO UPDATE SET position = EXCLUDED.position
       RETURNING id`,
      [workspaceId, STAGE_NAMES[i], i + 1],
    );
    stageIds.push(inserted.rows[0].id);
  }

  const batchSize = 5000;
  for (let offset = 0; offset < opts.opportunityCount; offset += batchSize) {
    const size = Math.min(batchSize, opts.opportunityCount - offset);
    await pool.query(
      `INSERT INTO opportunities
         (workspace_id, name, value, status, owner_id, stage_id, created_at, updated_at)
       SELECT
         $1,
         'Deal ' || g,
         ((g % 9000) + 100)::numeric,
         ($2::text[])[(g % 6) + 1],
         'owner-' || ((g % $3) + 1),
         ($4::uuid[])[
           CASE
             WHEN g % 100 < 28 THEN 1
             WHEN g % 100 < 48 THEN 2
             WHEN g % 100 < 62 THEN 3
             WHEN g % 100 < 72 THEN 4
             WHEN g % 100 < 80 THEN 5
             WHEN g % 100 < 86 THEN 6
             WHEN g % 100 < 90 THEN 7
             WHEN g % 100 < 93 THEN 8
             WHEN g % 100 < 96 THEN 9
             WHEN g % 100 < 98 THEN 10
             WHEN g % 100 < 99 THEN 11
             ELSE 12
           END
         ],
         now() - ((g % 540) || ' days')::interval,
         now() - ((g % 540) || ' days')::interval
       FROM generate_series($5::int, $6::int) AS g`,
      [
        workspaceId,
        STATUSES,
        opts.owners,
        stageIds,
        offset + 1,
        offset + size,
      ],
    );
  }

  return { workspaceId, stageIds };
}

async function main() {
  await migrate();
  const full = process.argv.includes('--full');
  if (full) {
    console.log('seeding full dataset...');
    await seedFull();
  } else {
    console.log('seeding small dataset...');
    await seedSmallIfEmpty();
  }
  await pool.end();
  console.log('seed complete');
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
