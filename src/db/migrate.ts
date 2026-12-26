import { pool } from './pool';
import { SCHEMA_SQL } from './sql';

export async function migrate(): Promise<void> {
  await pool.query(SCHEMA_SQL);
}

async function main() {
  await migrate();
  await pool.end();
  console.log('migrations applied');
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
