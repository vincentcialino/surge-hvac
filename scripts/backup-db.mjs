// Daily backup of the live Railway database.
// Exports every table (column definitions + all rows) to backups/railway-backup-YYYY-MM-DD.json
// and deletes backups older than KEEP_DAYS.
//
// Needs BACKUP_DATABASE_URL in .env (Railway → Postgres → Variables → DATABASE_PUBLIC_URL).
// Run manually: node scripts/backup-db.mjs
import 'dotenv/config';
import pg from 'pg';
import { writeFileSync, mkdirSync, readdirSync, statSync, unlinkSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const KEEP_DAYS = 30;
const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const dir = join(root, 'backups');

const url = process.env.BACKUP_DATABASE_URL;
if (!url) {
  console.error('BACKUP_DATABASE_URL is missing from .env');
  process.exit(1);
}

const client = new pg.Client({ connectionString: url, ssl: { rejectUnauthorized: false }, connectionTimeoutMillis: 20000 });
await client.connect();

const { rows: tables } = await client.query(
  `SELECT table_name FROM information_schema.tables
   WHERE table_schema='public' AND table_type='BASE TABLE' ORDER BY table_name`);

const backup = { createdAt: new Date().toISOString(), tables: {} };
const counts = [];
for (const { table_name } of tables) {
  const { rows: columns } = await client.query(
    `SELECT column_name, data_type, is_nullable, column_default
     FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
     ORDER BY ordinal_position`, [table_name]);
  const { rows } = await client.query(`SELECT * FROM "${table_name.replace(/"/g, '""')}"`);
  backup.tables[table_name] = { columns, rows };
  counts.push(`${table_name}=${rows.length}`);
}
await client.end();

mkdirSync(dir, { recursive: true });
const date = new Date().toLocaleDateString('en-CA'); // YYYY-MM-DD in local time
const file = join(dir, `railway-backup-${date}.json`);
writeFileSync(file, JSON.stringify(backup, null, 2));

// Remove old backups (only files this script names).
const cutoff = Date.now() - KEEP_DAYS * 24 * 60 * 60 * 1000;
for (const name of readdirSync(dir)) {
  if (!/^railway-backup-\d{4}-\d{2}-\d{2}\.json$/.test(name)) continue;
  const p = join(dir, name);
  if (statSync(p).mtimeMs < cutoff) unlinkSync(p);
}

console.log(`${new Date().toISOString()} saved ${file} (${counts.join(', ')})`);
