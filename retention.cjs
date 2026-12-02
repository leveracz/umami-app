#!/usr/bin/env node
// Umami v3.5.0 PostgreSQL retention. No application database credentials belong here.
const { createRequire } = require('node:module');

const policy = { replays: 7, heatmaps: 30, statistics: 180 };
const jobs = [
  ['session_replay', 'replays'],
  ['session_replay_saved', 'replays'],
  ['heatmap_event', 'heatmaps'],
  [
    'event_data',
    'statistics',
    `(
    t.created_at < $2 OR EXISTS (
      SELECT 1 FROM public.website_event e
      WHERE e.event_id = t.website_event_id AND e.website_id = $1 AND e.created_at < $2
    ))`,
  ],
  [
    'website_event',
    'statistics',
    `t.created_at < $2 AND NOT EXISTS (
    SELECT 1 FROM public.event_data d WHERE d.website_event_id = t.event_id
  )`,
  ],
  ['session_data', 'statistics'],
  ['revenue', 'statistics'],
  ['session_link', 'statistics'],
  ['error_event', 'statistics'],
  [
    'error_issue',
    'statistics',
    `t.created_at < $2 AND NOT EXISTS (
    SELECT 1 FROM public.error_event e WHERE e.website_id = $1 AND e.issue_id = t.issue_id
  )`,
  ],
  [
    'session',
    'statistics',
    `t.created_at < $2
    AND NOT EXISTS (SELECT 1 FROM public.website_event e WHERE e.session_id = t.session_id)
    AND NOT EXISTS (SELECT 1 FROM public.session_data d WHERE d.session_id = t.session_id)
    AND NOT EXISTS (SELECT 1 FROM public.revenue r WHERE r.session_id = t.session_id)
    AND NOT EXISTS (SELECT 1 FROM public.session_replay r WHERE r.session_id = t.session_id)
    AND NOT EXISTS (SELECT 1 FROM public.heatmap_event h WHERE h.session_id = t.session_id)
    AND NOT EXISTS (SELECT 1 FROM public.error_event e WHERE e.session_id = t.session_id)`,
  ],
];

async function runRetention(
  client,
  { websiteId, apply = false, batchSize = 200, maxSeconds = 180 },
) {
  if (!/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(websiteId ?? '')) {
    throw new Error('UMAMI_RETENTION_WEBSITE_ID must be a website UUID.');
  }
  const tables = [
    'website',
    '_prisma_migrations',
    ...jobs.map(([table]) => table),
  ];
  const schema = await client.query(
    'SELECT name, to_regclass(name) IS NOT NULL AS present FROM unnest($1::text[]) AS name',
    [tables.map((table) => 'public.' + table)],
  );
  if (schema.rows.some((row) => !row.present)) {
    throw new Error(
      'Expected Umami v3.5.0 tables are missing; nothing was deleted.',
    );
  }
  const website = await client.query(
    'SELECT 1 FROM public.website WHERE website_id = $1',
    [websiteId],
  );
  if (website.rowCount !== 1)
    throw new Error('Website does not exist in this Umami database.');
  const key = 'optikacivice:umami-retention:' + websiteId;
  const lock = await client.query(
    'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS locked',
    [key],
  );
  if (!lock.rows[0].locked) return { skipped: true };

  try {
    const clock = await client.query('SELECT CURRENT_TIMESTAMP AS now');
    const now = new Date(clock.rows[0].now);
    const deadline = Date.now() + maxSeconds * 1000;
    const counts = {};
    let incomplete = false;
    for (const [table, category, predicate = 't.created_at < $2'] of jobs) {
      const cutoff = new Date(now.getTime() - policy[category] * 86400000);
      const where = `t.website_id = $1 AND (${predicate})`;
      if (!apply) {
        const result = await client.query(
          `SELECT count(*) AS count FROM public.${table} t WHERE ${where}`,
          [websiteId, cutoff],
        );
        counts[table] = Number(result.rows[0].count);
        continue;
      }
      counts[table] = 0;
      for (;;) {
        if (Date.now() >= deadline) {
          incomplete = true;
          break;
        }
        // ctid identifies a single row even in tables with composite primary keys.
        // Each batch commits independently; an interrupted run safely resumes next time.
        const result = await client.query(
          `
          WITH expired AS (
            SELECT t.ctid FROM public.${table} t WHERE ${where}
            LIMIT $3 FOR UPDATE SKIP LOCKED
          )
          DELETE FROM public.${table} t USING expired e WHERE t.ctid = e.ctid
        `,
          [websiteId, cutoff, batchSize],
        );
        counts[table] += result.rowCount;
        if (result.rowCount < batchSize) break;
      }
      if (incomplete) break;
    }
    return { mode: apply ? 'apply' : 'dry-run', policy, counts, incomplete };
  } finally {
    await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [
      key,
    ]);
  }
}

async function main() {
  const args = process.argv.slice(2);
  if (
    args.some((arg) => !['--apply', '--dry-run'].includes(arg)) ||
    args.length > 1
  ) {
    throw new Error('Usage: node retention.cjs [--dry-run|--apply]');
  }
  const mode =
    args[0]?.slice(2) ?? process.env.UMAMI_RETENTION_MODE ?? 'dry-run';
  if (!['apply', 'dry-run'].includes(mode))
    throw new Error('Invalid UMAMI_RETENTION_MODE.');
  if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is missing.');
  // The official standalone Umami build already includes pg through Prisma's adapter.
  const adapterRequire = createRequire(require.resolve('@prisma/adapter-pg'));
  const { Client } = adapterRequire('pg');
  const client = new Client({
    connectionString: process.env.DATABASE_URL,
    application_name: 'optikacivice-umami-retention',
    connectionTimeoutMillis: 10000,
    statement_timeout: 15000,
    lock_timeout: 1000,
  });
  try {
    await client.connect();
    const result = await runRetention(client, {
      websiteId: process.env.UMAMI_RETENTION_WEBSITE_ID,
      apply: mode === 'apply',
    });
    console.log(JSON.stringify({ job: 'umami-retention', ...result }));
    if (result.incomplete) process.exitCode = 1;
  } finally {
    await client.end();
  }
}

module.exports = { runRetention, policy };
if (require.main === module) {
  main().catch((error) => {
    // Driver errors may contain SQL parameters or connection details; never log them.
    console.error(
      JSON.stringify({
        job: 'umami-retention',
        failed: true,
        code: error.code ?? 'RETENTION_FAILED',
      }),
    );
    process.exitCode = 1;
  });
}
