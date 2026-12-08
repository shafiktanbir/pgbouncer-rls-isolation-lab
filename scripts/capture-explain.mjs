import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const outDir = path.resolve(__dirname, "../evidence");
const outPath = path.join(outDir, "explain-output.txt");

const adminUrl =
  process.env.ADMIN_DATABASE_URL ||
  "postgres://postgres:lab_admin_pass@127.0.0.1:5439/emmai_lab";

const TARGET_TENANT = "11111111-1111-1111-1111-111111111111";

async function explainLines(client, sql, params = []) {
  const res = await client.query(`EXPLAIN (ANALYZE, BUFFERS)\n${sql}`, params);
  return res.rows.map((r) => r["QUERY PLAN"]).join("\n");
}

async function main() {
  fs.mkdirSync(outDir, { recursive: true });
  const client = new pg.Client({ connectionString: adminUrl });
  await client.connect();

  try {
    await client.query("TRUNCATE TABLE tenant_events RESTART IDENTITY");

    // Seed 100,000 synthetic rows across 20 tenants (5,000 rows per tenant):
    // Distribute tenant_idx = (g - 1) % 20 and row_within_tenant = (g - 1) / 20
    // so EVERY tenant (including TARGET_TENANT) gets exactly 150 PENDING rows (3.0%).
    await client.query(`
      INSERT INTO tenant_events (tenant_id, status, created_at, payload)
      SELECT
        CASE WHEN ((g - 1) % 20) = 0
          THEN '${TARGET_TENANT}'::uuid
          ELSE (lpad(to_hex(((g - 1) % 20) + 1), 8, '0') || '-1111-1111-1111-111111111111')::uuid
        END AS tenant_id,
        CASE
          WHEN (((g - 1) / 20) % 100) < 3 THEN 'PENDING'
          WHEN (((g - 1) / 20) % 100) < 97 THEN 'PROCESSED'
          ELSE 'FAILED'
        END AS status,
        now() - ((100000 - g) * interval '2 seconds') AS created_at,
        jsonb_build_object('seq', g, 'kind', 'lab_event')
      FROM generate_series(1, 100000) AS g;
    `);

    await client.query("VACUUM ANALYZE tenant_events");

    const stats = await client.query(`
      SELECT
        count(*)::int AS total_rows,
        count(*) FILTER (WHERE status = 'PENDING')::int AS pending_rows,
        count(*) FILTER (WHERE tenant_id = $1 AND status = 'PENDING')::int AS target_pending_rows,
        pg_size_pretty(pg_relation_size('tenant_events')) AS table_size,
        pg_size_pretty(pg_relation_size('idx_events_tenant_status_created')) AS composite_idx_size,
        pg_size_pretty(pg_relation_size('idx_events_pending_tenant_created')) AS partial_idx_size
      FROM tenant_events;
    `, [TARGET_TENANT]);
    const s = stats.rows[0];

    const querySql = `SELECT id, created_at
FROM tenant_events
WHERE tenant_id = $1 AND status = 'PENDING'
ORDER BY created_at DESC
LIMIT 50`;

    // 1. Capture plan using ONLY the equality-first composite index
    await client.query("BEGIN");
    await client.query("DROP INDEX IF EXISTS idx_events_pending_tenant_created");
    const compositePlan = await explainLines(client, querySql, [TARGET_TENANT]);
    await client.query("ROLLBACK");

    // 2. Capture plan with selective partial index active
    const partialPlan = await explainLines(client, querySql, [TARGET_TENANT]);

    // 3. Measure sequential scan baseline for comparison
    await client.query("BEGIN");
    await client.query("SET LOCAL enable_indexscan = off");
    await client.query("SET LOCAL enable_bitmapscan = off");
    const seqPlan = await explainLines(client, querySql, [TARGET_TENANT]);
    await client.query("ROLLBACK");

    const verRes = await client.query("SELECT version()");
    const report = [
      "=== PostgreSQL 16 Synthetic Benchmark Evidence ===",
      `Engine: ${verRes.rows[0].version}`,
      `Dataset: ${s.total_rows} total rows (${s.pending_rows} PENDING = ${((s.pending_rows / s.total_rows) * 100).toFixed(1)}%), ${s.target_pending_rows} PENDING rows for target tenant`,
      `Storage Sizes: table=${s.table_size} | composite_index(all rows)=${s.composite_idx_size} | partial_index(WHERE status='PENDING')=${s.partial_idx_size}`,
      "",
      "--- Plan 1: Composite B-Tree Index (idx_events_tenant_status_created) ---",
      compositePlan,
      "",
      "--- Plan 2: Selective Partial B-Tree Index (idx_events_pending_tenant_created) ---",
      partialPlan,
      "",
      "--- Plan 3: Sequential Scan Baseline (enable_indexscan=off, enable_bitmapscan=off) ---",
      seqPlan,
      "",
    ].join("\n");

    fs.writeFileSync(outPath, report, "utf8");
    console.log(report);
  } finally {
    await client.end();
  }
}

main().catch((err) => {
  console.error("EXPLAIN capture failed:", err);
  process.exit(1);
});
