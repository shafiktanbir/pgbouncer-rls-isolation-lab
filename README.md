# PgBouncer Fail-Closed RLS Isolation & TOAST Batch Migration Lab

Sanitized PostgreSQL 16 + PgBouncer (`pool_mode = transaction`) reference repository demonstrating four production backend reliability invariants used in multi-tenant SaaS architectures:

1. **Fail-Closed Multi-Tenant Row-Level Security (RLS) Under PgBouncer Transaction Pooling**
   - Application connects strictly as `emmai_app` (`NOSUPERUSER NOBYPASSRLS`, non-owner).
   - Both `ENABLE ROW LEVEL SECURITY` and `FORCE ROW LEVEL SECURITY` are enabled on `clinical_notes` and `import_batches`, paired with `AS RESTRICTIVE` + `AS PERMISSIVE` policies so future permissive grants cannot weaken tenant isolation.
   - Missing or blank `app.current_clinic_id` evaluates `NULLIF(current_setting('app.current_clinic_id', true), '')::uuid` -> `NULL` -> **zero rows** (fail closed).
   - Transactions scope context strictly via transaction-local `SELECT set_config('app.current_clinic_id', $1, true)` inside explicit `BEGIN ... COMMIT` blocks, with unnamed queries (`prepare: false` safe).
2. **Cursor-Keyset TOAST JSONB Migration + 3-Tier Deduplication**
   - Streams historical JSONB payloads exceeding Postgres's TOAST threshold (>10KB) using keyset pagination (`afterSourceId`) to avoid deep `OFFSET` scans and detoast memory spikes.
   - Deduplicates by `(clinic_id, source_record_id)`, `(clinic_id, patient_identity_key, payload_sha256)`, and deterministic canonical payload SHA-256 hashing.
3. **Batch-Scoped 72-Hour Rollback + Signed Record Immutability**
   - `BEFORE UPDATE OR DELETE` PostgreSQL trigger blocks mutations on signed rows (`signed_at IS NOT NULL`).
   - `revertImportBatch` deletes strictly unsigned rows matching `import_batch_id` within 72 hours while preserving newer live clinical records.
4. **Composite vs. Selective Partial Index Selectivity**
   - Demonstrates why composite `(tenant_id, status, created_at DESC)` and partial `WHERE status = 'PENDING'` B-Tree indexes eliminate top-N sorts, and captures real index footprint reductions (`10,184 kB` vs `224 kB` at 3% `PENDING` selectivity).

> **Security Note:** Credentials in [`pgbouncer/userlist.txt`](./pgbouncer/userlist.txt) are plaintext local-lab secrets paired with Docker Compose on `127.0.0.1` (`5439`/`6439`). In staging/production deployments, replace plaintext entries with SCRAM-SHA-256 verifiers or dynamic PgBouncer `auth_query`.

---

## Reproducing Locally

Requirements: Docker Engine + Docker Compose v2+, Node.js `>=20`.

```bash
npm install
docker compose up -d --wait
npm run db:migrate
npm test
npm run explain
docker compose down -v
```

---

## Observed Test Output (`node --test tests/rls-isolation.test.mjs`)

Run locally against `postgres:16-alpine` + `edoburu/pgbouncer:v1.23.1-p0` (`pool_mode=transaction`, `default_pool_size=10`):

```text
TAP version 13
ok 1 - 1. Fail-closed RLS & NOBYPASSRLS enforcement with unset GUC through PgBouncer
ok 2 - 2. Cross-tenant explicit WHERE clinic_id = <other> returns zero rows
ok 3 - 3. Cross-tenant INSERT targeting Clinic B while scoped to Clinic A fails WITH CHECK (42501)
ok 4 - 4. 200 concurrent interleaved requests through PgBouncer transaction mode produce 0 cross-tenant leaks
ok 5 - 5. Cursor-paginated TOAST JSONB import, 3-tier dedup, signed immutability & 72h batch rollback
1..5
# tests 5
# pass 5
# fail 0
```

Full captured test log: [`evidence/test-output.txt`](./evidence/test-output.txt).

---

## Observed PostgreSQL 16 `EXPLAIN (ANALYZE, BUFFERS)` Evidence

Synthetic lab benchmark across **100,000** `tenant_events` rows (`3,000` `PENDING` = **3.0%**, `1,000` `PENDING` rows for target tenant; table size **`12 MB`**):

- Full composite index (`idx_events_tenant_status_created`): **`10,184 kB`** (`0.355 ms` execution time, `shared hit=53`)
- Selective partial index (`idx_events_pending_tenant_created WHERE status = 'PENDING'`): **`224 kB`** (**~97.8% smaller index**, `0.140 ms` execution time, `shared hit=52`)
- Sequential scan baseline (`enable_indexscan = off`): **`17.234 ms`**, `shared hit=1522`, `Rows Removed by Filter: 99000`

```text
--- Plan 1: Composite B-Tree Index (idx_events_tenant_status_created) ---
Limit  (cost=0.42..194.70 rows=50 width=16) (actual time=0.085..0.177 rows=50 loops=1)
  Buffers: shared hit=53
  ->  Index Scan using idx_events_tenant_status_created on tenant_events  (cost=0.42..602.69 rows=155 width=16) (actual time=0.081..0.166 rows=50 loops=1)
        Index Cond: ((tenant_id = '11111111-1111-1111-1111-111111111111'::uuid) AND (status = 'PENDING'::text))
        Buffers: shared hit=53
Planning Time: 0.761 ms
Execution Time: 0.355 ms

--- Plan 2: Selective Partial B-Tree Index (idx_events_pending_tenant_created) ---
Limit  (cost=0.28..194.44 rows=50 width=16) (actual time=0.035..0.103 rows=50 loops=1)
  Buffers: shared hit=52
  ->  Index Scan using idx_events_pending_tenant_created on tenant_events  (cost=0.28..602.16 rows=155 width=16) (actual time=0.034..0.094 rows=50 loops=1)
        Index Cond: (tenant_id = '11111111-1111-1111-1111-111111111111'::uuid)
        Buffers: shared hit=52
Planning Time: 0.463 ms
Execution Time: 0.140 ms
```

Full plan output (including sequential baseline): [`evidence/explain-output.txt`](./evidence/explain-output.txt).
