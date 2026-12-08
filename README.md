# PgBouncer Fail-Closed RLS Isolation & TOAST Batch Migration Lab

> **Plain-English Overview (For Founders & Managers):** When multiple healthcare clinics or SaaS customers share one high-speed database server, one coding slip can expose private patient records. This public test repository runs 6 automated checks proving that each clinic's records stay strictly isolated across 200 simultaneous logins and that rolling back a batch chart import within 72 hours leaves live appointments untouched.

Sanitized PostgreSQL 16 + PgBouncer (`pool_mode = transaction`) reference repository demonstrating four production backend reliability invariants used in multi-tenant SaaS architectures:

1. **Fail-Closed Multi-Tenant Row-Level Security (RLS) Under PgBouncer Transaction Pooling**
   - Application connects strictly as `emmai_app` (`NOSUPERUSER NOBYPASSRLS`, non-owner).
   - Both `ENABLE ROW LEVEL SECURITY` and `FORCE ROW LEVEL SECURITY` are enabled on `clinical_notes` and `import_batches`, paired with `AS RESTRICTIVE` + `AS PERMISSIVE` policies so future permissive grants cannot weaken tenant isolation.
   - Missing or blank `app.current_clinic_id` evaluates `NULLIF(current_setting('app.current_clinic_id', true), '')::uuid` -> `NULL` -> **zero rows** (fail closed).
   - Transactions scope context strictly via transaction-local `SELECT set_config('app.current_clinic_id', $1, true)` inside explicit `BEGIN ... COMMIT` blocks, with unnamed queries (`prepare: false` safe). Note that in `pool_mode = transaction`, PgBouncer ignores `server_reset_query` between transactions, so tx-local `set_config` and error-aware socket disposal (`client.release(rollbackErr)`) are essential.
   - A composite foreign key `(clinic_id, import_batch_id) REFERENCES import_batches (clinic_id, id)` prevents cross-clinic batch references at the schema layer even though FK checks bypass RLS internally.
2. **Cursor-Keyset External `pg_toast` JSONB Migration + Atomic 2-Layer Deduplication**
   - Streams historical patient charts using cursor-keyset pagination (`afterSourceId`) rather than deep `OFFSET` scans.
   - Verified with incompressible payloads exceeding PostgreSQL's `~2 KB` `TOAST_TUPLE_THRESHOLD` (`pg_column_size(soap_payload) > 2000` and `pg_relation_size(reltoastrelid) > 0`), deduplicated atomically via `ON CONFLICT DO NOTHING` across two scoped unique indexes: `(clinic_id, source_record_id)` and `(clinic_id, patient_identity_key, payload_sha256)`.
3. **Concurrent `FOR UPDATE` 72-Hour Batch Rollback + Signed Record Immutability**
   - `BEFORE INSERT OR UPDATE OR DELETE` PostgreSQL trigger requires `content_sha256` on signed notes and blocks subsequent updates or deletions (`signed_at IS NOT NULL`).
   - `revertImportBatch` locks the batch row (`FOR UPDATE`), checks DB `now() - started_at <= 72h`, deletes strictly unsigned `import_batch_id` rows, and marks `reverted_at` atomically while concurrent page writes acquire `FOR NO KEY UPDATE` on the parent batch row.
4. **Composite vs. Selective Partial Index Selectivity**
   - Benchmarks `(tenant_id, status, created_at DESC)` vs. partial `WHERE status = 'PENDING'` across `100,000` uniformly partitioned synthetic rows (`3.0%` `PENDING` = `150` rows per tenant).

> **Security Note:** Credentials in [`pgbouncer/userlist.txt`](./pgbouncer/userlist.txt) are plaintext local/CI lab secrets bound to `127.0.0.1` (`5439`/`6439`). In staging/production deployments, replace plaintext entries with SCRAM-SHA-256 verifiers or dynamic PgBouncer `auth_query`.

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

Run against `postgres:16-alpine` + `edoburu/pgbouncer:v1.23.1-p0` (`pool_mode=transaction`, `default_pool_size=10`):

```text
TAP version 13
ok 1 - 1. Fail-closed RLS & NOBYPASSRLS enforcement with unset GUC through PgBouncer
ok 2 - 2. Cross-tenant explicit WHERE clinic_id = <other> returns zero rows
ok 3 - 3. Cross-tenant INSERT targeting Clinic B while scoped to Clinic A fails WITH CHECK (42501)
ok 4 - 4. 200 concurrent interleaved requests through PgBouncer transaction mode produce 0 cross-tenant leaks
ok 5 - 5. Cursor-paginated TOAST JSONB import, 2-layer dedup, signed immutability & 72h batch rollback
ok 6 - 6. Concurrent revertImportBatch lock, parallel duplicate workers & composite-FK clinic isolation
1..6
# tests 6
# pass 6
# fail 0
```

Full captured test log: [`evidence/test-output.txt`](./evidence/test-output.txt).

---

## Observed PostgreSQL 16 `EXPLAIN (ANALYZE, BUFFERS)` Evidence

Synthetic lab benchmark across **100,000** `tenant_events` rows (`20` tenants, `150` `PENDING` rows = **3.0%** per tenant; heap table **`12 MB`**):

- Full composite index (`idx_events_tenant_status_created`): **`10,024 kB`** (`0.199 ms` execution time, `shared hit=29`)
- Selective partial index (`idx_events_pending_tenant_created WHERE status = 'PENDING'`): **`184 kB`** (**~98.2% smaller index**, `0.077 ms` execution time, `shared hit=28`)
- Sequential scan baseline (`enable_indexscan = off`): **`7.964 ms`**, `shared hit=1532`, `Rows Removed by Filter: 99850`

```text
--- Plan 1: Composite B-Tree Index (idx_events_tenant_status_created) ---
Limit  (cost=0.42..195.72 rows=50 width=16) (actual time=0.048..0.128 rows=50 loops=1)
  Buffers: shared hit=29
  ->  Index Scan using idx_events_tenant_status_created on tenant_events  (cost=0.42..574.61 rows=147 width=16) (actual time=0.046..0.121 rows=50 loops=1)
        Index Cond: ((tenant_id = '11111111-1111-1111-1111-111111111111'::uuid) AND (status = 'PENDING'::text))
        Buffers: shared hit=29
Planning Time: 0.697 ms
Execution Time: 0.199 ms

--- Plan 2: Selective Partial B-Tree Index (idx_events_pending_tenant_created) ---
Limit  (cost=0.28..195.46 rows=50 width=16) (actual time=0.029..0.058 rows=50 loops=1)
  Buffers: shared hit=28
  ->  Index Scan using idx_events_pending_tenant_created on tenant_events  (cost=0.28..574.11 rows=147 width=16) (actual time=0.028..0.053 rows=50 loops=1)
        Index Cond: (tenant_id = '11111111-1111-1111-1111-111111111111'::uuid)
        Buffers: shared hit=28
Planning Time: 0.251 ms
Execution Time: 0.077 ms
```

Full plan output (including sequential baseline): [`evidence/explain-output.txt`](./evidence/explain-output.txt).
