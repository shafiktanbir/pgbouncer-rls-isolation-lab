import assert from "node:assert/strict";
import crypto from "node:crypto";
import test, { after, before } from "node:test";
import pg from "pg";
import { createLabPool, withClinicTx } from "../src/db.mjs";
import { importChartsCursorPaginated, revertImportBatch } from "../src/migration.mjs";

const ADMIN_URL =
  process.env.ADMIN_DATABASE_URL ||
  "postgres://postgres:lab_admin_pass@127.0.0.1:5439/emmai_lab";
const PGBOUNCER_APP_URL =
  process.env.DATABASE_URL ||
  "postgres://emmai_app:lab_app_pass@127.0.0.1:6439/emmai_lab";
const PGBOUNCER_ADMIN_URL =
  process.env.PGBOUNCER_ADMIN_URL ||
  "postgres://postgres:lab_admin_pass@127.0.0.1:6439/pgbouncer";

const CLINIC_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1";
const CLINIC_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2";

let adminClient;
let appPool;

before(async () => {
  adminClient = new pg.Client({ connectionString: ADMIN_URL });
  await adminClient.connect();

  await adminClient.query("TRUNCATE TABLE clinical_notes, import_batches, clinics RESTART IDENTITY CASCADE");
  await adminClient.query(
    `INSERT INTO clinics (id, slug) VALUES ($1, 'clinic-alpha'), ($2, 'clinic-beta')`,
    [CLINIC_A, CLINIC_B],
  );

  ({ pool: appPool } = createLabPool({ connectionString: PGBOUNCER_APP_URL, max: 50 }));
});

after(async () => {
  await appPool?.end();
  await adminClient?.end();
});

test("1. Fail-closed RLS & NOBYPASSRLS enforcement with unset GUC through PgBouncer", async () => {
  const roleRes = await adminClient.query(
    `SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = 'emmai_app'`,
  );
  assert.equal(roleRes.rowCount, 1);
  assert.equal(roleRes.rows[0].rolsuper, false);
  assert.equal(roleRes.rows[0].rolbypassrls, false);

  const policyRes = await adminClient.query(
    `SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'clinical_notes'`,
  );
  assert.equal(policyRes.rows[0].relrowsecurity, true, "ENABLE ROW LEVEL SECURITY must be on");
  assert.equal(policyRes.rows[0].relforcerowsecurity, true, "FORCE ROW LEVEL SECURITY must be on");

  // Seed one row per clinic via admin
  await withClinicTx(appPool, CLINIC_A, async (c) => {
    await c.query(
      `INSERT INTO clinical_notes (clinic_id, patient_id, source_record_id, patient_identity_key, payload_sha256, soap_payload)
       VALUES ($1, $2, 'seed-a-1', 'alice|1990-01-01', repeat('a', 64), '{"note":"alpha"}'::jsonb)`,
      [CLINIC_A, crypto.randomUUID()],
    );
  });
  await withClinicTx(appPool, CLINIC_B, async (c) => {
    await c.query(
      `INSERT INTO clinical_notes (clinic_id, patient_id, source_record_id, patient_identity_key, payload_sha256, soap_payload)
       VALUES ($1, $2, 'seed-b-1', 'bob|1988-05-05', repeat('b', 64), '{"note":"beta"}'::jsonb)`,
      [CLINIC_B, crypto.randomUUID()],
    );
  });

  // Unset app.current_clinic_id MUST fail closed (return 0 rows, not crash or leak)
  const unsetRes = await appPool.query(`SELECT id, clinic_id FROM clinical_notes`);
  assert.equal(unsetRes.rowCount, 0, "Unset GUC must return 0 rows");
});

test("2. Cross-tenant explicit WHERE clinic_id = <other> returns zero rows", async () => {
  const leaked = await withClinicTx(appPool, CLINIC_A, async (c) => {
    const res = await c.query(`SELECT id, clinic_id FROM clinical_notes WHERE clinic_id = $1`, [
      CLINIC_B,
    ]);
    return res.rows;
  });
  assert.equal(leaked.length, 0);

  const own = await withClinicTx(appPool, CLINIC_A, async (c) => {
    const res = await c.query(`SELECT id, clinic_id FROM clinical_notes`);
    return res.rows;
  });
  assert.ok(own.length >= 1);
  assert.ok(own.every((r) => r.clinic_id === CLINIC_A));
});

test("3. Cross-tenant INSERT targeting Clinic B while scoped to Clinic A fails WITH CHECK (42501)", async () => {
  await assert.rejects(
    async () => {
      await withClinicTx(appPool, CLINIC_A, async (c) => {
        await c.query(
          `INSERT INTO clinical_notes (clinic_id, patient_id, source_record_id, patient_identity_key, payload_sha256, soap_payload)
           VALUES ($1, $2, 'spoof-b', 'evil|1999-01-01', repeat('e', 64), '{"spoof":true}'::jsonb)`,
          [CLINIC_B, crypto.randomUUID()],
        );
      });
    },
    (err) => err.code === "42501",
    "Expected PostgreSQL insufficient_privilege / RLS policy violation 42501",
  );
});

test("4. 200 concurrent interleaved requests through PgBouncer transaction mode produce 0 cross-tenant leaks", async () => {
  const totalTasks = 200;
  const tasks = Array.from({ length: totalTasks }, async (_, i) => {
    // Interleave Clinic A, Clinic B, and unset fail-closed queries across a small PgBouncer server pool (max 10)
    if (i % 5 === 0) {
      const res = await appPool.query(`SELECT clinic_id FROM clinical_notes`);
      assert.equal(res.rowCount, 0, `Unscoped interleaved task ${i} leaked rows`);
      return;
    }

    const expectedClinic = i % 2 === 0 ? CLINIC_A : CLINIC_B;
    const tag = `conc-${i}-${crypto.randomUUID().slice(0, 8)}`;

    const seenClinics = await withClinicTx(appPool, expectedClinic, async (c) => {
      await c.query(
        `INSERT INTO clinical_notes (clinic_id, patient_id, source_record_id, patient_identity_key, payload_sha256, soap_payload)
         VALUES ($1, $2, $3, $4, $5, $6::jsonb)`,
        [
          expectedClinic,
          crypto.randomUUID(),
          tag,
          `${tag}|1991-01-01`,
          crypto.createHash("sha256").update(tag).digest("hex"),
          JSON.stringify({ seq: i, clinic: expectedClinic }),
        ],
      );
      const rows = await c.query(`SELECT DISTINCT clinic_id FROM clinical_notes`);
      return rows.rows.map((r) => r.clinic_id);
    });

    assert.deepEqual(
      seenClinics,
      [expectedClinic],
      `Task ${i} saw foreign clinics: ${seenClinics.join(",")}`,
    );
  });

  await Promise.all(tasks);

  // Confirm PgBouncer operated in transaction mode with bounded backend server pool (<=10)
  const pgbClient = new pg.Client({ connectionString: PGBOUNCER_ADMIN_URL });
  await pgbClient.connect();
  try {
    const pools = await pgbClient.query("SHOW POOLS");
    const labPoolRow = pools.rows.find(
      (r) => r.database === "emmai_lab" && r.user === "emmai_app",
    );
    assert.ok(labPoolRow, "Expected emmai_lab / emmai_app row in PgBouncer SHOW POOLS");
    assert.equal(labPoolRow.pool_mode, "transaction");
    assert.ok(
      Number(labPoolRow.sv_active) + Number(labPoolRow.sv_idle) <= 10,
      "Server pool connections must stay <= default_pool_size (10)",
    );
  } finally {
    await pgbClient.end();
  }
});

test("5. Cursor-paginated TOAST JSONB import, 2-layer dedup, signed immutability & 72h batch rollback", async () => {
  const batchId = crypto.randomUUID();

  // Generate genuinely incompressible >4.5KB payload per record so PostgreSQL writes
  // external out-of-line TOAST chunks instead of compressing inline under ~2KB.
  const sourceDataset = Array.from({ length: 12 }, (_, idx) => ({
    sourceRecordId: `jane-${String(idx + 1).padStart(4, "0")}`,
    patientId: crypto.randomUUID(),
    patientName: `Jane Patient ${idx + 1}`,
    patientDob: "1985-03-14",
    soapPayload: {
      subjective: crypto.randomBytes(4500).toString("base64"),
      objective: `bp=120/80 visit=${idx + 1}`,
      assessment: "progressing",
      plan: "continue physio",
    },
  }));

  const fetchPage = async ({ afterSourceId, limit }) => {
    const startIdx = afterSourceId
      ? sourceDataset.findIndex((r) => r.sourceRecordId === afterSourceId) + 1
      : 0;
    return sourceDataset.slice(startIdx, startIdx + limit);
  };

  const firstRun = await importChartsCursorPaginated(appPool, {
    clinicId: CLINIC_A,
    batchId,
    fetchPage,
    pageSize: 5,
  });
  assert.equal(firstRun.insertedCount, 12);
  assert.equal(firstRun.dedupedCount, 0);

  // Idempotent re-run under a new batch ID deduplicates all 12 rows atomically
  const dupRun = await importChartsCursorPaginated(appPool, {
    clinicId: CLINIC_A,
    batchId: crypto.randomUUID(),
    fetchPage,
    pageSize: 5,
  });
  assert.equal(dupRun.insertedCount, 0);
  assert.equal(dupRun.dedupedCount, 12);

  // Confirm PostgreSQL actually wrote soap_payload out-of-line into pg_toast (>2KB compressed)
  const toastRes = await adminClient.query(
    `SELECT pg_column_size(soap_payload) AS stored_bytes,
            length(soap_payload::text) AS raw_bytes,
            pg_relation_size(c.reltoastrelid) AS toast_table_bytes
     FROM clinical_notes n
     CROSS JOIN pg_class c
     WHERE c.relname = 'clinical_notes'
       AND n.import_batch_id = $1
     LIMIT 1`,
    [batchId],
  );
  assert.ok(
    Number(toastRes.rows[0].stored_bytes) > 2000,
    `Expected compressed soap_payload > 2KB TOAST threshold, got ${toastRes.rows[0].stored_bytes}`,
  );
  assert.ok(
    Number(toastRes.rows[0].toast_table_bytes) > 0,
    "Expected pg_toast relation size > 0 for external out-of-line storage",
  );

  // Create one live post-import clinical note AND one signed clinical note during ongoing clinic operations
  const liveTag = `live-post-import-${crypto.randomUUID().slice(0, 8)}`;
  const signedId = await withClinicTx(appPool, CLINIC_A, async (c) => {
    await c.query(
      `INSERT INTO clinical_notes (clinic_id, patient_id, source_record_id, patient_identity_key, payload_sha256, soap_payload)
       VALUES ($1, $2, $3, $4, $5, '{"live":"appointment note"}'::jsonb)`,
      [
        CLINIC_A,
        crypto.randomUUID(),
        liveTag,
        `${liveTag}|1992-07-10`,
        crypto.createHash("sha256").update(liveTag).digest("hex"),
      ],
    );

    const signedRes = await c.query(
      `INSERT INTO clinical_notes (
         clinic_id, patient_id, source_record_id, patient_identity_key,
         payload_sha256, soap_payload, signed_at, content_sha256
       )
       VALUES ($1, $2, $3, $4, $5, '{"signed":"locked soap"}'::jsonb, now(), $5)
       RETURNING id`,
      [
        CLINIC_A,
        crypto.randomUUID(),
        `signed-${liveTag}`,
        `signed-${liveTag}|1992-07-10`,
        crypto.createHash("sha256").update(`signed-${liveTag}`).digest("hex"),
      ],
    );
    return signedRes.rows[0].id;
  });

  // Trigger guard MUST block modifying/deleting signed notes directly in DB
  await assert.rejects(
    async () => {
      await withClinicTx(appPool, CLINIC_A, async (c) => {
        await c.query(`DELETE FROM clinical_notes WHERE id = $1`, [signedId]);
      });
    },
    /immutable/i,
  );

  // 72h scoped rollback deletes ONLY unsigned rows belonging to batchId while preserving live/signed notes
  const revertRes = await revertImportBatch(appPool, { clinicId: CLINIC_A, batchId });
  assert.equal(revertRes.deletedRows, 12);

  await withClinicTx(appPool, CLINIC_A, async (c) => {
    const remainingBatch = await c.query(
      `SELECT count(*)::int AS cnt FROM clinical_notes WHERE import_batch_id = $1`,
      [batchId],
    );
    assert.equal(remainingBatch.rows[0].cnt, 0);

    const liveStillThere = await c.query(
      `SELECT count(*)::int AS cnt FROM clinical_notes WHERE source_record_id IN ($1, $2)`,
      [liveTag, `signed-${liveTag}`],
    );
    assert.equal(liveStillThere.rows[0].cnt, 2, "Live & signed clinical notes must survive batch rollback");
  });
});

test("6. Concurrent revertImportBatch lock, parallel duplicate workers & composite-FK clinic isolation", async () => {
  // 6a. Parallel duplicate workers hit ON CONFLICT DO NOTHING atomically without 23505 failures
  const batchRace = crypto.randomUUID();
  const sharedBatch = [
    {
      sourceRecordId: `race-rec-${crypto.randomUUID().slice(0, 8)}`,
      patientId: crypto.randomUUID(),
      patientName: "Concurrent Patient",
      patientDob: "1990-02-02",
      soapPayload: { visit: 1, undefinedField: undefined, notes: "race-safe" },
    },
  ];
  const fetchRacePage = async ({ afterSourceId }) => (afterSourceId ? [] : sharedBatch);

  const [w1, w2] = await Promise.all([
    importChartsCursorPaginated(appPool, { clinicId: CLINIC_A, batchId: batchRace, fetchPage: fetchRacePage }),
    importChartsCursorPaginated(appPool, { clinicId: CLINIC_A, batchId: batchRace, fetchPage: fetchRacePage }),
  ]);
  assert.equal(w1.insertedCount + w2.insertedCount, 1);
  assert.equal(w1.dedupedCount + w2.dedupedCount, 1);

  // Also test two different batchIds importing the same patient chart concurrently -> ON CONFLICT DO NOTHING
  const batchOther1 = crypto.randomUUID();
  const batchOther2 = crypto.randomUUID();
  const dupRec = [{
    sourceRecordId: `race-diff-${crypto.randomUUID().slice(0, 8)}`,
    patientId: crypto.randomUUID(),
    patientName: "Concurrent Diff Batch Patient",
    patientDob: "1991-04-04",
    soapPayload: { visit: 2, notes: "diff-batch-race" },
  }];
  const [d1, d2] = await Promise.all([
    importChartsCursorPaginated(appPool, { clinicId: CLINIC_A, batchId: batchOther1, fetchPage: async ({ afterSourceId }) => (afterSourceId ? [] : dupRec) }),
    importChartsCursorPaginated(appPool, { clinicId: CLINIC_A, batchId: batchOther2, fetchPage: async ({ afterSourceId }) => (afterSourceId ? [] : dupRec) }),
  ]);
  assert.equal(d1.insertedCount + d2.insertedCount, 1);
  assert.equal(d1.dedupedCount + d2.dedupedCount, 1);

  // 6b. Concurrent revertImportBatch calls serialize via FOR UPDATE (exactly 1 succeeds)
  const settled = await Promise.allSettled([
    revertImportBatch(appPool, { clinicId: CLINIC_A, batchId: batchRace }),
    revertImportBatch(appPool, { clinicId: CLINIC_A, batchId: batchRace }),
  ]);
  const fulfilled = settled.filter((r) => r.status === "fulfilled");
  const rejected = settled.filter((r) => r.status === "rejected");
  assert.equal(fulfilled.length, 1);
  assert.equal(fulfilled[0].value.deletedRows, 1);
  assert.equal(rejected.length, 1);
  assert.match(rejected[0].reason.message, /already reverted/i);

  // 6c. Composite FK (clinic_id, import_batch_id) prevents Clinic A from referencing Clinic B's batch UUID
  const clinicBBatch = crypto.randomUUID();
  await withClinicTx(appPool, CLINIC_B, async (c) => {
    await c.query(
      `INSERT INTO import_batches (id, clinic_id, source_system) VALUES ($1, $2, 'jane-app')`,
      [clinicBBatch, CLINIC_B],
    );
  });

  await assert.rejects(
    async () => {
      await withClinicTx(appPool, CLINIC_A, async (c) => {
        await c.query(
          `INSERT INTO clinical_notes (
             clinic_id, patient_id, source_record_id, patient_identity_key,
             payload_sha256, soap_payload, import_batch_id
           )
           VALUES ($1, $2, 'fk-cross-clinic', 'x|1990-01-01', repeat('c', 64), '{}'::jsonb, $3)`,
          [CLINIC_A, crypto.randomUUID(), clinicBBatch],
        );
      });
    },
    (err) => err.code === "23503",
    "Expected PostgreSQL foreign_key_violation (23503) on cross-clinic batch reference",
  );
});
