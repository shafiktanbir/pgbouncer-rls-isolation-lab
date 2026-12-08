import crypto from "node:crypto";
import { withClinicTx } from "./db.mjs";

export function normalizePatientIdentityKey({ fullName, dob }) {
  const cleanName = String(fullName || "")
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ");
  const cleanDob = String(dob || "").trim();
  return `${cleanName}|${cleanDob}`;
}

/**
 * Deterministic key-sorted JSON serializer matching JSON.stringify undefined semantics
 * (omits undefined object properties; converts undefined array slots to null).
 */
export function stableStringify(val) {
  if (val === undefined) {
    return undefined;
  }
  if (val === null || typeof val !== "object") {
    return JSON.stringify(val);
  }
  if (Array.isArray(val)) {
    return `[${val.map((item) => (item === undefined ? "null" : stableStringify(item))).join(",")}]`;
  }
  const keys = Object.keys(val).sort();
  const entries = [];
  for (const k of keys) {
    if (val[k] === undefined) continue;
    const serialized = stableStringify(val[k]);
    if (serialized !== undefined) {
      entries.push(`${JSON.stringify(k)}:${serialized}`);
    }
  }
  return `{${entries.join(",")}}`;
}

export function computePayloadSha256(payload) {
  return crypto
    .createHash("sha256")
    .update(stableStringify(payload) ?? "")
    .digest("hex");
}

/**
 * Streams historical patient charts using cursor-keyset pagination (afterSourceId)
 * rather than OFFSET/LIMIT scans so oversized PostgreSQL TOAST JSONB payloads are
 * deduplicated and inserted safely in bounded transactions while live bookings run.
 *
 * 2-layer unique deduplication (atomic via ON CONFLICT DO NOTHING):
 *   1. (clinic_id, source_record_id) unique partial index
 *   2. (clinic_id, patient_identity_key, payload_sha256) unique index
 */
export async function importChartsCursorPaginated(
  pool,
  { clinicId, batchId, sourceSystem = "jane-app-export", fetchPage, pageSize = 50 },
) {
  await withClinicTx(pool, clinicId, async (client) => {
    await client.query(
      `INSERT INTO import_batches (id, clinic_id, source_system)
       VALUES ($1, $2, $3)
       ON CONFLICT (id) DO NOTHING`,
      [batchId, clinicId, sourceSystem],
    );
  });

  let cursor = null;
  let totalProcessed = 0;
  let insertedCount = 0;
  let dedupedCount = 0;

  while (true) {
    const page = await fetchPage({ afterSourceId: cursor, limit: pageSize });
    if (!page || page.length === 0) break;

    const batchCounts = await withClinicTx(pool, clinicId, async (client) => {
      // Lock parent batch row FOR NO KEY UPDATE upfront (preventing FOR SHARE -> UPDATE
      // lock-upgrade deadlocks across concurrent workers on the same batch, while stopping
      // further pages immediately once revertImportBatch marks reverted_at).
      const batchCheck = await client.query(
        `SELECT reverted_at FROM import_batches WHERE id = $1 FOR NO KEY UPDATE`,
        [batchId],
      );
      if (batchCheck.rowCount === 0) {
        throw new Error(`Import batch ${batchId} not found for clinic`);
      }
      if (batchCheck.rows[0].reverted_at) {
        throw new Error(`Import batch ${batchId} was reverted during migration`);
      }

      let pageInserted = 0;
      let pageDeduped = 0;

      for (const rec of page) {
        const patientKey = normalizePatientIdentityKey({
          fullName: rec.patientName,
          dob: rec.patientDob,
        });
        const payloadSha = computePayloadSha256(rec.soapPayload);

        // Atomic deduplication across both unique indexes without TOCTOU races
        const insertRes = await client.query(
          `INSERT INTO clinical_notes (
             clinic_id, patient_id, source_record_id, patient_identity_key,
             payload_sha256, soap_payload, import_batch_id
           )
           VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)
           ON CONFLICT DO NOTHING
           RETURNING id`,
          [
            clinicId,
            rec.patientId,
            rec.sourceRecordId,
            patientKey,
            payloadSha,
            JSON.stringify(rec.soapPayload),
            batchId,
          ],
        );

        if (insertRes.rowCount === 0) {
          pageDeduped += 1;
        } else {
          pageInserted += 1;
        }
      }

      if (pageInserted > 0) {
        await client.query(
          `UPDATE import_batches
           SET rows_inserted = rows_inserted + $2
           WHERE id = $1`,
          [batchId, pageInserted],
        );
      }

      return { pageInserted, pageDeduped };
    });

    insertedCount += batchCounts.pageInserted;
    dedupedCount += batchCounts.pageDeduped;
    totalProcessed += page.length;
    cursor = page[page.length - 1].sourceRecordId;

    if (page.length < pageSize) break;
  }

  await withClinicTx(pool, clinicId, async (client) => {
    await client.query(
      `UPDATE import_batches SET completed_at = now() WHERE id = $1 AND completed_at IS NULL AND reverted_at IS NULL`,
      [batchId],
    );
  });

  return { batchId, totalProcessed, insertedCount, dedupedCount };
}

/**
 * Reverses ONLY unsigned notes inserted by a specific import batch within a 72-hour window,
 * serialized via FOR UPDATE and guarded with reverted_at IS NULL.
 */
export async function revertImportBatch(
  pool,
  { clinicId, batchId, now = null, maxWindowHours = 72 },
) {
  const nowParam = now ? new Date(now).toISOString() : null;

  return withClinicTx(pool, clinicId, async (client) => {
    const batchRes = await client.query(
      `SELECT id, started_at, reverted_at,
              EXTRACT(EPOCH FROM (COALESCE($2::timestamptz, now()) - started_at)) / 3600.0 AS elapsed_hours
       FROM import_batches
       WHERE id = $1
       FOR UPDATE`,
      [batchId, nowParam],
    );

    if (batchRes.rowCount === 0) {
      throw new Error(`Import batch ${batchId} not found for clinic`);
    }

    const batch = batchRes.rows[0];
    if (batch.reverted_at) {
      throw new Error(`Import batch ${batchId} already reverted`);
    }

    const elapsedHours = Number(batch.elapsed_hours);
    if (elapsedHours > maxWindowHours) {
      throw new Error(
        `Batch ${batchId} exceeded ${maxWindowHours}h rollback window (${elapsedHours.toFixed(1)}h elapsed)`,
      );
    }

    const delRes = await client.query(
      `DELETE FROM clinical_notes
       WHERE import_batch_id = $1 AND signed_at IS NULL`,
      [batchId],
    );

    const updRes = await client.query(
      `UPDATE import_batches
       SET reverted_at = COALESCE($2::timestamptz, now())
       WHERE id = $1 AND reverted_at IS NULL
       RETURNING reverted_at`,
      [batchId, nowParam],
    );
    if (updRes.rowCount !== 1) {
      throw new Error(`Import batch ${batchId} already reverted`);
    }

    return {
      batchId,
      deletedRows: delRes.rowCount,
    };
  });
}
