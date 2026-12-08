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

function stableStringify(val) {
  if (val === null || typeof val !== "object") {
    return JSON.stringify(val);
  }
  if (Array.isArray(val)) {
    return `[${val.map(stableStringify).join(",")}]`;
  }
  const keys = Object.keys(val).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify(val[k])}`).join(",")}}`;
}

export function computePayloadSha256(payload) {
  return crypto
    .createHash("sha256")
    .update(stableStringify(payload))
    .digest("hex");
}

/**
 * Streams historical patient charts using cursor-keyset pagination (afterSourceId)
 * rather than OFFSET/LIMIT scans so oversized PostgreSQL TOAST JSONB payloads are
 * deduplicated and inserted safely in small bounded transactions while live bookings run.
 *
 * 3-tier deduplication:
 *   1. (clinic_id, source_record_id) unique constraint
 *   2. (clinic_id, patient_identity_key, payload_sha256) unique constraint
 *   3. Application-level deterministic canonical hash check inside tx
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
      let pageInserted = 0;
      let pageDeduped = 0;

      for (const rec of page) {
        const patientKey = normalizePatientIdentityKey({
          fullName: rec.patientName,
          dob: rec.patientDob,
        });
        const payloadSha = computePayloadSha256(rec.soapPayload);

        // Tier 1 + Tier 2 guard via explicit check/savepoint-free conflict handling:
        // Check source_record_id or normalized patient+payload hash first inside RLS-scoped tx,
        // backed by unique constraints in Postgres.
        const existing = await client.query(
          `SELECT id FROM clinical_notes
           WHERE (source_record_id = $1)
              OR (patient_identity_key = $2 AND payload_sha256 = $3)
           LIMIT 1`,
          [rec.sourceRecordId, patientKey, payloadSha],
        );

        if (existing.rowCount > 0) {
          pageDeduped += 1;
          continue;
        }

        await client.query(
          `INSERT INTO clinical_notes (
             clinic_id, patient_id, source_record_id, patient_identity_key,
             payload_sha256, soap_payload, import_batch_id
           )
           VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)`,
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
        pageInserted += 1;
      }

      await client.query(
        `UPDATE import_batches
         SET rows_inserted = rows_inserted + $2
         WHERE id = $1`,
        [batchId, pageInserted],
      );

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
      `UPDATE import_batches SET completed_at = now() WHERE id = $1`,
      [batchId],
    );
  });

  return { batchId, totalProcessed, insertedCount, dedupedCount };
}

/**
 * Reverses ONLY unsigned notes inserted by a specific import batch within a 72-hour window,
 * preserving all live clinical writes created concurrently or afterward.
 */
export async function revertImportBatch(
  pool,
  { clinicId, batchId, now = new Date(), maxWindowHours = 72 },
) {
  return withClinicTx(pool, clinicId, async (client) => {
    const batchRes = await client.query(
      `SELECT id, started_at, reverted_at FROM import_batches WHERE id = $1`,
      [batchId],
    );
    if (batchRes.rowCount === 0) {
      throw new Error(`Import batch ${batchId} not found for clinic`);
    }
    const batch = batchRes.rows[0];
    if (batch.reverted_at) {
      throw new Error(`Import batch ${batchId} already reverted`);
    }

    const elapsedHours =
      (now.getTime() - new Date(batch.started_at).getTime()) / (1000 * 60 * 60);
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

    await client.query(
      `UPDATE import_batches SET reverted_at = $2 WHERE id = $1`,
      [batchId, now.toISOString()],
    );

    return {
      batchId,
      deletedRows: delRes.rowCount,
    };
  });
}
