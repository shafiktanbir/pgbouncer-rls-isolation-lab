import pg from "pg";

const { Pool } = pg;

export function createLabPool({
  connectionString = process.env.DATABASE_URL ||
    "postgres://emmai_app:lab_app_pass@127.0.0.1:6439/emmai_lab",
  max = 40,
  statementTimeoutMs = 5000,
} = {}) {
  const pool = new Pool({
    connectionString,
    max,
    idleTimeoutMillis: 10000,
    connectionTimeoutMillis: 5000,
  });

  // Never emit named protocol prepared statements or session-scoped SET commands
  // under PgBouncer pool_mode = transaction.
  pool.on("error", (err) => {
    console.error("[pg-pool] unexpected idle client error:", err.message);
  });

  return {
    pool,
    statementTimeoutMs,
  };
}

/**
 * Executes a callback inside an explicit transaction bounded to one clinic_id
 * via transaction-local set_config(..., true). PgBouncer holds the backend
 * server connection for this transaction and safely returns it on COMMIT/ROLLBACK.
 */
export async function withClinicTx(pool, clinicId, fn, { statementTimeoutMs = 5000 } = {}) {
  if (!clinicId || typeof clinicId !== "string") {
    throw new Error("withClinicTx requires a valid clinicId UUID string");
  }

  const client = await pool.connect();
  let releaseErr = null;
  try {
    await client.query("BEGIN");
    await client.query(
      "SELECT set_config('statement_timeout', $1, true)",
      [String(statementTimeoutMs)],
    );
    await client.query(
      "SELECT set_config('app.current_clinic_id', $1, true)",
      [clinicId],
    );
    const result = await fn(client);
    await client.query("COMMIT");
    return result;
  } catch (err) {
    try {
      await client.query("ROLLBACK");
    } catch (rollbackErr) {
      // Destroy broken/desynced connection rather than returning it dirty to pg.Pool
      releaseErr = rollbackErr;
    }
    throw err;
  } finally {
    client.release(releaseErr);
  }
}
