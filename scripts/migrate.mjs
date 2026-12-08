import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const migrationPath = path.resolve(__dirname, "../migrations/001_rls_and_toast.sql");
const adminUrl =
  process.env.ADMIN_DATABASE_URL ||
  "postgres://postgres:lab_admin_pass@127.0.0.1:5439/emmai_lab";

const sql = fs.readFileSync(migrationPath, "utf8");
const client = new pg.Client({ connectionString: adminUrl });

async function main() {
  await client.connect();
  try {
    await client.query(sql);
    console.log("Applied migrations/001_rls_and_toast.sql successfully.");
  } finally {
    await client.end();
  }
}

main().catch((err) => {
  console.error("Migration failed:", err);
  process.exit(1);
});
