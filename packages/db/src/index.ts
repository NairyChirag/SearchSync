import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client, Pool } from "pg";

const MIGRATIONS_DIRECTORY = fileURLToPath(new URL("../../../db/migrations", import.meta.url));

// Any fixed number works, as long as nothing else in this database locks the same one.
const MIGRATION_LOCK = 7_326_001;

/**
 * Pool for the primary. bigint columns come back as strings, never rounded. With a timeout, a
 * query or a new connection that takes longer than this rejects.
 */
export function createPool(databaseUrl: string, timeoutMs?: number): Pool {
  // Strings are pg's default for bigint, so there is no type parser to set.
  const pool = new Pool({
    connectionString: databaseUrl,
    ...(timeoutMs && { query_timeout: timeoutMs, connectionTimeoutMillis: timeoutMs }),
  });
  // The pool replaces a lost idle connection by itself, but without a listener the process ends.
  pool.on("error", (error) => console.error("Lost an idle Postgres connection:", error.message));
  return pool;
}

/**
 * Applies the pending `*.sql` files in `db/migrations` in name order, one transaction each,
 * and returns the names applied. Safe to run from several processes at once. Rejects if an
 * already applied file has changed since.
 */
export async function migrate(
  databaseUrl: string,
  directory: string = MIGRATIONS_DIRECTORY,
): Promise<string[]> {
  const files = await readMigrations(directory);
  const client = new Client({ connectionString: databaseUrl });
  // A lost connection also rejects the running query. Without a listener it would end the process.
  client.on("error", () => {});
  await client.connect();
  try {
    // Held until the connection closes, so a second runner waits and then finds nothing to do.
    await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_LOCK]);
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        name       text        PRIMARY KEY,
        checksum   text        NOT NULL,
        applied_at timestamptz NOT NULL DEFAULT now()
      )`);
    const { rows } = await client.query<{ name: string; checksum: string }>(
      "SELECT name, checksum FROM schema_migrations",
    );
    const applied = new Map(rows.map((row) => [row.name, row.checksum]));

    for (const { name, checksum } of files) {
      if (applied.has(name) && applied.get(name) !== checksum) {
        throw new Error(`Migration ${name} has changed since it was applied`);
      }
    }
    const pending = files.filter(({ name }) => !applied.has(name));
    for (const migration of pending) await apply(client, migration);
    return pending.map(({ name }) => name);
  } finally {
    await client.end();
  }
}

interface Migration {
  name: string;
  sql: string;
  checksum: string;
}

async function readMigrations(directory: string): Promise<Migration[]> {
  const names = (await readdir(directory)).filter((name) => name.endsWith(".sql")).sort();
  return Promise.all(
    names.map(async (name) => {
      const sql = await readFile(join(directory, name), "utf8");
      return { name, sql, checksum: createHash("sha256").update(sql).digest("hex") };
    }),
  );
}

async function apply(client: Client, { name, sql, checksum }: Migration): Promise<void> {
  try {
    await client.query("BEGIN");
    await client.query(sql);
    await client.query("INSERT INTO schema_migrations (name, checksum) VALUES ($1, $2)", [
      name,
      checksum,
    ]);
    await client.query("COMMIT");
  } catch (error) {
    // Closing the connection, which migrate() does next, rolls the transaction back.
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(`Migration ${name} failed: ${reason}`, { cause: error });
  }
}
