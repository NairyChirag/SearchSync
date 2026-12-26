/**
 * Why spec 6.3 says what it says. These tests cover Postgres behaviour the pipeline depends
 * on, not our own code: if one fails after an upgrade, the versioning rules need another look.
 */
import type { Pool, PoolClient } from "pg";
import { describe, expect, test } from "vitest";
import { queryValue, usePostgres } from "./support/postgres.ts";

const postgres = usePostgres();

async function databaseWithSeller(): Promise<Pool> {
  const { pool } = await postgres.migratedDatabase();
  await pool.query("INSERT INTO seller (id, name, rating) VALUES (1, 'old name', 4)");
  return pool;
}

const renameSeller = (pool: Pool) => pool.query("UPDATE seller SET name = 'new name' WHERE id = 1");

const readName = (db: Pool | PoolClient): Promise<string> =>
  queryValue(db, "SELECT name FROM seller WHERE id = 1");

const takeVersion = async (db: Pool | PoolClient): Promise<bigint> =>
  BigInt(await queryValue<string>(db, "SELECT nextval('doc_version_seq')"));

async function withClient<T>(pool: Pool, use: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    return await use(client);
  } finally {
    // Closes the connection, so a failed test cannot leave a transaction open in the pool.
    client.release(true);
  }
}

describe("taking a version inside a REPEATABLE READ transaction", () => {
  test("fixes the snapshot, so a later read misses a change committed in between", async () => {
    const pool = await databaseWithSeller();
    await withClient(pool, async (reader) => {
      await reader.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
      await takeVersion(reader);

      await renameSeller(pool);

      expect(await readName(reader)).toBe("old name");
    });
  });

  test("can put the highest version on old data, which loses the update for good", async () => {
    const pool = await databaseWithSeller();
    await withClient(pool, async (slowIndexer) => {
      await slowIndexer.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
      await readName(slowIndexer);

      await renameSeller(pool);
      const correctWrite = { version: await takeVersion(pool), name: await readName(pool) };
      const staleWrite = {
        version: await takeVersion(slowIndexer),
        name: await readName(slowIndexer),
      };

      expect(correctWrite.name).toBe("new name");
      expect(staleWrite.name).toBe("old name");
      // OpenSearch keeps the higher version, so the old name would win.
      expect(staleWrite.version).toBeGreaterThan(correctWrite.version);
    });
  });
});

describe("taking a version in its own transaction, then reading in a new statement", () => {
  test("includes a change that was committed before the version was taken", async () => {
    const pool = await databaseWithSeller();
    await withClient(pool, async (indexer) => {
      await renameSeller(pool);
      await takeVersion(indexer);

      expect(await readName(indexer)).toBe("new name");
    });
  });

  test("includes a change that was committed between the version and the read", async () => {
    const pool = await databaseWithSeller();
    await withClient(pool, async (indexer) => {
      await takeVersion(indexer);
      await renameSeller(pool);

      expect(await readName(indexer)).toBe("new name");
    });
  });
});

describe("pg_xact_status, asked from another session", () => {
  const statusOf = (pool: Pool, transactionId: string): Promise<string> =>
    queryValue(pool, "SELECT pg_xact_status($1::xid8)", [transactionId]);

  test.each([
    { end: "COMMIT", finalStatus: "committed" },
    { end: "ROLLBACK", finalStatus: "aborted" },
  ])("says 'in progress' until $end, then '$finalStatus'", async ({ end, finalStatus }) => {
    const pool = await databaseWithSeller();
    await withClient(pool, async (writer) => {
      await writer.query("BEGIN");
      await writer.query("UPDATE seller SET name = 'new name' WHERE id = 1");
      const transactionId = await queryValue<string>(writer, "SELECT pg_current_xact_id()::text");
      expect(await statusOf(pool, transactionId)).toBe("in progress");

      await writer.query(end);

      expect(await statusOf(pool, transactionId)).toBe(finalStatus);
    });
  });
});
