import { Client, type Pool } from "pg";
import { describe, expect, onTestFinished, test, vi } from "vitest";
import { queryValue, type TestDatabase, usePostgres } from "../../../tests/support/postgres.ts";
import {
  HistoryChangedError,
  prepareNextWrites,
  prepareWrites,
  readDocuments,
  waitUntilVisible,
} from "./index.ts";

const postgres = usePostgres();

describe("waitUntilVisible", () => {
  /** Begins a transaction that changes something and returns its id as Debezium reports it. */
  async function openTransaction({ url }: TestDatabase): Promise<{ client: Client; xid: string }> {
    // Not from the pool, which cannot close while a failed test still holds a connection.
    const client = new Client({ connectionString: url });
    await client.connect();
    onTestFinished(() => client.end());
    await client.query("BEGIN");
    await client.query("INSERT INTO seller (name, rating) VALUES ('someone', 3)");
    const { rows } = await client.query<{ xid: string }>(
      "SELECT (pg_current_xact_id()::text::numeric % 4294967296)::text AS xid",
    );
    return { client, xid: rows[0]?.xid ?? "" };
  }

  const statusQueries = (query: { mock: { calls: unknown[][] } }) =>
    query.mock.calls.filter(([sql]) => String(sql).includes("pg_xact_status"));

  test("asks nothing when there are no transactions", async () => {
    const { pool } = await postgres.migratedDatabase();
    const query = vi.spyOn(pool, "query");
    await waitUntilVisible(pool, []);
    expect(query).not.toHaveBeenCalled();
  });

  test("waits for every transaction, and asks again only about unfinished ones", async () => {
    const database = await postgres.migratedDatabase();
    const { pool } = database;
    const first = await openTransaction(database);
    const second = await openTransaction(database);
    const query = vi.spyOn(pool, "query");

    let resolved = false;
    const waiting = waitUntilVisible(pool, [first.xid, second.xid, first.xid]).then(() => {
      resolved = true;
    });
    await vi.waitFor(() => expect(statusQueries(query).length).toBeGreaterThan(1));
    // The later transaction commits first.
    await second.client.query("COMMIT");
    await vi.waitFor(() => expect(statusQueries(query).at(-1)?.[1]).toEqual([[first.xid]]));
    const asked = statusQueries(query).length;
    await vi.waitFor(() => expect(statusQueries(query).length).toBeGreaterThan(asked));
    expect(resolved).toBe(false);

    await first.client.query("COMMIT");
    await waiting;
    expect(statusQueries(query)[0]?.[1]).toEqual([[first.xid, second.xid]]);
    expect(await queryValue(pool, "SELECT count(*)::int FROM seller")).toBe(2);
  });

  test("waits for a commit that is already in the WAL but not visible yet", async () => {
    const { pool } = await postgres.migratedDatabase();
    const setStandby = async (sql: string) => {
      await pool.query(sql);
      await pool.query("SELECT pg_reload_conf()");
    };
    const rowsBy = (xid: string) =>
      queryValue(pool, "SELECT count(*)::int FROM seller WHERE xmin = $1::xid", [xid]);

    // Commits now wait for a standby that does not exist, after writing the WAL.
    await setStandby("ALTER SYSTEM SET synchronous_standby_names = 'nobody'");
    let held = false;
    const writing = (async () => {
      // The setting takes a moment to arrive, so commit until one commit is held.
      while (!held) await pool.query("INSERT INTO seller (name, rating) VALUES ('someone', 3)");
    })();
    try {
      const xid = await vi.waitFor(() =>
        queryValue<string>(
          pool,
          `SELECT backend_xid::text FROM pg_stat_activity
           WHERE wait_event = 'SyncRep' AND datname = current_database()`,
        ),
      );
      held = true;
      expect(await rowsBy(xid)).toBe(0);
      await expect(waitUntilVisible(pool, [xid], { timeoutMs: 100 })).rejects.toThrow(xid);

      const waiting = waitUntilVisible(pool, [xid]);
      await setStandby("ALTER SYSTEM RESET synchronous_standby_names");
      await waiting;
      expect(await rowsBy(xid)).toBe(1);
    } finally {
      held = true;
      await setStandby("ALTER SYSTEM RESET synchronous_standby_names");
      await writing;
    }
  });

  test("reports a changed history for an aborted transaction", async () => {
    const database = await postgres.migratedDatabase();
    const { pool } = database;
    const { client, xid } = await openTransaction(database);
    await client.query("ROLLBACK");
    await expect(waitUntilVisible(pool, [xid])).rejects.toThrow(HistoryChangedError);
  });

  test("reports a changed history for an id this server has not reached", async () => {
    const database = await postgres.migratedDatabase();
    const { pool } = database;
    const { client, xid } = await openTransaction(database);
    await client.query("COMMIT");
    const future = (Number(xid) + 1_000_000).toString();
    await expect(waitUntilVisible(pool, [xid, future])).rejects.toThrow(HistoryChangedError);
  });

  test("a timeout is an ordinary error that names the unfinished transactions", async () => {
    const database = await postgres.migratedDatabase();
    const { pool } = database;
    const { xid } = await openTransaction(database);
    const error = await waitUntilVisible(pool, [xid], { timeoutMs: 50 }).catch((e) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error).not.toBeInstanceOf(HistoryChangedError);
    expect(error.message).toContain(xid);
  });

  test("the timeout also covers a query that hangs", async () => {
    const pool = { query: () => new Promise(() => {}) } as unknown as Pool;
    await expect(waitUntilVisible(pool, ["800"], { timeoutMs: 20 })).rejects.toThrow("800");
  });

  test("stops when the caller aborts", async () => {
    const database = await postgres.migratedDatabase();
    const { pool } = database;
    const { xid } = await openTransaction(database);
    const caller = new AbortController();
    const waiting = waitUntilVisible(pool, [xid], { signal: caller.signal });
    caller.abort(new Error("shutting down"));
    await expect(waiting).rejects.toThrow("shutting down");
    await expect(waitUntilVisible(pool, [xid], { signal: caller.signal })).rejects.toThrow(
      "shutting down",
    );
  });
});

/** Products 1 to 3. Product 1 has two categories, linked in descending id order. */
async function marketplace(): Promise<Pool> {
  const { pool } = await postgres.migratedDatabase();
  await pool.query(`
    INSERT INTO seller (id, name, rating) VALUES (7, 'Ann "A," {B}\\', 4.5), (8, 'Bob', 0);
    INSERT INTO category (id, name) VALUES (9, 'nine, {9}'), (10, 'ten "10"'), (11, 'unused');
    INSERT INTO product (id, seller_id, title, description, price_minor, status) VALUES
      (1, 7, 'one', '', 9007199254740991, 'active'),
      (2, 8, 'two', 'second', 0, 'draft'),
      (3, 8, 'three', 'third', 250, 'archived');
    INSERT INTO product_category (product_id, category_id) VALUES (1, 10), (1, 9), (3, 11);
  `);
  return pool;
}

const productOne = {
  product_id: "1",
  deleted: false,
  title: "one",
  description: "",
  price_minor: 9007199254740991,
  status: "active",
  seller_id: "7",
  seller_name: 'Ann "A," {B}\\',
  seller_rating: 4.5,
  category_ids: ["9", "10"],
  category_names: ["nine, {9}", 'ten "10"'],
};

describe("prepareWrites", () => {
  test("gives one write per distinct id, and a tombstone for a missing product", async () => {
    const pool = await marketplace();
    const writes = await prepareWrites(pool, ["1", "99", "2", "1", "99"]);

    expect(writes.map((write) => write.productId).sort()).toEqual(["1", "2", "99"]);
    expect(new Set(writes.map((write) => write.version))).toEqual(new Set(["1"]));
    const documents = new Map(writes.map((write) => [write.productId, write.document]));
    expect(documents.get("1")).toEqual(productOne);
    expect(documents.get("2")).toMatchObject({ price_minor: 0, seller_rating: 0 });
    expect(documents.get("2")).toMatchObject({ category_ids: [], category_names: [] });
    expect(documents.get("99")).toEqual({
      product_id: "99",
      deleted: true,
      deleted_at: expect.stringMatching(/^\d{4}-\d\d-\d\dT[\d:.]+Z$/),
    });
  });

  test("does nothing for no ids", async () => {
    const pool = await marketplace();
    expect(await prepareWrites(pool, [])).toEqual([]);
    expect(await queryValue(pool, "SELECT nextval('doc_version_seq')")).toBe("1");
  });
});

test.each([
  { name: "prepareWrites", prepare: (pool: Pool) => prepareWrites(pool, ["2"]) },
  { name: "prepareNextWrites", prepare: (pool: Pool) => prepareNextWrites(pool, "1", 1) },
])("$name sends its only read after the version has arrived", async ({ prepare }) => {
  const pool = await marketplace();
  const events: string[] = [];
  const recorder = {
    query: async (sql: string, values?: unknown[]) => {
      const name = sql.includes("nextval") ? "version" : "read";
      events.push(`${name} sent`);
      const result = await pool.query(sql, values);
      events.push(`${name} received`);
      // A change committed at the last moment before the read must be in the document.
      if (name === "version") await pool.query("UPDATE product SET title = 'new' WHERE id = 2");
      return result;
    },
  } as unknown as Pool;

  const [write] = await prepare(recorder);

  expect(events).toEqual(["version sent", "version received", "read sent", "read received"]);
  expect(write?.document).toMatchObject({ product_id: "2", title: "new" });
});

test("prepareNextWrites pages through existing products in id order", async () => {
  const pool = await marketplace();
  await pool.query("INSERT INTO product SELECT 20, 7, 'far', '', 1, 'active'");

  const first = await prepareNextWrites(pool, "0", 2);
  const second = await prepareNextWrites(pool, "2", 2);
  expect(first.map((write) => write.productId)).toEqual(["1", "2"]);
  expect(first[0]?.document).toEqual(productOne);
  expect(second.map((write) => write.productId)).toEqual(["3", "20"]);
  expect(BigInt(second[0]?.version ?? 0)).toBeGreaterThan(BigInt(first[0]?.version ?? 0));
  expect(await prepareNextWrites(pool, "20", 2)).toEqual([]);
});

test("readDocuments leaves out missing products and takes no version", async () => {
  const pool = await marketplace();
  const documents = await readDocuments(pool, ["3", "99", "1", "3"]);
  expect([...documents.keys()].sort()).toEqual(["1", "3"]);
  expect(documents.get("1")).toEqual(productOne);
  expect(await readDocuments(pool, [])).toEqual(new Map());
  expect(await queryValue(pool, "SELECT nextval('doc_version_seq')")).toBe("1");
});
