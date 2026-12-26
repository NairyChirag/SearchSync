import { PUBLICATION, tableNames } from "@searchsync/contracts";
import type { Pool } from "pg";
import { describe, expect, test } from "vitest";
import { queryValue, usePostgres } from "./support/postgres.ts";

const postgres = usePostgres();

/** Seller 1 with product 1, which is in categories 1 and 2; category 3 is a child of 1. */
async function insertMarketplace(pool: Pool): Promise<void> {
  await pool.query(`
    INSERT INTO seller (id, name, rating) VALUES (1, 'Acme', 4.5);
    INSERT INTO category (id, name, parent_id) VALUES (1, 'Tools', NULL), (2, 'Garden', NULL), (3, 'Saws', 1);
    INSERT INTO product (id, seller_id, title, description, price_minor, status)
      VALUES (1, 1, 'Hammer', 'A hammer', 1999, 'active');
    INSERT INTO product_category (product_id, category_id) VALUES (1, 1), (1, 2);
  `);
}

const countRows = (pool: Pool, table: string): Promise<number> =>
  queryValue(pool, `SELECT count(*)::int FROM ${table}`);

/** For each table: a way to insert one row, and an update that touches exactly that row. */
const rowWrites = [
  {
    table: "seller",
    insert: "INSERT INTO seller (id, name, rating, row_version) VALUES (10, 'New', 3, $1)",
    update: "UPDATE seller SET name = 'Renamed', row_version = $1 WHERE id = 10",
  },
  {
    table: "category",
    insert: "INSERT INTO category (id, name, row_version) VALUES (10, 'New', $1)",
    update: "UPDATE category SET name = 'Renamed', row_version = $1 WHERE id = 10",
  },
  {
    table: "product",
    insert: `INSERT INTO product (id, seller_id, title, description, price_minor, status, row_version)
             VALUES (10, 1, 'New', '', 1, 'draft', $1)`,
    update: "UPDATE product SET title = 'Renamed', row_version = $1 WHERE id = 10",
  },
  {
    table: "product_category",
    insert: "INSERT INTO product_category (product_id, category_id, row_version) VALUES (1, 3, $1)",
    update: "UPDATE product_category SET row_version = $1 WHERE product_id = 1 AND category_id = 3",
  },
];

describe("row_version", () => {
  test("covers every domain table in this suite", () => {
    expect(rowWrites.map(({ table }) => table).sort()).toEqual([...tableNames].sort());
  });

  test.each(rowWrites)(
    "rises on every insert and update of $table, whatever the caller asks for",
    async ({ insert, update }) => {
      const { pool } = await postgres.migratedDatabase();
      await insertMarketplace(pool);
      const before = BigInt(
        await queryValue<string>(pool, "SELECT last_value FROM row_version_seq"),
      );

      // The caller asks for a very high version, then for very low ones.
      const inserted = BigInt(
        await queryValue<string>(pool, `${insert} RETURNING row_version`, ["9000000000000000000"]),
      );
      const updated = BigInt(
        await queryValue<string>(pool, `${update} RETURNING row_version`, [1]),
      );
      const updatedAgain = BigInt(
        await queryValue<string>(pool, `${update} RETURNING row_version`, [1]),
      );

      expect([inserted, updated, updatedAgain]).toEqual([before + 1n, before + 2n, before + 3n]);
    },
  );

  test("follows the committed order when many sessions update one row", async () => {
    const { pool } = await postgres.migratedDatabase();
    await pool.query("INSERT INTO seller (id, name, rating) VALUES (1, 'start', 4)");
    const versionOf = new Map<string, bigint>();

    // Every update appends its own label to the name it finds, so the final name lists the
    // updates in the order they were committed.
    const updateRepeatedly = async (worker: number): Promise<void> => {
      const client = await pool.connect();
      try {
        for (let i = 0; i < 10; i++) {
          const label = `${worker}.${i}`;
          await client.query("BEGIN");
          const version = await queryValue<string>(
            client,
            "UPDATE seller SET name = name || ' ' || $1 WHERE id = 1 RETURNING row_version",
            [label],
          );
          await client.query("COMMIT");
          versionOf.set(label, BigInt(version));
        }
      } finally {
        client.release();
      }
    };
    await Promise.all(Array.from({ length: 16 }, (_, worker) => updateRepeatedly(worker)));

    const history = await queryValue<string>(pool, "SELECT name FROM seller WHERE id = 1");
    const committedOrder = history.split(" ").slice(1);
    const versionOrder = [...versionOf.keys()].sort((a, b) =>
      Number((versionOf.get(a) ?? 0n) - (versionOf.get(b) ?? 0n)),
    );
    expect(committedOrder).toHaveLength(160);
    expect(committedOrder).toEqual(versionOrder);
  });

  test("is never shared by two rows, even in different tables written at the same time", async () => {
    const { pool } = await postgres.migratedDatabase();
    await insertMarketplace(pool);

    await Promise.all([
      pool.query(
        "INSERT INTO seller (id, name, rating) SELECT n, 's', 1 FROM generate_series(100, 599) n",
      ),
      pool.query("INSERT INTO category (id, name) SELECT n, 'c' FROM generate_series(100, 599) n"),
      pool.query(`INSERT INTO product (id, seller_id, title, description, price_minor, status)
                  SELECT n, 1, 'p', '', 0, 'draft' FROM generate_series(100, 599) n`),
    ]);
    await pool.query(
      "INSERT INTO product_category (product_id, category_id) SELECT n, n FROM generate_series(100, 599) n",
    );

    const { rows } = await pool.query<{ rows: number; versions: number }>(`
      SELECT count(*)::int AS rows, count(DISTINCT row_version)::int AS versions
      FROM (${tableNames.map((table) => `SELECT row_version FROM ${table}`).join(" UNION ALL ")})
    `);
    expect(rows[0]?.rows).toBeGreaterThan(1_500);
    expect(rows[0]?.versions).toBe(rows[0]?.rows);
  });
});

describe("deletes", () => {
  // 23001 is restrict_violation.
  const refused = { code: "23001" };

  test("a category that still has products cannot be deleted", async () => {
    const { pool } = await postgres.migratedDatabase();
    await insertMarketplace(pool);

    await expect(pool.query("DELETE FROM category WHERE id = 2")).rejects.toMatchObject(refused);

    expect(await countRows(pool, "category")).toBe(3);
    expect(await countRows(pool, "product_category")).toBe(2);
  });

  test("a seller that still has products cannot be deleted", async () => {
    const { pool } = await postgres.migratedDatabase();
    await insertMarketplace(pool);

    await expect(pool.query("DELETE FROM seller WHERE id = 1")).rejects.toMatchObject(refused);

    expect(await countRows(pool, "seller")).toBe(1);
    expect(await countRows(pool, "product")).toBe(1);
  });

  test("a seller and a category can be deleted once nothing uses them", async () => {
    const { pool } = await postgres.migratedDatabase();
    await insertMarketplace(pool);
    await pool.query("DELETE FROM product WHERE id = 1");

    await pool.query("DELETE FROM seller WHERE id = 1");
    await pool.query("DELETE FROM category WHERE id = 2");

    expect(await countRows(pool, "seller")).toBe(0);
    expect(await countRows(pool, "category")).toBe(2);
  });

  test("deleting a product removes its links and nobody else's", async () => {
    const { pool } = await postgres.migratedDatabase();
    await insertMarketplace(pool);
    await pool.query(`
      INSERT INTO product (id, seller_id, title, description, price_minor, status)
        VALUES (2, 1, 'Rake', '', 999, 'active');
      INSERT INTO product_category (product_id, category_id) VALUES (2, 2);
    `);

    await pool.query("DELETE FROM product WHERE id = 1");

    const { rows } = await pool.query("SELECT product_id, category_id FROM product_category");
    expect(rows).toEqual([{ product_id: "2", category_id: "2" }]);
    expect(await countRows(pool, "category")).toBe(3);
  });
});

describe("replication", () => {
  test("the publication contains exactly the four domain tables and the heartbeat", async () => {
    const { pool } = await postgres.migratedDatabase();

    const { rows } = await pool.query<{ table: string }>(
      `SELECT schemaname || '.' || tablename AS table
       FROM pg_publication_tables WHERE pubname = $1`,
      [PUBLICATION],
    );

    const published = rows.map(({ table }) => table).sort();
    expect(published).toEqual(
      ["pipeline.heartbeat", ...tableNames.map((table) => `public.${table}`)].sort(),
    );
  });

  test.each(tableNames)(
    "TRUNCATE is refused on %s, because nobody downstream would see it",
    async (table) => {
      const { pool } = await postgres.migratedDatabase();
      await expect(pool.query(`TRUNCATE ${table} CASCADE`)).rejects.toThrow(
        /TRUNCATE is not allowed/,
      );
    },
  );

  test.each(["seller", "category"])("%s sends complete old rows", async (table) => {
    const { pool } = await postgres.migratedDatabase();

    const replicaIdentity = await queryValue(
      pool,
      "SELECT relreplident FROM pg_class WHERE oid = $1::regclass",
      [table],
    );

    const FULL = "f";
    expect(replicaIdentity).toBe(FULL);
  });
});

test.each(["row_version_seq", "doc_version_seq"])(
  "%s caches no numbers in a session",
  async (sequence) => {
    const { pool } = await postgres.migratedDatabase();

    const cacheSize = await queryValue(
      pool,
      "SELECT cache_size::int FROM pg_sequences WHERE sequencename = $1",
      [sequence],
    );

    expect(cacheSize).toBe(1);
  },
);
