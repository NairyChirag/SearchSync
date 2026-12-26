import { tableNames } from "@searchsync/contracts";
import { generate, scales } from "@searchsync/generator";
import type { Pool } from "pg";
import { describe, expect, test } from "vitest";
import { queryValue, usePostgres } from "./support/postgres.ts";

const postgres = usePostgres();

const tiny = { scale: scales.tiny, seed: 1 };

/** Every row of every domain table as text, in a stable order. */
async function readContent(pool: Pool, { rowVersions = false } = {}): Promise<string[]> {
  const row = rowVersions ? "to_jsonb(t)" : "to_jsonb(t) - 'row_version'";
  const tables = await Promise.all(
    tableNames.map((table) =>
      pool.query<{ row: string }>(
        `SELECT '${table} ' || (${row})::text AS row FROM ${table} t ORDER BY 1`,
      ),
    ),
  );
  return tables.flatMap(({ rows }) => rows.map(({ row }) => row));
}

/** How many products each category or seller has, largest first and including zeros. */
async function productCounts(pool: Pool, groupedBy: "category" | "seller"): Promise<number[]> {
  const members =
    groupedBy === "category"
      ? "SELECT category_id AS id FROM product_category"
      : "SELECT seller_id AS id FROM product";
  const { rows } = await pool.query<{ products: number }>(`
    SELECT count(m.id)::int AS products
    FROM ${groupedBy} g LEFT JOIN (${members}) m ON m.id = g.id
    GROUP BY g.id ORDER BY products DESC
  `);
  return rows.map(({ products }) => products);
}

const sum = (numbers: number[]): number => numbers.reduce((total, n) => total + n, 0);

describe("the generated rows", () => {
  test("number exactly what the scale asks for, and match the reported counts", async () => {
    const { url, pool } = await postgres.migratedDatabase();

    const result = await generate(url, tiny);

    const count = (table: string) => queryValue(pool, `SELECT count(*)::int FROM ${table}`);
    const { sellers, categories, products } = scales.tiny;
    expect(await count("seller")).toBe(sellers);
    expect(await count("category")).toBe(categories);
    expect(await count("product")).toBe(products);
    expect(result).toMatchObject({
      sellers,
      categories,
      products,
      links: await count("product_category"),
    });
  });

  test("have ids that run from 1 without gaps", async () => {
    const { url, pool } = await postgres.migratedDatabase();

    await generate(url, tiny);

    const idRange = async (table: string) => {
      const { rows } = await pool.query(
        `SELECT min(id)::int AS first, max(id)::int AS last FROM ${table}`,
      );
      return rows[0];
    };
    expect(await idRange("seller")).toEqual({ first: 1, last: scales.tiny.sellers });
    expect(await idRange("category")).toEqual({ first: 1, last: scales.tiny.categories });
    expect(await idRange("product")).toEqual({ first: 1, last: scales.tiny.products });
  });

  test("put exactly largestCategory products in the largest category", async () => {
    const { url, pool } = await postgres.migratedDatabase();

    await generate(url, tiny);

    const [largest] = await productCounts(pool, "category");
    expect(largest).toBe(scales.tiny.largestCategory);
  });

  test("give every product 1 to 4 distinct categories", async () => {
    const { url, pool } = await postgres.migratedDatabase();

    await generate(url, tiny);

    const { rows } = await pool.query<{ categories: number }>(`
      SELECT DISTINCT count(DISTINCT pc.category_id)::int AS categories
      FROM product p LEFT JOIN product_category pc ON pc.product_id = p.id
      GROUP BY p.id
    `);
    for (const { categories } of rows) {
      expect(categories).toBeGreaterThanOrEqual(1);
      expect(categories).toBeLessThanOrEqual(4);
    }
  });

  /**
   * Skew is measured as the share held by the largest tenth of the groups. An even spread gives
   * that tenth 10%, or about 12% with random noise at this scale, so 15% is clearly skewed. We
   * do not ask for more, because the fixed size of the largest category limits all the others.
   * That category is left out, since on its own it could make an even spread look skewed.
   */
  test("are skewed across categories and sellers, not just in one hot category", async () => {
    const { url, pool } = await postgres.migratedDatabase();

    await generate(url, { scale: scales.small, seed: 1 });

    const shareOfLargestTenth = (counts: number[]): number =>
      sum(counts.slice(0, Math.ceil(counts.length / 10))) / sum(counts);
    const [largestCategory, ...otherCategories] = await productCounts(pool, "category");
    const sellers = await productCounts(pool, "seller");
    expect(largestCategory).toBe(scales.small.largestCategory);
    expect(shareOfLargestTenth(otherCategories)).toBeGreaterThan(0.15);
    expect(shareOfLargestTenth(sellers)).toBeGreaterThan(0.15);
  });
});

describe("the seed", () => {
  test("always gives the same rows, apart from row_version", async () => {
    const first = await postgres.migratedDatabase();
    const second = await postgres.migratedDatabase();

    await generate(first.url, tiny);
    await generate(second.url, tiny);

    expect(await readContent(second.pool)).toEqual(await readContent(first.pool));
  });

  test("gives different rows when it is different", async () => {
    const first = await postgres.migratedDatabase();
    const second = await postgres.migratedDatabase();

    await generate(first.url, { ...tiny, seed: 1 });
    await generate(second.url, { ...tiny, seed: 2 });

    expect(await readContent(second.pool)).not.toEqual(await readContent(first.pool));
  });
});

describe("tables that already have rows", () => {
  test("are refused and left exactly as they were", async () => {
    const { url, pool } = await postgres.migratedDatabase();
    await generate(url, tiny);
    const before = await readContent(pool, { rowVersions: true });

    await expect(generate(url, { ...tiny, seed: 2 })).rejects.toThrow();

    expect(await readContent(pool, { rowVersions: true })).toEqual(before);
  });

  test.each([
    // The ids do not collide with generated ones, so only a deliberate check can refuse them.
    { table: "seller", insert: "INSERT INTO seller (id, name, rating) VALUES (1000000, 'x', 1)" },
    { table: "category", insert: "INSERT INTO category (id, name) VALUES (1000000, 'x')" },
  ])(
    "are refused when only $table has a row, and accepted once it is gone",
    async ({ table, insert }) => {
      const { url, pool } = await postgres.migratedDatabase();
      await pool.query(insert);
      const before = await readContent(pool, { rowVersions: true });

      await expect(generate(url, tiny)).rejects.toThrow();
      expect(await readContent(pool, { rowVersions: true })).toEqual(before);

      await pool.query(`DELETE FROM ${table}`);
      await expect(generate(url, tiny)).resolves.toMatchObject({ products: scales.tiny.products });
    },
  );
});

test("rows inserted without an id afterwards get the next free one", async () => {
  const { url, pool } = await postgres.migratedDatabase();
  await generate(url, tiny);

  const insertReturningId = async (sql: string): Promise<number> =>
    Number(await queryValue<string>(pool, `${sql} RETURNING id`));
  const seller = await insertReturningId("INSERT INTO seller (name, rating) VALUES ('new', 5)");
  const category = await insertReturningId("INSERT INTO category (name) VALUES ('new')");
  const product = await insertReturningId(
    `INSERT INTO product (seller_id, title, description, price_minor, status)
     VALUES (1, 'new', '', 1, 'draft')`,
  );

  expect(seller).toBeGreaterThan(scales.tiny.sellers);
  expect(category).toBeGreaterThan(scales.tiny.categories);
  expect(product).toBeGreaterThan(scales.tiny.products);
});
