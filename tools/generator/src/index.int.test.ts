import { createPool, migrate } from "@searchsync/db";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import type { Pool } from "pg";
import { afterAll, beforeAll, beforeEach, expect, test } from "vitest";
import { generate, scales } from "./index.ts";

const tables = ["seller", "category", "product", "product_category"];
let container: StartedPostgreSqlContainer;
let pool: Pool;
let url: string;

beforeAll(async () => {
  container = await new PostgreSqlContainer("postgres:18.7")
    .withCommand(["postgres", "-c", "wal_level=logical"])
    .start();
  url = container.getConnectionUri();
  await migrate(url);
  pool = createPool(url);
  await pool.query("DROP FUNCTION refuse_truncate() CASCADE");
});

afterAll(async () => {
  await pool?.end();
  await container?.stop();
});

beforeEach(async () => {
  await pool.query(`TRUNCATE ${tables.join(", ")} RESTART IDENTITY`);
});

async function checksums(): Promise<string[]> {
  const result: string[] = [];
  for (const table of tables) {
    const { rows } = await pool.query<{ sum: string }>(
      `SELECT md5(string_agg(line, ',' ORDER BY line)) AS sum
       FROM (SELECT (to_jsonb(t) - 'row_version')::text AS line FROM ${table} t) lines`,
    );
    result.push(rows[0]?.sum ?? "empty");
  }
  return result;
}

test("loads the tiny scale the same way twice", async () => {
  const result = await generate(url, { scale: scales.tiny, seed: 1 });
  expect(result).toMatchObject({ sellers: 20, categories: 20, products: 500 });
  const first = await checksums();

  await pool.query(`TRUNCATE ${tables.join(", ")} RESTART IDENTITY`);
  await generate(url, { scale: scales.tiny, seed: 1 });
  expect(await checksums()).toEqual(first);

  const { rows } = await pool.query(
    `SELECT (SELECT count(*) FROM product_category) AS links,
            (SELECT max(n) FROM (SELECT count(*) AS n FROM product_category
                                 GROUP BY category_id) sizes) AS largest`,
  );
  expect(rows).toEqual([{ links: String(result.links), largest: "50" }]);
});

test("new rows get ids after the loaded ones", async () => {
  await generate(url, { scale: scales.tiny, seed: 1 });
  const { rows } = await pool.query(
    "INSERT INTO seller (name, rating) VALUES ('x', 1) RETURNING id",
  );
  expect(rows).toEqual([{ id: "21" }]);
});

test("refuses to load over existing rows and leaves them alone", async () => {
  await pool.query("INSERT INTO category (name) VALUES ('existing')");
  const before = await checksums();
  await expect(generate(url, { scale: scales.tiny, seed: 1 })).rejects.toThrow(/already have rows/);
  expect(await checksums()).toEqual(before);
});

test("a lost connection rejects and changes nothing", async () => {
  const loading = expect(generate(url, { scale: scales.small, seed: 1 })).rejects.toThrow();
  await expect
    .poll(async () => {
      const { rowCount } = await pool.query(
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE pid <> pg_backend_pid() AND query LIKE 'COPY product (%'`,
      );
      return rowCount;
    })
    .toBe(1);
  await loading;
  expect(await checksums()).toEqual(["empty", "empty", "empty", "empty"]);
});

test("a failure part way through changes nothing", async () => {
  await pool.query(`
    CREATE FUNCTION fail_link() RETURNS trigger LANGUAGE plpgsql AS
      $$ BEGIN IF NEW.product_id = 400 THEN RAISE 'injected'; END IF; RETURN NEW; END $$;
    CREATE TRIGGER fail_link BEFORE INSERT ON product_category
      FOR EACH ROW EXECUTE FUNCTION fail_link()`);
  try {
    await expect(generate(url, { scale: scales.tiny, seed: 1 })).rejects.toThrow(/injected/);
  } finally {
    await pool.query("DROP FUNCTION fail_link CASCADE");
  }
  expect(await checksums()).toEqual(["empty", "empty", "empty", "empty"]);
  const { rows } = await pool.query(
    "INSERT INTO seller (name, rating) VALUES ('x', 1) RETURNING id",
  );
  expect(rows).toEqual([{ id: "1" }]);
});
