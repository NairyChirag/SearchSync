import type { Client } from "@opensearch-project/opensearch";
import { createPool, migrate } from "@searchsync/db";
import { bulkWrite, createProductIndex, createSearchClient } from "@searchsync/search";
import { prepareWrites } from "@searchsync/versioning";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import type { Pool } from "pg";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, beforeAll, beforeEach, expect, test } from "vitest";
import { compare } from "./index.ts";

let postgres: StartedPostgreSqlContainer;
let opensearch: StartedTestContainer;
let pool: Pool;
let client: Client;
let index: string;
let indexes = 0;

beforeAll(async () => {
  [postgres, opensearch] = await Promise.all([
    new PostgreSqlContainer("postgres:18.7").start(),
    new GenericContainer("opensearchproject/opensearch:3.10.1")
      .withEnvironment({
        "discovery.type": "single-node",
        "action.auto_create_index": "false",
        DISABLE_SECURITY_PLUGIN: "true",
        DISABLE_INSTALL_DEMO_CONFIG: "true",
        OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
      })
      .withExposedPorts(9200)
      .withWaitStrategy(Wait.forHttp("/_cluster/health", 9200).forStatusCode(200))
      .withStartupTimeout(150_000)
      .start(),
  ]);
  await migrate(postgres.getConnectionUri());
  pool = createPool(postgres.getConnectionUri());
  await pool.query("DROP FUNCTION refuse_truncate() CASCADE");
  client = createSearchClient(`http://${opensearch.getHost()}:${opensearch.getMappedPort(9200)}`);
});

afterAll(async () => {
  await Promise.all([pool?.end(), client?.close()]);
  await Promise.all([postgres?.stop(), opensearch?.stop()]);
});

const allIds = Array.from({ length: 25 }, (_, i) => String(i + 1));

beforeEach(async () => {
  index = `compare_${++indexes}`;
  await createProductIndex(client, index);
  await pool.query("TRUNCATE seller, category, product, product_category RESTART IDENTITY");
  await pool.query(`
    INSERT INTO seller (name, rating) VALUES ('Fern & Co', 4.5), ('Oak Lane', 0);
    INSERT INTO category (name) SELECT 'Category ' || n FROM generate_series(1, 12) n;
    INSERT INTO product (seller_id, title, description, price_minor, status)
      SELECT 1 + n % 2, 'Product ' || n, 'Text', n * 100, 'active' FROM generate_series(1, 25) n;
    INSERT INTO product_category (product_id, category_id)
      SELECT n, c FROM generate_series(1, 25) n, (VALUES (12), (2), (9)) v(c)`);
  await sync(allIds);
});

async function sync(ids: string[]) {
  const outcomes = await bulkWrite(client, index, await prepareWrites(pool, ids));
  expect(outcomes.every((outcome) => outcome.kind === "written")).toBe(true);
}

const run = () => compare(pool, client, index, { pageSize: 4, concurrency: 3 });

test("finds nothing when both sides agree, including tombstones", async () => {
  await pool.query("DELETE FROM product WHERE id = 7");
  await sync(["7"]);
  expect(await run()).toEqual({ products: 24, documents: 24, differenceCount: 0, examples: [] });
});

test("finds every kind of difference", async () => {
  await pool.query("DELETE FROM product WHERE id = 3");
  await pool.query("DELETE FROM product_category WHERE product_id = 5 AND category_id = 9");
  await pool.query("UPDATE product SET price_minor = 1, title = 'New' WHERE id = 6");
  await client.delete({ index, id: "20" });
  await client.index({ index, id: "21", body: { product_id: "21", deleted: true } });

  const result = await run();
  expect(result).toMatchObject({ products: 24, documents: 23, differenceCount: 5 });
  expect(result.examples.sort((a, b) => Number(a.productId) - Number(b.productId))).toEqual([
    { productId: "3", kind: "extra" },
    { productId: "5", kind: "different", fields: ["category_ids", "category_names"] },
    { productId: "6", kind: "different", fields: ["price_minor", "title"] },
    { productId: "20", kind: "missing" },
    { productId: "21", kind: "tombstone" },
  ]);
});

test("counts every difference but lists only some", async () => {
  await pool.query("UPDATE seller SET name = 'Renamed'");
  const result = await compare(pool, client, index, { maxExamples: 2 });
  expect(result.differenceCount).toBe(25);
  expect(result.examples).toHaveLength(2);
});
