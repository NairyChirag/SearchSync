import type { Client } from "@opensearch-project/opensearch";
import { type LiveDocument, SEARCH_ALIAS } from "@searchsync/contracts";
import { prepareWrites, readDocuments, type VersionedWrite } from "@searchsync/versioning";
import type { Pool } from "pg";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";
import { queryValue, usePostgres } from "../../../tests/support/postgres.ts";
import {
  bulkWrite,
  createProductIndex,
  createSearchClient,
  IndexMissingError,
  pointAliasAt,
  removeOldTombstones,
  SearchUnavailableError,
} from "./index.ts";

const postgres = usePostgres();
let container: StartedTestContainer;
let client: Client;
let indices = 0;

beforeAll(async () => {
  container = await new GenericContainer("opensearchproject/opensearch:3.10.1")
    .withEnvironment({
      "discovery.type": "single-node",
      DISABLE_SECURITY_PLUGIN: "true",
      DISABLE_INSTALL_DEMO_CONFIG: "true",
      OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
      "action.auto_create_index": "false",
    })
    .withExposedPorts(9200)
    .withWaitStrategy(Wait.forHttp("/_cluster/health?wait_for_status=yellow", 9200))
    .withStartupTimeout(170_000)
    .start();
  client = createSearchClient(`http://${container.getHost()}:${container.getMappedPort(9200)}`);
});

afterAll(async () => {
  await client?.close();
  await container?.stop();
});

async function newIndex(): Promise<string> {
  indices += 1;
  const index = `products_test_${indices}`;
  await createProductIndex(client, index);
  return index;
}

async function stored(index: string, id: string): Promise<{ version: number; source: unknown }> {
  const { body } = await client.get({ index, id });
  return { version: Number(body._version), source: body._source };
}

const live = (id: string, changes: Partial<LiveDocument> = {}): LiveDocument => ({
  product_id: id,
  deleted: false,
  title: "a lamp",
  description: "",
  price_minor: 100,
  status: "active",
  seller_id: "1",
  seller_name: "Ann",
  seller_rating: 4.5,
  category_ids: [],
  category_names: [],
  ...changes,
});

const liveWrite = (id: string, version: string, changes?: Partial<LiveDocument>) => ({
  productId: id,
  version,
  document: live(id, changes),
});

const tombstone = (id: string, version: string): VersionedWrite => ({
  productId: id,
  version,
  document: { product_id: id, deleted: true, deleted_at: "2026-01-01T00:00:00.000Z" },
});

const written = { kind: "written" };
const superseded = { kind: "superseded" };

describe("bulkWrite", () => {
  test("reports each item of a mixed bulk separately, in order", async () => {
    const index = await newIndex();
    await bulkWrite(client, index, [liveWrite("2", "10")]);

    const outcomes = await bulkWrite(client, index, [
      liveWrite("1", "9"),
      liveWrite("2", "9", { title: "stale" }),
      // Lucene refuses a keyword longer than 32,766 bytes.
      liveWrite("3", "9", { seller_name: "x".repeat(32_767) }),
      liveWrite("2", "10", { title: "same version" }),
      tombstone("4", "9"),
    ]);

    expect(outcomes).toEqual([
      written,
      superseded,
      { kind: "rejected", reason: expect.stringContaining("seller_name.raw") },
      superseded,
      written,
    ]);
    expect(await stored(index, "2")).toEqual({ version: 10, source: live("2") });
    expect((await client.exists({ index, id: "3" })).body).toBe(false);
  });

  test("keeps versions exact beyond what a JavaScript number holds", async () => {
    const index = await newIndex();
    expect(await bulkWrite(client, index, [liveWrite("1", "9007199254740993")])).toEqual([written]);
    expect(await bulkWrite(client, index, [liveWrite("1", "9007199254740993")])).toEqual([
      superseded,
    ]);
    expect(await bulkWrite(client, index, [liveWrite("1", "9007199254740994")])).toEqual([written]);
  });

  test("reports a missing index and does not create it", async () => {
    const missing = "products_missing";
    await expect(bulkWrite(client, missing, [liveWrite("1", "1")])).rejects.toThrow(
      IndexMissingError,
    );
    expect((await client.indices.exists({ index: missing })).body).toBe(false);
  });

  test("never blames the documents for a blocked or closed index", async () => {
    const index = await newIndex();
    await client.indices.addBlock({ index, block: "write" });
    expect(await bulkWrite(client, index, [liveWrite("1", "1")])).toEqual([
      { kind: "retry", throttled: false, reason: expect.stringContaining("cluster_block") },
    ]);
    await client.indices.close({ index });
    await expect(bulkWrite(client, index, [liveWrite("1", "1")])).rejects.toThrow(
      SearchUnavailableError,
    );
  });

  test("notices when it was given another alias", async () => {
    const index = await newIndex();
    await client.indices.putAlias({ index, name: "other_alias" });
    await expect(bulkWrite(client, "other_alias", [liveWrite("1", "1")])).rejects.toThrow(
      /is an alias of/,
    );
  });
});

describe("createProductIndex", () => {
  test("rejects unknown fields and refuses to replace an index", async () => {
    const index = await newIndex();
    const surprise = { ...live("1"), surprise: true } as LiveDocument;
    expect(
      await bulkWrite(client, index, [{ productId: "1", version: "1", document: surprise }]),
    ).toEqual([{ kind: "rejected", reason: expect.stringContaining("surprise") }]);
    await expect(createProductIndex(client, index)).rejects.toThrow(/already_exists/);
  });
});

describe("removeOldTombstones", () => {
  const DAY_MS = 24 * 3_600_000;
  const tombstone = (id: string, ageDays: number, version = "5"): VersionedWrite => ({
    productId: id,
    version,
    document: {
      product_id: id,
      deleted: true,
      deleted_at: new Date(Date.now() - ageDays * DAY_MS).toISOString(),
    },
  });
  const ids = async (index: string) => {
    await client.indices.refresh({ index });
    const { body } = await client.search({ index, size: 1000, _source: false });
    return body.hits.hits.map((hit) => hit._id).sort();
  };

  test("removes only tombstones past the age, over several pages", async () => {
    const index = await newIndex();
    const old = Array.from({ length: 700 }, (_, i) => tombstone(`${i + 1000}`, 8));
    const product = { productId: "3", version: "5", document: live("3") };
    await bulkWrite(client, index, [...old, tombstone("1", 6), product]);
    expect(await removeOldTombstones(client, index, 7 * DAY_MS)).toBe(700);
    expect(await ids(index)).toEqual(["1", "3"]);
    expect(await removeOldTombstones(client, index, 7 * DAY_MS)).toBe(0);
  });

  test("keeps a product that was recreated after the tombstone was found", async () => {
    const index = await newIndex();
    await bulkWrite(client, index, [tombstone("1", 8), tombstone("2", 8)]);
    // Recreates product 1 between the search and the delete.
    const racing = Object.create(client) as Client;
    racing.bulk = (async (...args: Parameters<Client["bulk"]>) => {
      await bulkWrite(client, index, [{ productId: "1", version: "6", document: live("1") }]);
      return client.bulk(...args);
    }) as unknown as Client["bulk"];
    expect(await removeOldTombstones(racing, index, 7 * DAY_MS)).toBe(1);
    expect(await ids(index)).toEqual(["1"]);
  });
});

describe("pointAliasAt", () => {
  const aliasHolders = async () =>
    Object.keys((await client.indices.getAlias({ name: SEARCH_ALIAS })).body);

  const searchIds = async () => {
    const { body } = await client.search({ index: SEARCH_ALIAS, body: {} });
    return body.hits.hits.map((hit) => hit._id).sort();
  };

  test("moves the alias, hides tombstones, and changes nothing when it fails", async () => {
    const [first, second] = [await newIndex(), await newIndex()];
    await bulkWrite(client, first, [liveWrite("1", "1"), tombstone("2", "1")]);
    await bulkWrite(client, second, [liveWrite("3", "1"), tombstone("1", "1")]);
    await client.indices.refresh({ index: [first, second] });

    await pointAliasAt(client, first);
    expect(await aliasHolders()).toEqual([first]);
    expect(await searchIds()).toEqual(["1"]);

    await expect(pointAliasAt(client, "products_missing")).rejects.toThrow(/index_not_found/);
    expect(await aliasHolders()).toEqual([first]);

    await pointAliasAt(client, second);
    await pointAliasAt(client, second);
    expect(await aliasHolders()).toEqual([second]);
    expect(await searchIds()).toEqual(["3"]);
  });

  test("takes the alias away from a closed index too", async () => {
    const [first, second] = [await newIndex(), await newIndex()];
    await pointAliasAt(client, first);
    await client.indices.close({ index: first });
    await pointAliasAt(client, second);
    const { body } = await client.indices.getAlias({ name: SEARCH_ALIAS, expand_wildcards: "all" });
    expect(Object.keys(body)).toEqual([second]);
  });

  test("makes OpenSearch itself refuse writes through the alias", async () => {
    await pointAliasAt(client, await newIndex());
    await expect(client.index({ index: SEARCH_ALIAS, id: "1", body: live("1") })).rejects.toThrow(
      /no write index/,
    );
  });
});

/** Why the order in prepareWrites and the tombstones matter. Every interleaving is explicit. */
describe("the versioning rules", () => {
  async function marketplace(): Promise<{ pool: Pool; index: string }> {
    const { pool } = await postgres.migratedDatabase();
    await pool.query(`
      INSERT INTO seller (id, name, rating) VALUES (1, 'Ann', 4.5);
      INSERT INTO product (id, seller_id, title, description, price_minor, status) VALUES
        (1, 1, 'old', '', 100, 'active'), (2, 1, 'old', '', 100, 'active');
    `);
    return { pool, index: await newIndex() };
  }

  const rename = (pool: Pool) => pool.query("UPDATE product SET title = 'new' WHERE id = 1");

  const indexProduct = async (pool: Pool, index: string, id: string) =>
    bulkWrite(client, index, await prepareWrites(pool, [id]));

  test("reading before taking the version loses an update", async () => {
    const { pool, index } = await marketplace();

    // A slow worker reads first.
    const document = (await readDocuments(pool, ["1"])).get("1") as LiveDocument;
    // The product changes, and the worker that handles the change does everything right.
    await rename(pool);
    expect(await indexProduct(pool, index, "1")).toEqual([written]);
    // Only now does the slow worker take its version.
    const version = await queryValue<string>(pool, "SELECT nextval('doc_version_seq')");

    expect(await bulkWrite(client, index, [{ productId: "1", version, document }])).toEqual([
      written,
    ]);
    // The change is lost: no message is left that would write it again.
    expect((await stored(index, "1")).source).toMatchObject({ title: "old" });
  });

  test("a slow worker that pauses between its two statements loses nothing", async () => {
    const { pool, index } = await marketplace();
    let paused = false;
    const pausing = {
      query: async (sql: string, values?: unknown[]) => {
        const result = await pool.query(sql, values);
        if (!paused) {
          paused = true;
          await rename(pool);
          expect(await indexProduct(pool, index, "1")).toEqual([written]);
        }
        return result;
      },
    } as unknown as Pool;

    expect(await indexProduct(pausing, index, "1")).toEqual([superseded]);
    expect((await stored(index, "1")).source).toMatchObject({ title: "new" });
  });

  test("a slow worker that pauses between its read and its write loses nothing", async () => {
    const { pool, index } = await marketplace();
    const slowWrites = await prepareWrites(pool, ["1"]);
    expect(slowWrites[0]?.document).toMatchObject({ title: "old" });
    await rename(pool);
    expect(await indexProduct(pool, index, "1")).toEqual([written]);

    expect(await bulkWrite(client, index, slowWrites)).toEqual([superseded]);
    expect((await stored(index, "1")).source).toMatchObject({ title: "new" });
  });

  test("a tombstone stops a very late older write, but a real delete does not", async () => {
    const { pool, index } = await marketplace();
    // How long OpenSearch remembers the version of a really deleted document.
    await client.indices.putSettings({ index, body: { index: { gc_deletes: "0s" } } });
    await indexProduct(pool, index, "2");
    const lateWrites = await prepareWrites(pool, ["1", "2"]);
    const lateWriteOf = (id: string) => lateWrites.filter((write) => write.productId === id);
    await pool.query("DELETE FROM product");

    expect(await indexProduct(pool, index, "1")).toEqual([written]);
    // Product 2 is really deleted, also with a correct version.
    const version = Number(await queryValue(pool, "SELECT nextval('doc_version_seq')"));
    await client.delete({ index, id: "2", version, version_type: "external" });

    // Once OpenSearch has forgotten that delete, the late write brings product 2 back.
    await vi.waitFor(
      async () => {
        await client.indices.refresh({ index });
        expect(await bulkWrite(client, index, lateWriteOf("2"))).toEqual([written]);
      },
      { timeout: 30_000, interval: 100 },
    );
    expect((await stored(index, "2")).source).toMatchObject({ deleted: false });

    // The tombstone of product 1 is older still, and holds.
    expect(await bulkWrite(client, index, lateWriteOf("1"))).toEqual([superseded]);
    expect((await stored(index, "1")).source).toMatchObject({ product_id: "1", deleted: true });
  });
});
