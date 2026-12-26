import { readFile } from "node:fs/promises";
import { Client } from "@opensearch-project/opensearch";
import { type LiveDocument, SEARCH_ALIAS } from "@searchsync/contracts";
import type { FastifyInstance } from "fastify";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, beforeAll, expect, test } from "vitest";
import { buildApp } from "./app.ts";

const INDEX = "products_test";
const mapping = new URL("../../../packages/contracts/opensearch/products_v1.json", import.meta.url);

let container: StartedTestContainer;
let client: Client;
let app: FastifyInstance;

const product = (id: number, fields: Partial<LiveDocument>): LiveDocument => ({
  product_id: String(id),
  deleted: false,
  title: "Plain thing",
  description: "",
  price_minor: 1_000,
  status: "active",
  seller_id: "1",
  seller_name: "Acme",
  seller_rating: 4.5,
  category_ids: [],
  category_names: [],
  ...fields,
});
const globex = { seller_id: "2", seller_name: "Globex", seller_rating: 3.2 };
const documents: LiveDocument[] = [
  product(1, {
    title: "Desk lamp",
    description: "Warm light",
    price_minor: 2_500,
    category_ids: ["10", "11"],
    category_names: ["Lighting", "Office"],
  }),
  product(2, {
    title: "Floor cushion",
    description: "Matches any lamp",
    price_minor: 4_000,
    category_ids: ["11"],
    category_names: ["Office"],
  }),
  product(3, { ...globex, title: "Oak desk", price_minor: 30_000, status: "draft" }),
  // Equal prices, ratings and scores, spread over the shards.
  ...Array.from({ length: 25 }, (_, i) => product(100 + i, globex)),
];

beforeAll(async () => {
  container = await new GenericContainer("opensearchproject/opensearch:3.10.1")
    .withEnvironment({
      "discovery.type": "single-node",
      DISABLE_SECURITY_PLUGIN: "true",
      DISABLE_INSTALL_DEMO_CONFIG: "true",
      DISABLE_PERFORMANCE_ANALYZER_AGENT_CLI: "true",
      OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
    })
    .withExposedPorts(9200)
    .withWaitStrategy(Wait.forHttp("/_cluster/health?wait_for_status=yellow", 9200))
    .withStartupTimeout(170_000)
    .start();
  client = new Client({ node: `http://${container.getHost()}:${container.getMappedPort(9200)}` });
  await client.indices.create({ index: INDEX, body: JSON.parse(await readFile(mapping, "utf8")) });
  await client.indices.putAlias({
    index: INDEX,
    name: SEARCH_ALIAS,
    body: { filter: { term: { deleted: false } } },
  });
  const tombstone = { product_id: "4", deleted: true, deleted_at: "2026-01-01T00:00:00Z" };
  const { body } = await client.bulk({
    index: INDEX,
    refresh: true,
    body: [...documents, tombstone].flatMap((document) => [
      { index: { _id: document.product_id } },
      document,
    ]),
  });
  expect(body.errors).toBe(false);
  // Generous: the first searches on a busy machine are slow, and timeouts have their own tests.
  app = buildApp(client, { timeoutMs: 30_000 });
});

afterAll(async () => {
  await client?.close();
  await container?.stop();
});

async function search(query: Record<string, string> = {}) {
  const response = await app.inject({ url: "/search", query });
  expect(response.statusCode, response.body).toBe(200);
  return response.json();
}
const ids = (result: { hits: LiveDocument[] }) => result.hits.map((hit) => hit.product_id);

test("finds everything except tombstones", async () => {
  const result = await search({ size: "100" });
  expect(result.total).toBe(documents.length);
  expect(ids(result).sort()).toEqual(documents.map((document) => document.product_id).sort());
  const { deleted: _, ...expected } = documents[0] as LiveDocument;
  expect(result.hits.find((hit: LiveDocument) => hit.product_id === "1")).toEqual(expected);
  expect(result.next_cursor).toBe(null);
});

test("searches title, description, seller and category names, best match first", async () => {
  expect(ids(await search({ q: "lamp" }))).toEqual(["1", "2"]);
  expect(ids(await search({ q: "warm" }))).toEqual(["1"]);
  expect(ids(await search({ q: "globex oak" }))).toEqual(["3"]);
  expect(ids(await search({ q: "office" })).sort()).toEqual(["1", "2"]);
  expect((await search({ q: "lamp OR title:*" })).total).toBe(0);
  expect((await search({ q: "  " })).total).toBe(documents.length);
});

test("filters", async () => {
  expect(ids(await search({ status: "draft" }))).toEqual(["3"]);
  expect(ids(await search({ category_id: "11", sort: "price" }))).toEqual(["1", "2"]);
  expect((await search({ seller_id: "2" })).total).toBe(26);
  expect(ids(await search({ price_min: "2500", price_max: "4000", sort: "price" }))).toEqual([
    "1",
    "2",
  ]);
  expect((await search({ min_rating: "4.5" })).total).toBe(2);
  expect((await search({ min_rating: "4.6" })).total).toBe(0);
});

test("facets count the filtered results and carry names", async () => {
  const { facets } = await search();
  expect(facets).toEqual({
    statuses: [
      { status: "active", count: 27 },
      { status: "draft", count: 1 },
    ],
    sellers: [
      { id: "2", name: "Globex", count: 26 },
      { id: "1", name: "Acme", count: 2 },
    ],
    categories: [
      { id: "11", name: "Office", count: 2 },
      { id: "10", name: "Lighting", count: 1 },
    ],
  });
  expect((await search({ category_id: "10" })).facets.sellers).toEqual([
    { id: "1", name: "Acme", count: 1 },
  ]);
});

test.each<Record<string, string>>([
  { sort: "relevance" },
  { sort: "relevance", q: "thing" },
  { sort: "price" },
  { sort: "price", order: "desc" },
  { sort: "rating" },
  { sort: "rating", order: "asc" },
])("paging with %j neither repeats nor skips", async (query) => {
  const all = await search({ ...query, size: "100" });
  const seen: string[] = [];
  let cursor: string | null = null;
  do {
    const page = await search({ ...query, size: "5", ...(cursor && { cursor }) });
    expect(page.total).toBe(all.total);
    expect(page.hits.length).toBeGreaterThan(0);
    seen.push(...ids(page));
    cursor = page.next_cursor;
  } while (cursor);
  expect(seen).toEqual(ids(all));
  expect(new Set(seen).size).toBe(all.total);
});

test("sorts by price and rating in both directions", async () => {
  expect(ids(await search({ sort: "price", order: "desc", size: "3" }))).toEqual(["3", "2", "1"]);
  expect(ids(await search({ sort: "price", size: "2" }))).toEqual(["100", "101"]);
  expect(ids(await search({ sort: "rating", size: "2" }))).toEqual(["1", "2"]);
  expect(ids(await search({ sort: "rating", order: "asc", size: "2" }))).toEqual(["100", "101"]);
});
