import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import type { Client } from "@opensearch-project/opensearch";
import {
  DIRTY_BULK,
  DIRTY_LIVE,
  type DirtyMessage,
  indexerGroup,
  topics,
} from "@searchsync/contracts";
import { createProductIndex, createSearchClient } from "@searchsync/search";
import { readDocuments } from "@searchsync/versioning";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, afterEach, beforeAll, beforeEach, expect, test, vi } from "vitest";
import { collectLogs, type LogEntry } from "../../../packages/kafka/testing/logs.ts";
import { freePort, useRedpanda } from "../../../packages/kafka/testing/redpanda.ts";
import {
  queryValue,
  repositoryRoot,
  type TestDatabase,
  usePostgres,
} from "../../../tests/support/postgres.ts";
import { type IndexerOptions, runIndexer } from "./index.ts";
import { createParkedStore } from "./parked.ts";

const run = promisify(execFile);
const postgres = usePostgres();
const redpanda = useRedpanda();
const dirtyTopics = [DIRTY_LIVE, DIRTY_BULK];
const waiting = { timeout: 60_000, interval: 100 };

/** Longer than any keyword may be: the seller_name field accepts it, its keyword part does not. */
const TOO_LONG = "x".repeat(33_000);

let container: StartedTestContainer;
let searchUrl: string;
let search: Client;

let db: TestDatabase;
let index: string;
let indexes = 0;
let running: { stop: AbortController; done: Promise<void> }[] = [];

beforeAll(async () => {
  for (const { name, partitions } of topics) {
    if (dirtyTopics.includes(name)) await redpanda.createTopic(name, partitions);
  }
});

beforeAll(async () => {
  // A fixed port, because Docker would choose another one when the container starts again.
  const port = await freePort();
  container = await new GenericContainer("opensearchproject/opensearch:3.10.1")
    .withEnvironment({
      "discovery.type": "single-node",
      DISABLE_SECURITY_PLUGIN: "true",
      DISABLE_INSTALL_DEMO_CONFIG: "true",
      DISABLE_PERFORMANCE_ANALYZER_AGENT_CLI: "true",
      OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
      "action.auto_create_index": "false",
      "cluster.routing.allocation.disk.threshold_enabled": "false",
    })
    .withExposedPorts({ container: 9200, host: port })
    .withWaitStrategy(Wait.forHttp("/_cluster/health?wait_for_status=yellow", 9200))
    .withStartupTimeout(170_000)
    .start();
  searchUrl = `http://127.0.0.1:${port}`;
  search = createSearchClient(searchUrl);
});

afterAll(async () => {
  await search?.close();
  await container?.stop();
});

beforeEach(async () => {
  // A new index has a new consumer group. It also reads the messages of earlier tests, which is
  // harmless: a message only says which product to look at.
  indexes += 1;
  index = `products_t${indexes}`;
  db = await postgres.migratedDatabase();
  await createProductIndex(search, index);
  await db.pool.query(`
    INSERT INTO seller (id, name, rating) VALUES (1, 'Ada', 4), (2, 'Bo', 3.5);
    INSERT INTO category (id, name) VALUES (1, 'Lamps'), (2, 'Tables')`);
});

afterEach(async () => {
  for (const { stop } of running) stop.abort();
  await Promise.allSettled(running.map(({ done }) => done));
  running = [];
});

function startIndexer(options: Partial<IndexerOptions> = {}): {
  done: Promise<void>;
  logs: LogEntry[];
} {
  const { entries, log } = collectLogs();
  const stop = new AbortController();
  const done = runIndexer({
    pool: db.pool,
    search,
    brokers: redpanda.brokers,
    index,
    log,
    signal: stop.signal,
    ...options,
  });
  done.catch(() => {});
  running.push({ stop, done });
  return { done, logs: entries };
}

const addProducts = (from: number, to: number, sellerId = 1) =>
  db.pool.query(
    `INSERT INTO product (id, seller_id, title, description, price_minor, status)
     SELECT n, $3, 'Product ' || n, 'About ' || n, n, 'active' FROM generate_series($1::int, $2::int) AS n`,
    [from, to, sellerId],
  );

const dirtyMessageFor = (id: number) => {
  const message: DirtyMessage = {
    v: 1,
    productId: String(id),
    cause: { kind: "repair", source: "reconciler" },
    emittedAtMs: Date.now(),
  };
  return { key: message.productId, value: JSON.stringify(message) };
};
const markDirty = (ids: number[], topic = DIRTY_LIVE) =>
  redpanda.send(topic, ids.map(dirtyMessageFor));

const range = (from: number, to: number): number[] =>
  Array.from({ length: to - from + 1 }, (_, offset) => from + offset);
const lag = (of = index) => redpanda.lag(indexerGroup(of), dirtyTopics);
const drained = (of = index) => vi.waitFor(async () => expect(await lag(of)).toBe(0), waiting);
const parkedIds = async (): Promise<string[]> => {
  const { rows } = await db.pool.query<{ product_id: string }>(
    "SELECT product_id FROM pipeline.parked_document WHERE index_name = $1 ORDER BY product_id",
    [index],
  );
  return rows.map((row) => row.product_id);
};

/** The documents by product id, with the time of deletion left out. */
async function readIndex(ids: number[], of = index): Promise<Record<string, unknown>> {
  const { body } = await search.mget({ index: of, body: { ids: ids.map(String) } });
  const found: Record<string, unknown> = {};
  for (const doc of body.docs) {
    if (!("_source" in doc) || !doc._source) continue;
    const { deleted_at: _, ...source } = doc._source as Record<string, unknown>;
    found[doc._id] = source;
  }
  return found;
}

/** What Postgres says the index should hold. A product that does not exist is a tombstone. */
async function expected(ids: number[]): Promise<Record<string, unknown>> {
  const documents = await readDocuments(db.pool, ids.map(String));
  return Object.fromEntries(
    ids.map(String).map((id) => [id, documents.get(id) ?? { product_id: id, deleted: true }]),
  );
}

test("indexes a changed product, and turns a deleted one into a tombstone", async () => {
  await addProducts(1, 2);
  await db.pool.query("INSERT INTO product_category (product_id, category_id) VALUES (1, 1)");
  startIndexer();
  await markDirty([1, 2]);
  await drained();
  expect(await readIndex([1, 2])).toEqual(await expected([1, 2]));

  await db.pool.query("UPDATE product SET title = 'Better lamp' WHERE id = 1");
  await db.pool.query("DELETE FROM product WHERE id = 2");
  await markDirty([1], DIRTY_LIVE);
  await markDirty([2], DIRTY_BULK);
  await drained();
  const found = await readIndex([1, 2]);
  expect(found).toEqual(await expected([1, 2]));
  expect(found).toMatchObject({ 1: { title: "Better lamp" }, 2: { deleted: true } });
});

test("parks a document that OpenSearch refuses, and unparks it once it is fixed", async () => {
  await db.pool.query("INSERT INTO seller (id, name, rating) VALUES (3, $1, 1)", [TOO_LONG]);
  await addProducts(10, 14);
  await addProducts(15, 15, 3);
  startIndexer();
  await markDirty(range(10, 15));
  await drained();
  expect(await readIndex(range(10, 14))).toEqual(await expected(range(10, 14)));
  expect(await readIndex([15])).toEqual({});
  expect(await parkedIds()).toEqual(["15"]);
  expect(await queryValue<string>(db.pool, "SELECT reason FROM pipeline.parked_document")).toMatch(
    /seller_name/,
  );

  // Still broken, so it stays parked.
  await unpark("--product=15");
  await drained();
  expect(await parkedIds()).toEqual(["15"]);

  await db.pool.query("UPDATE seller SET name = 'Short' WHERE id = 3");
  await unpark("--all");
  await vi.waitFor(async () => expect(await parkedIds()).toEqual([]), waiting);
  expect(await readIndex([15])).toEqual(await expected([15]));
  await expect(unpark("--product=15")).rejects.toMatchObject({ code: 1 });
  await expect(unpark()).rejects.toMatchObject({ code: 2 });
});

const environment = () => ({
  ...process.env,
  DATABASE_URL: db.url,
  KAFKA_BROKERS: redpanda.brokers,
  OPENSEARCH_URL: searchUrl,
});

const unpark = (...args: string[]) =>
  run("node", ["services/indexer/src/unpark.ts", `--index=${index}`, ...args], {
    cwd: repositoryRoot,
    env: environment(),
  });

test("a parked entry is only replaced or cleared by a newer version", async () => {
  const store = createParkedStore(db.pool, index);
  const write = (version: string) => ({
    productId: "1",
    version,
    document: { product_id: "1", deleted: true as const, deleted_at: new Date().toISOString() },
  });
  const entries = async () => {
    const { rows } = await db.pool.query<{ version: string; reason: string }>(
      "SELECT version, reason FROM pipeline.parked_document",
    );
    return rows.map(({ version, reason }) => `${version} ${reason}`);
  };
  await store.park([{ write: write("5"), reason: "first" }]);
  await store.park([{ write: write("4"), reason: "late" }]);
  expect(await entries()).toEqual(["5 first"]);
  await store.park([{ write: write("6"), reason: "second" }]);
  await store.clear([write("6")]);
  await createParkedStore(db.pool, "another_index").clear([write("9")]);
  expect(await entries()).toEqual(["6 second"]);
  await store.clear([write("7")]);
  expect(await entries()).toEqual([]);
});

test("a duplicated and shuffled stream gives the same result", async () => {
  const ids = range(500, 599);
  await addProducts(500, 599);
  const tuning = { maxMessages: 40 };
  startIndexer({ tuning });
  startIndexer({ tuning });

  let messages: number[] = [];
  for (let round = 0; round < 10; round += 1) {
    const changed = ids.filter(() => Math.random() < 0.3);
    await db.pool.query(
      "UPDATE product SET price_minor = price_minor + 1000, seller_id = 3 - seller_id WHERE id = ANY($1)",
      [changed],
    );
    const removed = ids.filter(() => Math.random() < 0.02);
    await db.pool.query("DELETE FROM product WHERE id = ANY($1)", [removed]);
    messages.push(...changed, ...changed, ...removed, ...removed);
    messages = shuffle(messages);
    // Half now, the other half mixed with later rounds.
    await markDirty(messages.splice(0, messages.length / 2), round % 2 ? DIRTY_LIVE : DIRTY_BULK);
  }
  await markDirty([...messages, ...ids.filter((id) => messages.includes(id))]);
  await markDirty(shuffle(ids));
  await drained();
  expect(await readIndex(ids)).toEqual(await expected(ids));
});

function shuffle(ids: number[]): number[] {
  return ids
    .map((id) => ({ id, order: Math.random() }))
    .sort((a, b) => a.order - b.order)
    .map(({ id }) => id);
}

test("stops with a clear error when its index does not exist", async () => {
  const { done } = startIndexer({ index: "products_missing" });
  await markDirty([1]);
  await expect(done).rejects.toThrow("Index products_missing does not exist");
});

test("the service follows pipeline.index_build and stops cleanly", async () => {
  const second = `${index}_next`;
  await createProductIndex(search, second);
  await addProducts(700, 701);
  await db.pool.query(
    `INSERT INTO pipeline.index_build (index_name, state, start_offsets)
     VALUES ($1, 'live', '{}'), ($2, 'backfilling', '{}')`,
    [index, second],
  );
  const service = spawn("node", ["services/indexer/src/main.ts"], {
    cwd: repositoryRoot,
    env: environment(),
    stdio: ["ignore", "pipe", "inherit"],
  });
  let output = "";
  service.stdout.on("data", (chunk) => {
    output += chunk;
  });
  const exited = once(service, "exit");
  try {
    await markDirty([700, 701]);
    await drained();
    expect(await readIndex([700, 701])).toEqual(await expected([700, 701]));
    expect(await readIndex([700, 701], second)).toEqual({});

    await db.pool.query(
      "UPDATE pipeline.index_build SET state = 'catching_up' WHERE index_name = $1",
      [second],
    );
    await drained(second);
    expect(await readIndex([700, 701], second)).toEqual(await expected([700, 701]));
  } finally {
    service.kill("SIGTERM");
  }
  expect(await exited).toEqual([0, null]);
  const lines = output
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  expect(lines.at(-1)).toMatchObject({ service: "indexer", level: "info", message: "Stopped" });
  expect(lines).toContainEqual(
    expect.objectContaining({
      message: "Indexed a batch",
      index,
      parked: 0,
      ms: expect.any(Number),
    }),
  );
});

test("waits out an OpenSearch outage without parking, then drains", async () => {
  const ids = range(100, 399);
  await addProducts(100, 399);
  const { logs } = startIndexer({
    maxOutageDelayMs: 1_000,
    tuning: {
      pauseAfterMs: 300,
      // The outage below lasts longer than a consumer may go without polling.
      client: { "session.timeout.ms": 6_000, "max.poll.interval.ms": 6_000 },
    },
  });
  await markDirty(ids);
  await drained();
  const membership = () =>
    logs.map(({ message }) => message).filter((message) => message.startsWith("Partitions"));
  const joined = () =>
    membership().filter((message) => message === "Partitions assigned").length -
    membership().filter((message) => message === "Partitions revoked").length;
  // One consumer for each lane.
  await vi.waitFor(() => expect(joined()).toBe(2), { timeout: 30_000 });
  const beforeOutage = membership().length;

  await run("docker", ["stop", container.getId()]);
  const stoppedAt = Date.now();
  await db.pool.query("UPDATE product SET title = 'During the outage' WHERE id < 200");
  await db.pool.query("DELETE FROM product WHERE id >= 390");
  await markDirty(range(100, 199));
  await sleep(5_000);
  // This change comes after the first try of the batch, which must not end up with old data.
  await db.pool.query("UPDATE product SET title = 'Later' WHERE id = 100");
  await markDirty([100, ...range(390, 399)]);
  await sleep(10_000);

  expect(await lag()).toBe(111);
  expect(await parkedIds()).toEqual([]);
  await run("docker", ["start", container.getId()]);
  // OpenSearch can take more than a minute to start on a busy machine.
  await vi.waitFor(async () => expect(await lag()).toBe(0), { timeout: 200_000, interval: 500 });
  expect(Date.now() - stoppedAt).toBeGreaterThan(12_000);

  expect(await readIndex(ids)).toEqual(await expected(ids));
  expect(await parkedIds()).toEqual([]);
  expect(logs.some(({ message }) => message.includes("unavailable"))).toBe(true);
  // Neither lane left the consumer group.
  expect(membership().slice(beforeOutage)).toEqual([]);
}, 300_000);
