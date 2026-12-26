import { setTimeout as sleep } from "node:timers/promises";
import {
  cdcTopic,
  DIRTY_LIVE,
  type DirtyMessage,
  dirtyMessage,
  ROUTER_GROUP,
  type TableName,
  tableNames,
  topics,
} from "@searchsync/contracts";
import { consumeBatches } from "@searchsync/kafka";
import type { Pool } from "pg";
import { afterEach, beforeAll, beforeEach, expect, test, vi } from "vitest";
import { collectLogs } from "../../../packages/kafka/testing/logs.ts";
import { useRedpanda } from "../../../packages/kafka/testing/redpanda.ts";
import { queryValue, usePostgres } from "../../../tests/support/postgres.ts";
import { changeEvent, type EventParts } from "../testing/events.ts";
import { type RouterOptions, runRouter } from "./index.ts";

const postgres = usePostgres();
const redpanda = useRedpanda();
const cdcTopics = tableNames.map(cdcTopic);
const waiting = { timeout: 20_000, interval: 50 };

let pool: Pool;
/** What was published since the test started: product ids and whole messages. */
let dirty: DirtyMessage[];
let running: { stop: AbortController; done: Promise<void> }[];

beforeAll(async () => {
  for (const { name, partitions } of topics) {
    if (name === DIRTY_LIVE || cdcTopics.includes(name)) {
      await redpanda.createTopic(name, partitions);
    }
  }
});

beforeEach(async (context) => {
  pool = (await postgres.migratedDatabase()).pool;
  await pool.query(`
    INSERT INTO seller (id, name, rating) VALUES (1, 'Ada', 4), (2, 'Bo', 3);
    INSERT INTO category (id, name) VALUES (1, 'Lamps');
    INSERT INTO product (id, seller_id, title, description, price_minor, status)
      SELECT n, 1, 'Product ' || n, '', 100, 'active' FROM generate_series(1, 5) AS n;
    INSERT INTO product_category (product_id, category_id) VALUES (2, 1), (4, 1), (5, 1)`);
  running = [];
  dirty = [];
  const startedAt = Date.now();
  consume(`collector-${context.task.id}`, [DIRTY_LIVE], (value) => {
    const message = dirtyMessage.parse(JSON.parse(value));
    if (message.emittedAtMs >= startedAt) dirty.push(message);
  });
});

afterEach(async () => {
  await stopAll();
  // Some tests leave an event that stops the router. The next test must not see it.
  if ((await redpanda.lag(ROUTER_GROUP, cdcTopics)) > 0) {
    consume(ROUTER_GROUP, cdcTopics, () => {});
    await routed();
    await stopAll();
  }
});

async function stopAll(): Promise<void> {
  for (const { stop } of running) stop.abort();
  await Promise.allSettled(running.map(({ done }) => done));
  running = [];
}

function track(start: (signal: AbortSignal) => Promise<void>): Promise<void> {
  const stop = new AbortController();
  const done = start(stop.signal);
  done.catch(() => {});
  running.push({ stop, done });
  return done;
}

function consume(groupId: string, from: string[], onValue: (value: string) => void): void {
  const { log } = collectLogs();
  track((signal) =>
    consumeBatches(
      { brokers: redpanda.brokers, groupId, topics: from, log, signal },
      async (messages) => {
        for (const message of messages) onValue(String(message.value));
      },
    ),
  );
}

function startRouter(options: Partial<RouterOptions> = {}) {
  const { entries, log } = collectLogs();
  const done = track((signal) =>
    runRouter({ pool, brokers: redpanda.brokers, log, signal, ...options }),
  );
  return { done, logs: entries };
}

const send = (parts: EventParts & { table: TableName }): Promise<void> =>
  redpanda.send(cdcTopic(parts.table), [{ key: "{}", value: changeEvent(parts) }]);

const routed = () =>
  vi.waitFor(async () => expect(await redpanda.lag(ROUTER_GROUP, cdcTopics)).toBe(0), waiting);

const dirtyIds = (): string[] => dirty.map(({ productId }) => productId).sort();
const expectDirty = (ids: string[]) => vi.waitFor(() => expect(dirtyIds()).toEqual(ids), waiting);

/** The transaction id as Debezium reports it. */
const currentXid = (db: Pick<Pool, "query">): Promise<number> =>
  queryValue<string>(db as Pool, "SELECT pg_current_xact_id()::xid::text").then(Number);

const seller = { id: 1, name: "Ada", rating: "4.0", row_version: 1 };
const category = { id: 1, name: "Lamps", parent_id: null, row_version: 1 };

test("publishes one message for each affected product", async () => {
  const txId = await currentXid(pool);
  startRouter();
  await send({ table: "product", op: "u", after: { id: 3, row_version: 9 }, txId });
  await expectDirty(["3"]);
  expect(dirty[0]).toMatchObject({
    v: 1,
    productId: "3",
    cause: { table: "product", key: { id: "3" }, op: "update", rowVersion: "9", txId: `${txId}` },
  });

  await send({
    table: "product_category",
    op: "d",
    before: { product_id: 1, category_id: 1 },
    txId,
  });
  await expectDirty(["1", "3"]);
  await routed();
});

test("expands a small change itself and hands a large one to the fan-out worker", async () => {
  const txId = await currentXid(pool);
  startRouter({ inlineLimit: 3 });
  const after = { ...category, name: "Lights" };
  await send({ table: "category", op: "u", before: category, after, txId });
  await expectDirty(["2", "4", "5"]);

  dirty = [];
  const renamed = { ...seller, name: "Eve" };
  await send({ table: "seller", op: "u", before: seller, after: renamed, txId });
  await routed();
  expect(dirty).toEqual([]);
  const { rows } = await pool.query("SELECT scope, scope_id, cause FROM pipeline.fanout_job");
  expect(rows).toMatchObject([{ scope: "seller", scope_id: "1", cause: { txId: `${txId}` } }]);
});

test("publishes nothing for changes that no document shows, but gets past them", async () => {
  const txId = await currentXid(pool);
  startRouter();
  const moved = { ...category, parent_id: 2 };
  await send({ table: "category", op: "u", before: category, after: moved, txId });
  await send({ table: "seller", op: "c", after: seller, txId });
  await routed();
  await send({ table: "product", op: "c", after: { id: 1, row_version: 9 }, txId });
  await expectDirty(["1"]);
});

test("publishes nothing until the causing transaction is visible", async () => {
  const writer = await pool.connect();
  try {
    await writer.query("BEGIN");
    await writer.query("UPDATE seller SET name = 'Eve' WHERE id = 1");
    await writer.query(`INSERT INTO product (id, seller_id, title, description, price_minor, status)
      VALUES (6, 1, 'New', '', 1, 'draft')`);
    const txId = await currentXid(writer);
    const { logs } = startRouter({ visibilityTimeoutMs: 300 });
    await send({
      table: "seller",
      op: "u",
      before: seller,
      after: { ...seller, name: "Eve" },
      txId,
    });

    // It has read the event, and has given up waiting and started again at least twice.
    await vi.waitFor(() => {
      const waits = logs.filter(({ message }) => message.startsWith("Could not route"));
      expect(waits.length).toBeGreaterThanOrEqual(2);
      expect(waits[0]?.fields.error).toContain("not visible");
    }, waiting);
    await sleep(500);
    expect(dirty).toEqual([]);
    expect(await redpanda.lag(ROUTER_GROUP, cdcTopics)).toBe(1);

    await writer.query("COMMIT");
    // Product 6 shows that the affected products were read only after the commit.
    await expectDirty(["1", "2", "3", "4", "5", "6"]);
    await routed();
  } finally {
    writer.release(true);
  }
});

test("stops, publishing nothing, when a transaction was rolled back", async () => {
  const writer = await pool.connect();
  await writer.query("BEGIN");
  const txId = await currentXid(writer);
  await writer.query("ROLLBACK");
  writer.release();

  const { done } = startRouter();
  await send({ table: "product", op: "c", after: { id: 1, row_version: 9 }, txId });
  await expect(done).rejects.toMatchObject({ name: "HistoryChangedError" });
  expect(await redpanda.lag(ROUTER_GROUP, cdcTopics)).toBe(1);
  expect(dirty).toEqual([]);
});

test("stops at an event it cannot read, and says where it is", async () => {
  const { done } = startRouter();
  await send({ table: "product", op: "t" });
  await expect(done).rejects.toThrow(/cdc\.public\.product\/\d+\/\d+.*truncated/);
  expect(await redpanda.lag(ROUTER_GROUP, cdcTopics)).toBe(1);
});
