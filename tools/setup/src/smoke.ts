import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import { cdcTopic, loadConfig, type TableName, tableNames } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createKafka } from "./topics.ts";
import { reason } from "./wait.ts";

// The M0 exit check: a row change in every domain table must come out of its cdc.* topic.

const TIMEOUT_MS = 30_000;
const cdcTopics = tableNames.map(cdcTopic);
const operations = { c: "insert", u: "update", d: "delete" };

interface Change {
  table: TableName;
  operation: keyof typeof operations;
  /** The 32-bit transaction id, which must come back as source.txId. */
  txId: string;
}

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const kafka = createKafka(config.KAFKA_BROKERS);
const groupId = `smoke-${randomUUID()}`;
const consumer = kafka.consumer({ kafkaJS: { groupId, autoCommit: false } });
const admin = kafka.admin();
/** Every change seen on the topics, as changeKey() writes it. */
const received = new Set<string>();

try {
  await admin.connect();
  await consumer.connect();
  await readFromCurrentEnd();
  const changes = await changeEveryTable();
  const missing = await waitForChanges(changes);
  for (const change of changes) {
    const result = missing.includes(change) ? "MISSING" : "ok";
    console.log(`${result.padEnd(8)}${operations[change.operation]} ${change.table}`);
  }
  if (missing.length > 0) {
    throw new Error(
      `${missing.length} of ${changes.length} changes did not arrive in ${TIMEOUT_MS / 1000} s`,
    );
  }
  console.log(`Smoke test passed: all ${changes.length} changes arrived`);
} catch (error) {
  console.error(`Smoke test failed: ${reason(error)}`);
  process.exitCode = 1;
} finally {
  await consumer.disconnect();
  await admin.deleteGroups([groupId]).catch(() => {}); // An empty group expires by itself.
  await admin.disconnect();
  await pool.end();
}

/**
 * Starts at offsets taken before our first change, so none can be missed. They are committed before
 * the consumer joins its group. Seeking afterwards is not safe: it races with the first fetch, and
 * sometimes skipped our changes.
 */
async function readFromCurrentEnd(): Promise<void> {
  const ends = await Promise.all(
    cdcTopics.map(async (topic) =>
      (await admin.fetchTopicOffsets(topic)).map(({ partition, high }) => ({
        topic,
        partition,
        offset: high,
      })),
    ),
  );
  await consumer.commitOffsets(ends.flat());
  await consumer.subscribe({ topics: cdcTopics });
  await consumer.run({ eachMessage: async (payload) => recordMessage(payload) });
}

function recordMessage({ topic, message }: KafkaJS.EachMessagePayload): void {
  const event = JSON.parse(message.value?.toString() ?? "{}");
  received.add(changeKey(topic, event.op, String(event.source?.txId)));
}

function changeKey(topic: string, operation: string, txId: string): string {
  return `${topic} ${operation} ${txId}`;
}

async function waitForChanges(changes: Change[]): Promise<Change[]> {
  const findMissing = (): Change[] =>
    changes.filter(
      ({ table, operation, txId }) => !received.has(changeKey(cdcTopic(table), operation, txId)),
    );
  const deadline = Date.now() + TIMEOUT_MS;
  while (findMissing().length > 0 && Date.now() < deadline) await sleep(100);
  return findMissing();
}

/** Inserts, updates and deletes one row per table, each in its own transaction. */
async function changeEveryTable(): Promise<Change[]> {
  const changes: Change[] = [];

  /** The SQL must return the id of the row it changed. */
  const change = async (
    operation: Change["operation"],
    table: TableName,
    sql: string,
    values: string[] = [],
  ): Promise<string> => {
    const { rows } = await pool.query<{ id: string; txId: string }>(
      `WITH changed AS (${sql}) SELECT id, pg_current_xact_id()::xid::text AS "txId" FROM changed`,
      values,
    );
    const [row] = rows;
    if (!row) throw new Error(`${operations[operation]} ${table} changed no row`);
    changes.push({ table, operation, txId: row.txId });
    return row.id;
  };

  let seller = "0";
  let category = "0";
  let product = "0";
  try {
    seller = await change(
      "c",
      "seller",
      "INSERT INTO seller (name, rating) VALUES ('smoke test', 4.5) RETURNING id",
    );
    category = await change(
      "c",
      "category",
      "INSERT INTO category (name) VALUES ('smoke test') RETURNING id",
    );
    product = await change(
      "c",
      "product",
      `INSERT INTO product (seller_id, title, description, price_minor, status)
       VALUES ($1, 'smoke test', '', 100, 'draft') RETURNING id`,
      [seller],
    );
    await change(
      "c",
      "product_category",
      `INSERT INTO product_category (product_id, category_id) VALUES ($1, $2)
       RETURNING product_id AS id`,
      [product, category],
    );

    await change("u", "seller", "UPDATE seller SET rating = 3.5 WHERE id = $1 RETURNING id", [
      seller,
    ]);
    await change("u", "category", "UPDATE category SET name = 'smoke' WHERE id = $1 RETURNING id", [
      category,
    ]);
    await change("u", "product", "UPDATE product SET price_minor = 2 WHERE id = $1 RETURNING id", [
      product,
    ]);
    // This table has only its key to update. The trigger still gives the row a new version.
    await change(
      "u",
      "product_category",
      `UPDATE product_category SET category_id = category_id WHERE product_id = $1
       RETURNING product_id AS id`,
      [product],
    );

    await change(
      "d",
      "product_category",
      "DELETE FROM product_category WHERE product_id = $1 RETURNING product_id AS id",
      [product],
    );
    await change("d", "product", "DELETE FROM product WHERE id = $1 RETURNING id", [product]);
    await change("d", "category", "DELETE FROM category WHERE id = $1 RETURNING id", [category]);
    await change("d", "seller", "DELETE FROM seller WHERE id = $1 RETURNING id", [seller]);
    return changes;
  } finally {
    // Finds nothing after a normal run. A product's links are deleted with it.
    await pool.query("DELETE FROM product WHERE id = $1", [product]);
    await pool.query("DELETE FROM category WHERE id = $1", [category]);
    await pool.query("DELETE FROM seller WHERE id = $1", [seller]);
  }
}
