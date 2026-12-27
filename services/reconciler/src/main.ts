import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import kafkaClient from "@confluentinc/kafka-javascript";
import { DIRTY_BULK, dirtyMessageKey, loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { connectTopics, errorText, type Log } from "@searchsync/reindexer";
import { createSearchClient } from "@searchsync/search";
import { changesDelivered } from "./delivered.ts";
import { reconcile } from "./index.ts";

const { values } = parseArgs({
  options: { once: { type: "boolean" }, "interval-minutes": { type: "string", default: "60" } },
});
const intervalMs = Number(values["interval-minutes"]) * 60_000;
if (!(intervalMs > 0)) throw new Error("--interval-minutes must be a positive number");

const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
const { signal } = stop;
const log: Log = (level, message, fields = {}) =>
  console.log(
    JSON.stringify({
      time: new Date().toISOString(),
      level,
      service: "reconciler",
      message,
      ...fields,
    }),
  );

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const search = createSearchClient(config.OPENSEARCH_URL);
const producer = new kafkaClient.KafkaJS.Kafka({}).producer({
  "bootstrap.servers": config.KAFKA_BROKERS,
  acks: -1,
});
const topics = await connectTopics(config.KAFKA_BROKERS, log);
await producer.connect();

try {
  while (!signal.aborted) {
    let waitMs = intervalMs;
    try {
      await reconcile({
        pool,
        search,
        topics,
        log,
        signal,
        changesDelivered: () => changesDelivered(pool, { signal }),
        publish: async (messages) => {
          await producer.send({
            topic: DIRTY_BULK,
            messages: messages.map((message) => ({
              key: dirtyMessageKey(message),
              value: JSON.stringify(message),
            })),
          });
        },
      });
    } catch (error) {
      if (signal.aborted) break;
      // Usually an outage somewhere. The next pass checks everything again.
      // For example because the index was replaced in the middle of the pass.
      waitMs = Math.min(intervalMs, 60_000);
      log("error", "Could not finish this pass", { error: errorText(error) });
      if (values.once) process.exitCode = 1;
    }
    if (values.once) break;
    await sleep(waitMs, undefined, { signal }).catch(() => {});
  }
} finally {
  await producer.disconnect();
  await topics.close();
  await Promise.all([pool.end(), search.close()]);
}
