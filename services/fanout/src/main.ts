import kafkaClient from "@confluentinc/kafka-javascript";
import { DIRTY_BULK, dirtyMessageKey, loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { type Log, runFanout } from "./index.ts";

const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
const log: Log = (level, message, fields = {}) =>
  console.log(
    JSON.stringify({
      time: new Date().toISOString(),
      level,
      service: "fanout",
      message,
      ...fields,
    }),
  );

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const producer = new kafkaClient.KafkaJS.Kafka({}).producer({
  "bootstrap.servers": config.KAFKA_BROKERS,
  acks: -1,
});
await producer.connect();
try {
  await runFanout({
    pool,
    log,
    signal: stop.signal,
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
} finally {
  await producer.disconnect();
  await pool.end();
}
