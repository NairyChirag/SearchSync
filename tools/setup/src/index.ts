import { type Config, topics } from "@searchsync/contracts";
import { Client } from "pg";
import { readStoredLsn, registerConnector, waitForConnect } from "./connector.ts";
import { fetchRetentionMs } from "./describe-configs.ts";
import {
  checkPosition,
  ensureSlot,
  isSlotRecorded,
  markDelivering,
  type SlotAction,
} from "./slot.ts";
import { ensureTopics, missingTopics } from "./topics.ts";
import { waitFor } from "./wait.ts";

export interface SetupResult {
  createdTopics: string[];
  slot: SlotAction;
}

/** Topics, replication slot and connector, in that order. Safe to run again at any time. */
export async function setupPipeline(config: Config): Promise<SetupResult> {
  await Promise.all([waitForPostgres(config.DATABASE_URL), waitForKafka(config.KAFKA_BROKERS)]);
  const missing = await missingTopics(config.KAFKA_BROKERS, topics);
  // Checked before creating them, or a second run would find nothing wrong.
  if (missing.length > 0 && (await isSlotRecorded(config.DATABASE_URL))) {
    throw new Error(
      `Kafka lost its data: ${missing.join(", ")} no longer exist. Changes that were only there ` +
        "are gone. Run `npm run recover`, then a full reindex.",
    );
  }
  const createdTopics = await ensureTopics(config.KAFKA_BROKERS, topics);
  const slot = await ensureSlot(config.DATABASE_URL);
  // Only now, so that a lost slot is reported even while Connect is down.
  await waitForConnect(config.CONNECT_URL);
  await checkPosition(config.DATABASE_URL, await readStoredLsn(config.CONNECT_URL), slot);
  await registerConnector(config.CONNECT_URL);
  // Again, because an old position only shows up now if the connector had been deleted.
  await checkPosition(config.DATABASE_URL, await readStoredLsn(config.CONNECT_URL), "none");
  await markDelivering(config.DATABASE_URL);
  return { createdTopics, slot };
}

const waitForPostgres = (connectionString: string): Promise<void> =>
  waitFor("Postgres", async () => {
    const client = new Client({ connectionString, connectionTimeoutMillis: 5_000 });
    client.on("error", () => {});
    try {
      await client.connect();
    } finally {
      await client.end();
    }
  });

/** Asks about no topics at all: the client library would log every failed attempt. */
const waitForKafka = (brokers: string): Promise<unknown> =>
  waitFor(`Kafka at ${brokers}`, () => fetchRetentionMs(brokers, []));
