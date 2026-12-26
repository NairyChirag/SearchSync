import { setTimeout as sleep } from "node:timers/promises";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Client } from "@opensearch-project/opensearch";
import { DIRTY_BULK, DIRTY_LIVE, dirtyMessage, indexerGroup } from "@searchsync/contracts";
import { bulkWrite } from "@searchsync/search";
import { prepareWrites } from "@searchsync/versioning";
import type { Pool } from "pg";

export interface TestIndexer {
  /** Leaves every group. Rejects if a batch could not be written. */
  stop(): Promise<void>;
}

/** A small stand-in for the indexer: consumes for every index that is not backfilling or retired. */
export function startIndexer(pool: Pool, search: Client, kafka: KafkaJS.Kafka): TestIndexer {
  const stopping = new AbortController();
  const consumers = new Map<string, KafkaJS.Consumer>();
  const failures: unknown[] = [];

  const consume = async (index: string): Promise<KafkaJS.Consumer> => {
    const consumer = kafka.consumer({
      kafkaJS: { groupId: indexerGroup(index), autoCommit: false, fromBeginning: true },
    });
    await consumer.connect();
    await consumer.subscribe({ topics: [DIRTY_LIVE, DIRTY_BULK] });
    await consumer.run({
      eachBatch: async ({ batch: { topic, partition, messages } }) => {
        try {
          const ids = messages.map(
            ({ value }) => dirtyMessage.parse(JSON.parse(String(value))).productId,
          );
          const outcomes = await bulkWrite(search, index, await prepareWrites(pool, ids));
          const failed = outcomes.find(({ kind }) => kind === "retry");
          if (failed) throw new Error(`Cannot write: ${JSON.stringify(failed)}`);
          const next = Number(messages.at(-1)?.offset) + 1;
          await consumer.commitOffsets([{ topic, partition, offset: String(next) }]);
        } catch (error) {
          if (!stopping.signal.aborted) failures.push(error);
          throw error;
        }
      },
    });
    return consumer;
  };

  const supervise = async (): Promise<void> => {
    while (!stopping.signal.aborted) {
      const { rows } = await pool.query<{ index_name: string }>(
        `SELECT index_name FROM pipeline.index_build
         WHERE state IN ('catching_up', 'live', 'standby')`,
      );
      const active = new Set(rows.map((row) => row.index_name));
      for (const [index, consumer] of consumers) {
        if (active.has(index)) continue;
        await consumer.disconnect();
        consumers.delete(index);
      }
      for (const index of active) {
        if (!consumers.has(index)) consumers.set(index, await consume(index));
      }
      await sleep(100, undefined, { signal: stopping.signal }).catch(() => {});
    }
  };
  const supervising = supervise().catch((error: unknown) => failures.push(error));

  return {
    async stop() {
      stopping.abort();
      await supervising;
      await Promise.all([...consumers.values()].map((consumer) => consumer.disconnect()));
      if (failures.length > 0) throw new AggregateError(failures, String(failures[0]));
    },
  };
}
