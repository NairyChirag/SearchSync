import type { Message } from "@confluentinc/kafka-javascript";
import type { Client } from "@opensearch-project/opensearch";
import { DIRTY_BULK, DIRTY_LIVE, dirtyMessage, indexerGroup } from "@searchsync/contracts";
import { type ConsumerTuning, consumeBatches, type Log } from "@searchsync/kafka";
import { bulkWrite } from "@searchsync/search";
import { prepareWrites } from "@searchsync/versioning";
import type { Pool } from "pg";
import { type BatchDeps, indexProducts } from "./batch.ts";
import { createParkedStore } from "./parked.ts";

export interface IndexerOptions {
  pool: Pool;
  search: Client;
  brokers: string;
  index: string;
  log: Log;
  signal: AbortSignal;
  maxOutageDelayMs?: number;
  tuning?: ConsumerTuning;
}

/** Keeps one index up to date until the signal aborts. Rejects if it cannot go on. */
export async function runIndexer(options: IndexerOptions): Promise<void> {
  const { pool, search, brokers, index, log, signal, maxOutageDelayMs, tuning } = options;
  const deps: BatchDeps = {
    prepareWrites: (productIds) => prepareWrites(pool, productIds),
    bulkWrite: (writes) => bulkWrite(search, index, writes),
    parked: createParkedStore(pool, index),
    log,
    signal,
    maxOutageDelayMs,
  };

  await consumeBatches(
    {
      brokers,
      groupId: indexerGroup(index),
      topics: [DIRTY_LIVE, DIRTY_BULK],
      log,
      signal,
      tuning,
    },
    async (messages) => {
      const startedAt = Date.now();
      const productIds = new Set(messages.flatMap(readProductId));
      const counts = await indexProducts(productIds, deps);
      log("info", "Indexed a batch", {
        index,
        messages: messages.length,
        products: productIds.size,
        ...counts,
        ms: Date.now() - startedAt,
      });
    },
  );
}

function readProductId({ value, topic, partition, offset }: Message): string[] {
  if (value === null) return [];
  try {
    return [dirtyMessage.parse(JSON.parse(value.toString())).productId];
  } catch (error) {
    // Skipping it could lose an update.
    throw new Error(`Cannot read the message at ${topic}/${partition}/${offset}: ${error}`, {
      cause: error,
    });
  }
}
