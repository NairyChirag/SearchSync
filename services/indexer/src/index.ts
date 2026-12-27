import type { Message } from "@confluentinc/kafka-javascript";
import type { Client } from "@opensearch-project/opensearch";
import { DIRTY_BULK, DIRTY_LIVE, dirtyMessage, indexerGroup } from "@searchsync/contracts";
import { type ConsumerTuning, consumeBatches, type Log } from "@searchsync/kafka";
import { bulkWrite } from "@searchsync/search";
import { prepareWrites } from "@searchsync/versioning";
import type { Pool } from "pg";
import { type BatchCounts, type BatchDeps, indexProducts } from "./batch.ts";
import { type Lane, LaneLimiter, type LimiterOptions } from "./lanes.ts";
import {
  bulkDocuments,
  bulkSeconds,
  concurrencyLimit,
  countOutcomes,
  failedTotal,
  throttledTotal,
} from "./metrics.ts";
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
  concurrency?: LimiterOptions;
}

/**
 * Documents per request, about half a MB. An overloaded OpenSearch refuses requests, so the more each
 * one carries, the more still gets through.
 */
const CHUNK_SIZE = 500;

// The live lane reads far ahead. Under overload most of its requests are waiting for their next
// try, and there must be others to send meanwhile, or changes arrive faster than they leave.
const lanes: Record<Lane, { topic: string; maxMessages: number }> = {
  live: { topic: DIRTY_LIVE, maxMessages: 4_000 },
  bulk: { topic: DIRTY_BULK, maxMessages: 2_000 },
};

/**
 * Keeps one index up to date until the signal aborts. Rejects if it cannot go on.
 *
 * Each lane has its own consumer in the same group, so a long bulk batch never makes a live
 * message wait. They share one limit on requests to OpenSearch.
 */
export async function runIndexer(options: IndexerOptions): Promise<void> {
  const { pool, search, brokers, index, log, signal, maxOutageDelayMs, tuning } = options;
  const limiter = new LaneLimiter(options.concurrency);
  const stop = new AbortController();
  const either = AbortSignal.any([signal, stop.signal]);
  concurrencyLimit.set({ index }, limiter.limit);
  // A place is taken for each request, not for a whole batch: a batch that waits before trying
  // again must not keep the others from working.
  const depsFor = (lane: Lane): BatchDeps => ({
    prepareWrites: (productIds) => limiter.run(lane, () => prepareWrites(pool, productIds)),
    bulkWrite: async (writes) => {
      const labels = { index, lane };
      const outcomes = await limiter.run(lane, () => {
        bulkDocuments.observe(labels, writes.length);
        const finished = bulkSeconds.startTimer(labels);
        return bulkWrite(search, index, writes)
          .catch((error) => {
            failedTotal.inc(labels);
            throw error;
          })
          .finally(finished);
      });
      countOutcomes(labels, outcomes);
      if (outcomes.some((outcome) => outcome.kind === "retry" && outcome.throttled)) {
        throttledTotal.inc(labels);
        limiter.throttled();
        log("warn", "OpenSearch is overloaded, slowing down", { index, limit: limiter.limit });
      } else limiter.succeeded();
      concurrencyLimit.set({ index }, limiter.limit);
      return outcomes;
    },
    parked: createParkedStore(pool, index),
    log,
    signal: either,
    maxOutageDelayMs,
  });

  const runLane = async (lane: Lane): Promise<void> => {
    const { topic, maxMessages } = lanes[lane];
    const deps = depsFor(lane);
    await consumeBatches(
      {
        brokers,
        groupId: indexerGroup(index),
        topics: [topic],
        log,
        signal: either,
        tuning: { maxMessages, ...tuning },
      },
      async (messages) => {
        const startedAt = Date.now();
        const productIds = [...new Set(messages.flatMap(readProductId))];
        const chunks = await Promise.allSettled(
          split(productIds, CHUNK_SIZE).map((ids) => indexProducts(ids, deps)),
        );
        const counts: BatchCounts = { written: 0, superseded: 0, parked: 0, retried: 0 };
        for (const chunk of chunks) {
          if (chunk.status === "rejected") throw chunk.reason;
          for (const key of Object.keys(counts) as (keyof BatchCounts)[]) {
            counts[key] += chunk.value[key];
          }
        }
        log("info", "Indexed a batch", {
          index,
          lane,
          messages: messages.length,
          products: productIds.length,
          ...counts,
          limit: limiter.limit,
          ms: Date.now() - startedAt,
        });
      },
    );
  };

  // If one lane cannot go on, the other stops as well, and the first failure is reported.
  let failure: { error: unknown } | undefined;
  await Promise.all(
    (Object.keys(lanes) as Lane[]).map((lane) =>
      runLane(lane).catch((error: unknown) => {
        failure ??= { error };
        stop.abort();
      }),
    ),
  );
  if (failure) throw failure.error;
}

const split = <T>(items: readonly T[], size: number): T[][] =>
  Array.from({ length: Math.ceil(items.length / size) }, (_, i) =>
    items.slice(i * size, (i + 1) * size),
  );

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
