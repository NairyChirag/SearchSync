import type { Message } from "@confluentinc/kafka-javascript";
import {
  cdcTopic,
  DIRTY_LIVE,
  type DirtyMessage,
  ROUTER_GROUP,
  tableNames,
} from "@searchsync/contracts";
import { affectedProducts, createFanoutJob } from "@searchsync/fanout";
import {
  type ConsumerTuning,
  consumeBatches,
  createDirtyPublisher,
  type DirtyPublisher,
  errorText,
  type Log,
  repeatUntilDone,
} from "@searchsync/kafka";
import { HistoryChangedError, waitUntilVisible } from "@searchsync/versioning";
import type { Pool } from "pg";
import { type Change, type ChangeCause, readChange } from "./change.ts";
import { type Plan, planBatch } from "./plan.ts";

export interface RouterOptions {
  pool: Pool;
  brokers: string;
  log: Log;
  signal: AbortSignal;
  /** A seller or category change that affects more products than this becomes a fan-out job. */
  inlineLimit?: number;
  /** After this long the wait is logged and starts again. Nothing is published meanwhile. */
  visibilityTimeoutMs?: number;
  tuning?: ConsumerTuning;
}

/** Turns row changes into dirty messages until the signal aborts. Rejects if it cannot go on. */
export async function runRouter(options: RouterOptions): Promise<void> {
  const { pool, brokers, log, signal, tuning } = options;
  const { inlineLimit = 500, visibilityTimeoutMs = 60_000 } = options;
  const publisher = await createDirtyPublisher(brokers, log);

  const route = async (messages: Message[]): Promise<void> => {
    const startedAt = Date.now();
    const changes = messages.flatMap(readMessage);
    const transactionIds = new Set(changes.map(({ cause }) => cause.txId));
    const plan = planBatch(changes);

    // Publishing twice is harmless, so any failure repeats the whole batch.
    const published = await repeatUntilDone(
      async () => {
        await waitUntilVisible(pool, transactionIds, { timeoutMs: visibilityTimeoutMs, signal });
        return publishPlan(pool, publisher, plan, inlineLimit);
      },
      {
        signal,
        // A RangeError means that an event holds an impossible transaction id.
        isFatal: (error) => error instanceof HistoryChangedError || error instanceof RangeError,
        onFailure: (error, nextTryMs) =>
          log("warn", "Could not route a batch, trying again", {
            error: errorText(error),
            nextTryMs,
          }),
      },
    );
    log("info", "Routed a batch", {
      events: messages.length,
      transactions: transactionIds.size,
      expansions: plan.expansions.length,
      published,
      ms: Date.now() - startedAt,
    });
  };

  try {
    await consumeBatches(
      { brokers, groupId: ROUTER_GROUP, topics: tableNames.map(cdcTopic), log, signal, tuning },
      route,
    );
  } finally {
    await publisher.close();
  }
}

function readMessage({ value, topic, partition, offset }: Message): Change[] {
  if (value === null) return [];
  try {
    return [readChange(value.toString())];
  } catch (error) {
    // Skipping it would lose a change, so the router stops here until someone has looked.
    throw new Error(`Cannot read the event at ${topic}/${partition}/${offset}: ${error}`, {
      cause: error,
    });
  }
}

async function publishPlan(
  pool: Pool,
  publisher: DirtyPublisher,
  { products, expansions }: Plan,
  inlineLimit: number,
): Promise<number> {
  const publish = async (messages: DirtyMessage[]): Promise<number> => {
    await publisher.publish(DIRTY_LIVE, messages);
    return messages.length;
  };

  let published = await publish([...products].map(([id, cause]) => dirty(id, cause)));
  for (const { sharedRow, cause } of expansions) {
    const { table: scope, id: scopeId } = sharedRow;
    const ids = await affectedProducts(pool, scope, scopeId, "0", inlineLimit + 1);
    if (ids.length > inlineLimit) {
      // The live lane stays free for small changes (spec 6.5).
      await createFanoutJob(pool, { scope, scopeId, cause });
    } else {
      const others = ids.filter((id) => !products.has(id));
      published += await publish(others.map((id) => dirty(id, cause)));
    }
  }
  return published;
}

const dirty = (productId: string, cause: ChangeCause): DirtyMessage => ({
  v: 1,
  productId,
  cause,
  emittedAtMs: Date.now(),
});
