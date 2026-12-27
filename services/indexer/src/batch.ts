import { setTimeout as sleep } from "node:timers/promises";
import { errorText, fullJitter, growingDelay, type Log, repeatUntilDone } from "@searchsync/kafka";
import { SearchUnavailableError, type WriteOutcome } from "@searchsync/search";
import type { VersionedWrite } from "@searchsync/versioning";
import type { ParkedStore, RejectedWrite } from "./parked.ts";

const RETRY_BASE_MS = 100;
// Short, because the next batch of the lane waits for this one. What protects an overloaded
// OpenSearch is the limit on requests at once, not this wait.
const RETRY_MAX_MS = 1_000;

export interface BatchDeps {
  prepareWrites(productIds: Iterable<string>): Promise<VersionedWrite[]>;
  bulkWrite(writes: readonly VersionedWrite[]): Promise<WriteOutcome[]>;
  parked: ParkedStore;
  log: Log;
  signal: AbortSignal;
  /** The wait before retrying single items. */
  retryDelayMs?: (attempt: number) => number;
  /** The longest wait between attempts while OpenSearch or Postgres is down. */
  maxOutageDelayMs?: number | undefined;
}

export interface BatchCounts {
  written: number;
  superseded: number;
  parked: number;
  /** How many times an item had to be sent again. */
  retried: number;
}

/**
 * Brings the given products up to date in the index. Resolves once each one is written,
 * superseded or parked, however long OpenSearch or Postgres is down in the meantime.
 */
export async function indexProducts(
  productIds: Iterable<string>,
  deps: BatchDeps,
): Promise<BatchCounts> {
  const { log, signal, maxOutageDelayMs } = deps;
  const pending = new Set(productIds);
  const counts: BatchCounts = { written: 0, superseded: 0, parked: 0, retried: 0 };
  let fatal: unknown;

  const bulkWrite = async (writes: readonly VersionedWrite[]): Promise<WriteOutcome[]> => {
    try {
      return await deps.bulkWrite(writes);
    } catch (error) {
      // A missing index or a refused request. Waiting would only hide it.
      if (!(error instanceof SearchUnavailableError)) fatal = error;
      throw error;
    }
  };

  // Every attempt starts with fresh reads, so what is written after an outage is not old data.
  await repeatUntilDone(() => writePending(pending, counts, { ...deps, bulkWrite }), {
    signal,
    isFatal: (error) => error === fatal,
    onFailure: (error, nextTryMs) =>
      log("warn", "OpenSearch or Postgres is unavailable, waiting", {
        error: errorText(error),
        pending: pending.size,
        nextTryMs,
      }),
    ...(maxOutageDelayMs === undefined ? {} : { maxMs: maxOutageDelayMs }),
  });
  return counts;
}

/** Removes products from `pending` as they are finished. */
async function writePending(
  pending: Set<string>,
  counts: BatchCounts,
  deps: BatchDeps,
): Promise<void> {
  const { parked, log, signal, retryDelayMs = defaultRetryDelayMs } = deps;
  let writes = await deps.prepareWrites(pending);

  for (let attempt = 0; writes.length > 0; attempt += 1) {
    const outcomes = await deps.bulkWrite(writes);
    const finished: VersionedWrite[] = [];
    const rejected: RejectedWrite[] = [];
    const again: VersionedWrite[] = [];
    let retryReason = "";
    writes.forEach((write, position) => {
      const outcome = outcomes[position];
      if (!outcome) throw new Error(`No outcome for product ${write.productId}`);
      switch (outcome.kind) {
        case "written":
        case "superseded":
          finished.push(write);
          break;
        case "rejected":
          rejected.push({ write, reason: outcome.reason });
          break;
        case "retry":
          again.push(write);
          retryReason = outcome.reason;
          break;
      }
    });

    await parked.clear(finished);
    await parked.park(rejected);
    // Counted only now: if saving failed, these products would be sent and counted again.
    counts.written += outcomes.filter(({ kind }) => kind === "written").length;
    counts.superseded += outcomes.filter(({ kind }) => kind === "superseded").length;
    counts.parked += rejected.length;
    for (const { productId } of finished) pending.delete(productId);
    for (const { write } of rejected) pending.delete(write.productId);

    if (again.length > 0) {
      const delayMs = retryDelayMs(attempt);
      log("warn", "Retrying some products", {
        attempt: attempt + 1,
        products: again.length,
        delayMs,
        reason: retryReason,
      });
      counts.retried += again.length;
      await sleep(delayMs, undefined, { signal });
    }
    // Safe with the same version and document: if the first try did arrive, or something newer
    // was written since, OpenSearch answers with a version conflict, which counts as done.
    writes = again;
  }
}

const defaultRetryDelayMs = (attempt: number): number =>
  fullJitter(growingDelay(attempt, RETRY_BASE_MS, RETRY_MAX_MS));
