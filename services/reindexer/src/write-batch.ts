import { setTimeout as sleep } from "node:timers/promises";
import { bulkWrite, SearchUnavailableError, type WriteOutcome } from "@searchsync/search";
import type { VersionedWrite } from "@searchsync/versioning";
import { errorText, type ReindexDeps } from "./deps.ts";
import { clearParked, park, type RejectedWrite } from "./parked.ts";
import type { PressureLimit } from "./pressure.ts";

const RETRY_BASE_MS = 100;
const RETRY_MAX_MS = 5_000;

/**
 * Resolves with the number of products that the index holds afterwards, once every write is
 * written, superseded or parked, however long OpenSearch is down.
 *
 * Repeating a write with the same version is safe: if something newer was written since, it counts
 * as superseded.
 */
export async function writeBatch(
  deps: ReindexDeps,
  index: string,
  writes: readonly VersionedWrite[],
  pressure: PressureLimit,
): Promise<number> {
  const { pool, log, signal } = deps;
  let held = 0;
  let pending = writes;
  for (let attempt = 0; pending.length > 0; attempt += 1) {
    signal.throwIfAborted();
    const outcomes = await send(deps, index, pending, pressure);

    const finished: VersionedWrite[] = [];
    const rejected: RejectedWrite[] = [];
    const again: VersionedWrite[] = [];
    let reason = "";
    pending.forEach((write, position) => {
      const outcome = outcomes[position];
      if (!outcome) throw new Error(`No outcome for product ${write.productId}`);
      if (outcome.kind === "rejected") {
        rejected.push({ write, reason: outcome.reason });
      } else if (outcome.kind === "retry") {
        again.push(write);
        reason = outcome.reason;
      } else {
        finished.push(write);
      }
    });
    await clearParked(pool, index, finished);
    await park(pool, index, rejected);
    if (rejected.length > 0) log("warn", "Parked products", { index, count: rejected.length });
    held += finished.length;
    pending = again;

    if (again.length > 0) {
      // Spread over the whole delay, so batches that failed together do not return together.
      const delayMs = Math.random() * Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** attempt);
      log("warn", "Retrying some products", { index, count: again.length, delayMs, reason });
      await sleep(delayMs, undefined, { signal });
    }
  }
  return held;
}

async function send(
  deps: ReindexDeps,
  index: string,
  writes: readonly VersionedWrite[],
  pressure: PressureLimit,
): Promise<WriteOutcome[]> {
  const startedAt = Date.now();
  const record = (throttled: boolean) =>
    pressure.record({ startedAt, endedAt: Date.now(), throttled });
  try {
    const outcomes = await bulkWrite(deps.search, index, writes);
    record(outcomes.some((outcome) => outcome.kind === "retry" && outcome.throttled));
    return outcomes;
  } catch (error) {
    if (!(error instanceof SearchUnavailableError)) throw error;
    record(true);
    const reason = errorText(error);
    return writes.map(() => ({ kind: "retry", throttled: false, reason }));
  }
}
