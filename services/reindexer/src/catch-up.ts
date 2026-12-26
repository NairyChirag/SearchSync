import { setTimeout as sleep } from "node:timers/promises";
import { indexerGroup } from "@searchsync/contracts";
import type { PartitionProgress } from "@searchsync/kafka";
import type { IndexBuild } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { checkNothingMissed } from "./preflight.ts";
import { lagOf } from "./topics.ts";

export interface CatchUpOptions {
  catchUpTimeoutMs?: number | undefined;
  /** How far behind the indexer may be. */
  maxDelayMs?: number | undefined;
  pollMs?: number | undefined;
}

/**
 * Waits until the indexer consumes for this index and keeps up with both dirty topics.
 *
 * Under constant writes the lag is never exactly zero. So this notes where the topics end, and
 * measures how long the group takes to get there.
 */
export async function waitUntilCaughtUp(
  deps: ReindexDeps,
  build: IndexBuild,
  options: CatchUpOptions,
): Promise<void> {
  const { topics, signal, log } = deps;
  const { catchUpTimeoutMs = 600_000, maxDelayMs = 5_000, pollMs = 500 } = options;
  const { index } = build;
  const group = indexerGroup(index);
  const deadline = Date.now() + catchUpTimeoutMs;

  while (true) {
    await checkNothingMissed(deps, build);
    const markedAt = Date.now();
    let progress = await topics.progress(group);
    const ends = progress.map(({ high }) => high);
    while (!hasReached(progress, ends)) {
      if (Date.now() >= deadline) {
        throw new Error(
          `${index} is not caught up: ${lagOf(progress)} messages left and ` +
            `${await topics.memberCount(group)} consumers after ${catchUpTimeoutMs} ms`,
        );
      }
      await sleep(pollMs, undefined, { signal });
      progress = await topics.progress(group);
    }

    const delayMs = Date.now() - markedAt;
    const consumers = await topics.memberCount(group);
    if (consumers > 0 && delayMs <= maxDelayMs) {
      log("info", "Caught up", { index, delayMs, lag: lagOf(progress) });
      return;
    }
    if (Date.now() >= deadline) {
      throw new Error(
        consumers === 0
          ? `Nothing consumes for ${index}. Is the indexer running?`
          : `${index} stays ${delayMs} ms behind, more than the allowed ${maxDelayMs} ms`,
      );
    }
    await sleep(pollMs, undefined, { signal });
  }
}

const hasReached = (progress: readonly PartitionProgress[], ends: readonly bigint[]): boolean =>
  progress.every(({ committed, low }, position) => (committed ?? low) >= (ends[position] ?? 0n));
