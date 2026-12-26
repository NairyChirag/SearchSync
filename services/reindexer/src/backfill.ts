import { setTimeout as sleep } from "node:timers/promises";
import { prepareNextWrites, type VersionedWrite } from "@searchsync/versioning";
import { type IndexBuild, saveCheckpoint } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { PressureLimit } from "./pressure.ts";
import { ContiguousProgress } from "./progress.ts";
import { writeBatch } from "./write-batch.ts";

export interface BackfillOptions {
  batchSize?: number | undefined;
  maxInFlight?: number | undefined;
  /** Products per second. */
  maxRate?: number | undefined;
  /** A read or a bulk request that takes longer than this counts as pressure. */
  slowMs?: number | undefined;
}

const LOG_EVERY_MS = 10_000;

/** Copies every product above the checkpoint of `build`, in id order. */
export async function backfill(
  deps: ReindexDeps,
  build: IndexBuild,
  options: BackfillOptions,
): Promise<void> {
  const { batchSize = 500, maxInFlight = 4, maxRate, slowMs = 2_000 } = options;
  // After a failure, nothing may still be writing when this returns.
  const stop = new AbortController();
  const signal = AbortSignal.any([deps.signal, stop.signal]);
  const { pool, log } = deps;
  const { index } = build;

  const pressure = new PressureLimit(maxInFlight, slowMs);
  const progress = new ContiguousProgress(build);
  const pace = createPace(maxRate);
  const limit = maxRate === undefined ? batchSize : Math.min(batchSize, Math.ceil(maxRate));
  const inFlight = new Set<Promise<void>>();
  let afterId = build.lastProductId;
  let copied = 0;
  let logged = { at: Date.now(), copied: 0 };

  const logProgress = (): void => {
    const now = Date.now();
    if (now - logged.at < LOG_EVERY_MS) return;
    log("info", "Backfilling", {
      index,
      afterId,
      inFlight: inFlight.size,
      productsPerSecond: Math.round(((copied - logged.copied) * 1_000) / (now - logged.at)),
    });
    logged = { at: now, copied };
  };

  const copyBatch = async (
    writes: VersionedWrite[],
    finish: ReturnType<ContiguousProgress["start"]>,
  ): Promise<void> => {
    const checkpoint = finish(await writeBatch({ ...deps, signal }, index, writes, pressure));
    if (checkpoint) {
      const { lastProductId, productsWritten } = checkpoint;
      await saveCheckpoint(pool, index, lastProductId, productsWritten);
    }
    copied += writes.length;
    logProgress();
  };

  try {
    while (true) {
      while (inFlight.size >= pressure.limit) await Promise.race(inFlight);
      await sleep(pace(limit), undefined, { signal });

      const startedAt = Date.now();
      const writes = await prepareNextWrites(pool, afterId, limit);
      pressure.record({ startedAt, endedAt: Date.now(), throttled: false });
      const last = writes.at(-1);
      if (!last) break;
      afterId = last.productId;

      const finish = progress.start(last.productId);
      const work = copyBatch(writes, finish);
      inFlight.add(work);
      // A failed batch stays, so that the loop above sees it.
      work.then(
        () => inFlight.delete(work),
        () => {},
      );
    }
    await Promise.all(inFlight);
  } finally {
    stop.abort();
    await Promise.allSettled(inFlight);
  }
}

/** Returns how long to wait before copying the next `count` products. */
function createPace(maxRate: number | undefined): (count: number) => number {
  let nextAt = 0;
  return (count) => {
    if (maxRate === undefined) return 0;
    const now = Date.now();
    const startAt = Math.max(now, nextAt);
    nextAt = startAt + (count * 1_000) / maxRate;
    return startAt - now;
  };
}
