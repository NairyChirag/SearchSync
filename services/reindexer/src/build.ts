import { indexerGroup, SEARCH_ALIAS } from "@searchsync/contracts";
import { type BackfillOptions, backfill } from "./backfill.ts";
import { findBuild, type IndexBuild, insertBuild, startCatchingUp } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { withLock } from "./lock.ts";
import { checkNothingMissed, type PreflightOptions, preflight } from "./preflight.ts";
import { finishInterruptedSwitch } from "./switch.ts";
import {
  checkDefinition,
  createTargetIndex,
  type IndexDefinition,
  removeUnrecorded,
  restoreLiveSettings,
  waitForGreen,
} from "./target.ts";

export interface BuildOptions extends BackfillOptions, PreflightOptions {
  index: string;
  /** The products_v1 definition if left out. Only used when the index is created. */
  definition?: IndexDefinition | undefined;
  greenTimeoutMs?: number | undefined;
}

/**
 * Fills a new index and hands it to the indexer, which then catches up. Every step can be
 * repeated, so running it again after a crash continues where it stopped.
 */
export const build = (deps: ReindexDeps, options: BuildOptions): Promise<void> =>
  withLock(deps, (locked) => runBuild(locked, options));

/** The caller must hold the lock. */
export async function runBuild(deps: ReindexDeps, options: BuildOptions): Promise<void> {
  const { pool, search, topics, log } = deps;
  const { index, definition, greenTimeoutMs = 600_000 } = options;
  if (!/^[a-z][a-z0-9_]*$/.test(index) || index === SEARCH_ALIAS) {
    throw new Error(`Not a usable index name: ${index}`);
  }
  await finishInterruptedSwitch(deps);

  const existing = await findBuild(pool, index);
  if (existing?.state === "retired") {
    throw new Error(`${index} was retired. Use a new name, so that nothing old can reach it`);
  }
  if (existing && existing.state !== "backfilling") {
    log("info", "Already built", { index, state: existing.state });
    return;
  }
  if (existing) {
    log("info", "Resuming the backfill", { index, afterId: existing.lastProductId });
    if (definition) log("warn", "The index keeps the mapping that it was created with", { index });
  }
  const current = existing ?? (await startBuild(deps, options));

  // Before the first product is read, and again on every resume, in case it was interrupted here.
  // Nothing consumes for this index yet, so this never undoes progress.
  await topics.commit(indexerGroup(index), current.startOffsets);
  await checkNothingMissed(deps, current);

  await backfill(deps, current, options);

  await restoreLiveSettings(search, index);
  await waitForGreen(deps, index, greenTimeoutMs);
  await checkNothingMissed(deps, current);
  await startCatchingUp(pool, index);
  log("info", "Backfill finished, the indexer takes over", { index });
}

/**
 * The row is written last. Without it, no product has been read, so an interrupted start leaves
 * at most an empty index behind, and the next run starts over with later offsets.
 */
async function startBuild(deps: ReindexDeps, options: BuildOptions): Promise<IndexBuild> {
  const { pool, search, topics, log } = deps;
  const { index, definition } = options;
  if (definition) checkDefinition(definition);
  await preflight(deps, options);
  await removeUnrecorded(deps, index);
  await createTargetIndex(search, index, definition);
  await insertBuild(pool, index, await topics.endOffsets());
  log("info", "Created the index and saved the offsets", { index });

  const build = await findBuild(pool, index);
  if (!build) throw new Error(`The build of ${index} was not recorded`);
  return build;
}
