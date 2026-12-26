import { pointAliasAt } from "@searchsync/search";
import { findBuild, type IndexBuild, readBuilds, recordSwitch } from "./builds.ts";
import { type CatchUpOptions, waitUntilCaughtUp } from "./catch-up.ts";
import type { ReindexDeps } from "./deps.ts";
import { withLock } from "./lock.ts";
import { aliasTargets, indexExists, waitForGreen } from "./target.ts";
import { type VerifyOptions, verify } from "./verify.ts";

export interface SwitchOptions extends CatchUpOptions, VerifyOptions {
  greenTimeoutMs?: number | undefined;
}

/** Points searches at another index, once it is as good as the live one. */
export const switchTo = (
  deps: ReindexDeps,
  index: string,
  options: SwitchOptions = {},
): Promise<void> => withLock(deps, (locked) => runSwitch(locked, index, options));

/** Switches back to the index that was live before. Returns its name. */
export const rollback = (deps: ReindexDeps, options: SwitchOptions = {}): Promise<string> =>
  withLock(deps, async (locked) => {
    await finishInterruptedSwitch(locked);
    const standby = (await readBuilds(locked.pool))
      .filter(({ state }) => state === "standby")
      .sort((a, b) => Number(b.switchedAt) - Number(a.switchedAt))[0];
    if (!standby) throw new Error("There is no standby index to go back to");
    await runSwitch(locked, standby.index, options);
    return standby.index;
  });

/** The caller must hold the lock. */
export async function runSwitch(
  deps: ReindexDeps,
  index: string,
  options: SwitchOptions,
): Promise<void> {
  const { pool, search, log } = deps;
  await finishInterruptedSwitch(deps);

  const build = await findBuild(pool, index);
  if (!build) throw new Error(`There is no build of ${index}`);
  if (build.state === "live" && (await aliasTargets(search)).includes(index)) {
    log("info", "Already live", { index });
    return;
  }
  if (!isUpdated(build)) throw new Error(`Cannot switch to ${index}: it is ${build.state}`);

  await waitUntilCaughtUp(deps, build, options);
  await waitForGreen(deps, index, options.greenTimeoutMs ?? 600_000);
  await verify(deps, index, await findLiveIndex(deps, index), options);
  // Verifying takes a while, so make sure that the indexer still keeps up.
  await waitUntilCaughtUp(deps, build, options);

  // The alias first. A crash before the rows are updated leaves it on an index that the indexer
  // still updates, and finishInterruptedSwitch() completes the record.
  await pointAliasAt(search, index);
  await recordSwitch(pool, index);
  log("info", "Switched", { index });
}

/** The indexer consumes for these. */
const isUpdated = ({ state }: IndexBuild): boolean =>
  state === "catching_up" || state === "live" || state === "standby";

async function findLiveIndex(
  { pool, search }: ReindexDeps,
  except: string,
): Promise<string | undefined> {
  const live = (await readBuilds(pool)).find(({ state }) => state === "live")?.index;
  if (live === undefined || live === except) return undefined;
  // A lost index must not prevent switching away from it.
  return (await indexExists(search, live)) ? live : undefined;
}

/** Records a switch that moved the alias and then crashed. Every command does this first. */
export async function finishInterruptedSwitch({ pool, search, log }: ReindexDeps): Promise<void> {
  const [target, ...others] = await aliasTargets(search);
  if (target === undefined || others.length > 0) return;
  const build = await findBuild(pool, target);
  if (build?.state === "live") return;
  if (!build || !isUpdated(build)) {
    log("error", "The alias points at an index that nothing updates", { index: target });
    return;
  }
  log("warn", "Recording a switch that was interrupted", { index: target });
  await recordSwitch(pool, target);
}
