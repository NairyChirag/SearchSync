import { setTimeout as sleep } from "node:timers/promises";
import { indexerGroup } from "@searchsync/contracts";
import { type BuildState, findBuild, markRetired } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { withLock } from "./lock.ts";
import { forgetParked } from "./parked.ts";
import { finishInterruptedSwitch } from "./switch.ts";
import { aliasTargets, deleteIndex } from "./target.ts";

const HOUR_MS = 3_600_000;
/** How long an old index stays available for a rollback (spec 6.8). */
const ROLLBACK_HOURS = 24;

export interface RetireOptions {
  /** Retire it even if it was live less than 24 hours ago. */
  force?: boolean | undefined;
  leaveTimeoutMs?: number | undefined;
  pollMs?: number | undefined;
}

/** Deletes an earlier live index and its consumer group. */
export const retire = (
  deps: ReindexDeps,
  index: string,
  options: RetireOptions = {},
): Promise<void> =>
  withLock(deps, async (locked) => {
    await finishInterruptedSwitch(locked);
    const switchedAt = (await findBuild(locked.pool, index))?.switchedAt;
    const hours = switchedAt ? (Date.now() - switchedAt.getTime()) / HOUR_MS : ROLLBACK_HOURS;
    if (hours < ROLLBACK_HOURS && !options.force) {
      throw new Error(
        `${index} was live ${hours.toFixed(1)} hours ago. Without it you cannot roll back. ` +
          `Wait until ${ROLLBACK_HOURS} hours have passed, or force it`,
      );
    }
    await remove(locked, index, ["standby"], options);
  });

/** Deletes an index that never went live, so that another build can start. */
export const abandon = (
  deps: ReindexDeps,
  index: string,
  options: RetireOptions = {},
): Promise<void> =>
  withLock(deps, async (locked) => {
    await finishInterruptedSwitch(locked);
    await remove(locked, index, ["backfilling", "catching_up"], options);
  });

async function remove(
  deps: ReindexDeps,
  index: string,
  from: readonly BuildState[],
  { leaveTimeoutMs = 120_000, pollMs = 500 }: RetireOptions,
): Promise<void> {
  const { pool, search, topics, log, signal } = deps;
  const state = (await findBuild(pool, index))?.state;
  // Already retired means that an earlier run was interrupted.
  if (!state || !(state === "retired" || from.includes(state))) {
    throw new Error(`${index} is ${state ?? "unknown"}, expected ${from.join(" or ")}`);
  }
  if ((await aliasTargets(search)).includes(index)) {
    throw new Error(`The search alias still points at ${index}`);
  }

  await markRetired(pool, index);
  const group = indexerGroup(index);
  const deadline = Date.now() + leaveTimeoutMs;
  for (let left = await topics.memberCount(group); left > 0; ) {
    if (Date.now() >= deadline) {
      throw new Error(`${left} consumers still use ${index}. Stop them and run this again`);
    }
    await sleep(pollMs, undefined, { signal });
    left = await topics.memberCount(group);
  }
  await deleteIndex(search, index);
  await topics.deleteGroup(group);
  await forgetParked(pool, index);
  log("info", "Retired", { index });
}
