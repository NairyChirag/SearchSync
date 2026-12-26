import { FIRST_INDEX } from "@searchsync/contracts";
import { type BuildOptions, runBuild } from "./build.ts";
import { readBuilds } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { withLock } from "./lock.ts";
import { finishInterruptedSwitch, runSwitch, type SwitchOptions } from "./switch.ts";

export type FirstLoadOptions = Omit<BuildOptions, "index"> & SwitchOptions;

/** Builds the first index and makes it live. Does nothing if an index is live already. */
export const firstLoad = (deps: ReindexDeps, options: FirstLoadOptions = {}): Promise<void> =>
  withLock(deps, async (locked) => {
    await finishInterruptedSwitch(locked);
    const live = (await readBuilds(locked.pool)).find(({ state }) => state === "live");
    if (live) {
      locked.log("info", "There is a live index, nothing to do", { index: live.index });
      return;
    }
    await runBuild(locked, { ...options, index: FIRST_INDEX });
    await runSwitch(locked, FIRST_INDEX, options);
  });
