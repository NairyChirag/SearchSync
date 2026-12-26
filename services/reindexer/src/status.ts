import { setTimeout as sleep } from "node:timers/promises";
import { indexerGroup } from "@searchsync/contracts";
import { type IndexBuild, readBuilds } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { countProducts } from "./preflight.ts";
import { aliasTargets } from "./target.ts";
import { lagOf } from "./topics.ts";

export interface IndexStatus {
  index: string;
  state: IndexBuild["state"];
  hasAlias: boolean;
  productsWritten: number;
  startedAt: Date;
  switchedAt: Date | null;
  /** Unread messages in both dirty topics. Null for a retired index. */
  lag: number | null;
  consumers: number | null;
  /** Only while backfilling. */
  backfill?: BackfillStatus;
}

export interface BackfillStatus {
  remaining: number;
  /** Measured just now, so zero if no build is running. */
  productsPerSecond: number;
  secondsLeft: number | null;
}

/** Changes nothing and needs no lock. Takes `sampleMs` if there is a backfill to measure. */
export async function readStatus(deps: ReindexDeps, sampleMs = 3_000): Promise<IndexStatus[]> {
  const { pool, search, topics, signal } = deps;
  let builds = await readBuilds(pool);
  const before = new Map(builds.map((build) => [build.index, build.productsWritten]));
  const measuredAt = Date.now();
  if (builds.some(({ state }) => state === "backfilling")) {
    await sleep(sampleMs, undefined, { signal });
    builds = await readBuilds(pool);
  }
  const seconds = (Date.now() - measuredAt) / 1_000;
  const aliased = await aliasTargets(search);

  return Promise.all(
    builds.map(async (build) => {
      const { index, state, productsWritten, startedAt, switchedAt } = build;
      const group = indexerGroup(index);
      const used = state !== "retired";
      const status: IndexStatus = {
        index,
        state,
        hasAlias: aliased.includes(index),
        productsWritten,
        startedAt,
        switchedAt,
        lag: used ? lagOf(await topics.progress(group)) : null,
        consumers: used ? await topics.memberCount(group) : null,
      };
      if (state === "backfilling") {
        const remaining = await countProducts(pool, build.lastProductId);
        const written = productsWritten - (before.get(index) ?? productsWritten);
        const productsPerSecond = written / seconds;
        status.backfill = {
          remaining,
          productsPerSecond,
          secondsLeft: productsPerSecond > 0 ? remaining / productsPerSecond : null,
        };
      }
      return status;
    }),
  );
}
