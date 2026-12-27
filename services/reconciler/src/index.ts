import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import type { DirtyMessage } from "@searchsync/contracts";
import {
  findDifferences,
  type IndexBuild,
  type ReindexDeps,
  readBuilds,
  readParkedIds,
  waitUntilCaughtUp,
} from "@searchsync/reindexer";
import { removeOldTombstones } from "@searchsync/search";
import { readDocuments } from "@searchsync/versioning";
import { scanIndex } from "./scan.ts";
import { raiseSequence } from "./sequence.ts";

export interface ReconcilerDeps extends ReindexDeps {
  /** Sends messages to dirty.bulk and resolves once they are acknowledged. */
  publish(messages: DirtyMessage[]): Promise<void>;
  /** Resolves once every change committed so far has been turned into dirty messages. */
  changesDelivered(): Promise<void>;
}

export interface ReconcileOptions {
  pageSize?: number;
  /** Rest between pages, to stay out of the way of real work. */
  pauseMs?: number;
  catchUpTimeoutMs?: number;
  /** Tombstones older than this are removed. */
  tombstoneAgeMs?: number;
}

const WEEK_MS = 7 * 24 * 3_600_000;

export interface ReconcileResult {
  index: string;
  products: number;
  documents: number;
  /** Differences at first sight, most of them changes still in flight. */
  suspects: number;
  drift: number;
  repaired: number;
  tombstonesRemoved: number;
}

/** Checks every index that is kept up to date, once. */
export async function reconcile(
  deps: ReconcilerDeps,
  options: ReconcileOptions = {},
): Promise<ReconcileResult[]> {
  const results: ReconcileResult[] = [];
  for (const build of await readBuilds(deps.pool)) {
    if (build.state !== "live" && build.state !== "standby") continue;
    results.push(await reconcileIndex(deps, build, options));
  }
  return results;
}

async function reconcileIndex(
  deps: ReconcilerDeps,
  build: IndexBuild,
  options: ReconcileOptions,
): Promise<ReconcileResult> {
  const { pool, search, signal, log } = deps;
  const { pageSize = 500, pauseMs = 200 } = options;
  const { index } = build;
  const suspects = new Set<string>();
  const inspect = async (ids: string[]) => {
    for (const id of (await findDifferences(pool, search, index, ids)).keys()) suspects.add(id);
  };

  let products = 0;
  for await (const ids of productIds(deps, pageSize)) {
    await inspect(ids);
    products += ids.length;
    await sleep(pauseMs, undefined, { signal });
  }

  let documents = 0;
  let highestVersion = 0;
  for await (const page of scanIndex(search, index, pageSize)) {
    signal.throwIfAborted();
    highestVersion = Math.max(highestVersion, page.highestVersion);
    documents += page.liveIds.length;
    await inspect(await withoutProduct(deps, page.liveIds));
  }
  // Must come before any repair: a repair with too low a version would be rejected.
  const raised = await raiseSequence(pool, highestVersion);
  if (raised) log("error", "Stored versions were above the version sequence", { index, ...raised });

  const drift = await confirm(deps, build, suspects, options);
  if (drift.size > 0) await repair(deps, build, drift, options);
  const open = await closeRepairedDrift(deps, index);
  const tombstonesRemoved = await removeOldTombstones(
    search,
    index,
    options.tombstoneAgeMs ?? WEEK_MS,
  );
  const result = {
    index,
    products,
    documents,
    suspects: suspects.size,
    drift: drift.size,
    repaired: [...drift.keys()].filter((id) => !open.has(id)).length,
    tombstonesRemoved,
  };
  await pool.query("UPDATE pipeline.index_build SET reconciled_at = now() WHERE index_name = $1", [
    index,
  ]);
  log(drift.size === 0 ? "info" : "warn", "Reconciled", result);
  return result;
}

/** Leaves only the differences that remain once everything in flight has been processed. */
async function confirm(
  deps: ReconcilerDeps,
  build: IndexBuild,
  suspects: Set<string>,
  options: ReconcileOptions,
): Promise<Map<string, string>> {
  if (suspects.size === 0) return new Map();
  const before = await readDocuments(deps.pool, [...suspects]);
  await deps.changesDelivered();
  await waitForIndexer(deps, build, options);
  // Parked documents are known to differ, and are reported on their own.
  const parked = new Set(await readParkedIds(deps.pool, build.index));
  const ids = [...suspects].filter((id) => !parked.has(id));
  const differences = await findDifferences(deps.pool, deps.search, build.index, ids);
  // A product that changed since the wait began may just be in flight again. The next pass sees it.
  const after = await readDocuments(deps.pool, [...differences.keys()]);
  for (const id of differences.keys()) {
    if (!isDeepStrictEqual(before.get(id), after.get(id))) differences.delete(id);
  }
  return differences;
}

/** Records drift, has it written again, and waits until that is done. */
async function repair(
  deps: ReconcilerDeps,
  build: IndexBuild,
  drift: Map<string, string>,
  options: ReconcileOptions,
): Promise<void> {
  const { pool, log } = deps;
  const ids = [...drift.keys()];
  for (const [productId, difference] of drift) {
    log("warn", "Drift", { index: build.index, productId, difference });
  }
  // Recorded before the repair, so a crash in between cannot hide it.
  await pool.query(
    `INSERT INTO pipeline.drift (index_name, product_id, difference, likely_cause)
     SELECT $1, found.* FROM unnest($2::bigint[], $3::text[], $4::text[])
       AS found (product_id, difference, likely_cause)
     WHERE NOT EXISTS (
       SELECT FROM pipeline.drift d
       WHERE d.index_name = $1 AND d.product_id = found.product_id AND d.repaired_at IS NULL)`,
    [build.index, ids, [...drift.values()], [...drift.values()].map(likelyCause)],
  );
  await deps.publish(
    ids.map((productId) => ({
      v: 1,
      productId,
      cause: { kind: "repair", source: "reconciler" },
      emittedAtMs: Date.now(),
    })),
  );
  await waitForIndexer(deps, build, options);
}

/**
 * Checks all recorded drift that is still open, and returns the products that still differ. This
 * includes drift of earlier passes, which may have failed between the repair and this check.
 */
async function closeRepairedDrift(
  { pool, search, log }: ReconcilerDeps,
  index: string,
): Promise<Set<string>> {
  const { rows } = await pool.query<{ id: string }>(
    `SELECT DISTINCT product_id AS id FROM pipeline.drift
     WHERE index_name = $1 AND repaired_at IS NULL`,
    [index],
  );
  const ids = rows.map((row) => row.id);
  const remaining = new Set((await findDifferences(pool, search, index, ids)).keys());
  await pool.query(
    `UPDATE pipeline.drift SET repaired_at = now()
     WHERE index_name = $1 AND product_id = ANY($2::bigint[]) AND repaired_at IS NULL`,
    [index, ids.filter((id) => !remaining.has(id))],
  );
  if (remaining.size > 0) {
    log("error", "Some drift is not repaired yet", { index, count: remaining.size });
  }
  return remaining;
}

export function likelyCause(difference: string): string {
  if (difference === "missing") return "never written, or removed directly in OpenSearch";
  if (difference === "should be deleted")
    return "a delete was missed, or the document was added directly";
  if (/\bdeleted\b/.test(difference)) return "wrongly marked as deleted, or changed directly";
  return "an update was missed, or the document was changed directly";
}

const waitForIndexer = (deps: ReconcilerDeps, build: IndexBuild, options: ReconcileOptions) =>
  waitUntilCaughtUp(deps, build, {
    catchUpTimeoutMs: options.catchUpTimeoutMs,
    maxDelayMs: Number.POSITIVE_INFINITY,
  });

async function* productIds({ pool }: ReconcilerDeps, pageSize: number): AsyncGenerator<string[]> {
  let after: string | null = null;
  while (true) {
    const { rows }: { rows: { id: string }[] } = await pool.query(
      "SELECT id FROM product WHERE $1::bigint IS NULL OR id > $1 ORDER BY id LIMIT $2",
      [after, pageSize],
    );
    const last = rows.at(-1);
    if (!last) return;
    yield rows.map((row) => row.id);
    after = last.id;
  }
}

async function withoutProduct({ pool }: ReconcilerDeps, ids: string[]): Promise<string[]> {
  const { rows } = await pool.query<{ id: string }>(
    `SELECT id FROM unnest($1::bigint[]) AS stored (id)
     WHERE NOT EXISTS (SELECT FROM product WHERE product.id = stored.id)`,
    [ids],
  );
  return rows.map((row) => row.id);
}
