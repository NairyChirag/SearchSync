import { indexerGroup, REPLICATION_SLOT, topics } from "@searchsync/contracts";
import type { PartitionProgress } from "@searchsync/kafka";
import type { Pool } from "pg";
import { type IndexBuild, readBuilds } from "./builds.ts";
import type { ReindexDeps } from "./deps.ts";
import { dirtyTopics } from "./topics.ts";

/** Products per second. An assumption, a fifth of the guess in docs/DESIGN.md. */
const EXPECTED_RATE = 1_000;
/** Retention must be this many times the estimate. */
const SAFETY_FACTOR = 2;

export interface PreflightOptions {
  expectedRate?: number | undefined;
  maxRate?: number | undefined;
  ignoreRetention?: boolean | undefined;
}

/** Refuses a new build that could not succeed. Changes nothing. */
export async function preflight(
  { pool, topics: dirty, log }: ReindexDeps,
  options: PreflightOptions,
): Promise<void> {
  const unfinished = (await readBuilds(pool)).find(
    ({ state }) => state === "backfilling" || state === "catching_up",
  );
  if (unfinished) {
    throw new Error(
      `The build of ${unfinished.index} is not finished (${unfinished.state}). ` +
        "Finish or abandon it first",
    );
  }
  await checkSlot(pool);
  // Rejects if a topic is missing.
  await dirty.endOffsets();

  const products = await countProducts(pool);
  const estimate = estimateDuration(products, options);
  // tools/setup refuses to start with topics that do not have the retention in the contracts.
  const retentionMs = Math.min(
    ...topics
      .filter(({ name }) => (dirtyTopics as readonly string[]).includes(name))
      .map((topic) => topic.retentionMs),
  );
  const fields = {
    products,
    assumedProductsPerSecond: estimate.rate,
    estimatedMinutes: Math.ceil(estimate.totalMs / 60_000),
    retentionHours: retentionMs / 3_600_000,
  };
  log("info", "Estimated the backfill plus catch-up", fields);
  if (estimate.totalMs * SAFETY_FACTOR > retentionMs) {
    const problem =
      `Backfill plus catch-up may take ${fields.estimatedMinutes} minutes, and the dirty topics ` +
      `keep messages for only ${fields.retentionHours} hours`;
    if (!options.ignoreRetention) {
      throw new Error(`${problem}. Set the expected rate if it is wrong, or ignore the retention`);
    }
    log("warn", problem);
  }
}

/** Assumes that catching up takes as long as the backfill itself. */
export function estimateDuration(
  products: number,
  { expectedRate = EXPECTED_RATE, maxRate = Number.POSITIVE_INFINITY }: PreflightOptions,
): { rate: number; totalMs: number } {
  const rate = Math.min(expectedRate, maxRate);
  return { rate, totalMs: (2 * products * 1_000) / rate };
}

export async function countProducts(pool: Pool, aboveId = "0"): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    "SELECT count(*) FROM product WHERE id > $1",
    [aboveId],
  );
  return Number(rows[0]?.count);
}

/** Without the slot, changes made during the build would never reach the new index. */
async function checkSlot(pool: Pool): Promise<void> {
  const { rows } = await pool.query<{ usable: boolean }>(
    `SELECT wal_status IS DISTINCT FROM 'lost' AND invalidation_reason IS NULL AS usable
     FROM pg_replication_slots WHERE slot_name = $1`,
    [REPLICATION_SLOT],
  );
  if (!rows[0]?.usable) {
    const problem = rows[0] ? "has lost changes" : "does not exist";
    throw new Error(`Replication slot ${REPLICATION_SLOT} ${problem}. Set up the pipeline first`);
  }
}

/** Rejects if changes made since the build started can no longer reach its index. */
export async function checkNothingMissed(
  { pool, topics: dirty }: ReindexDeps,
  { index, startOffsets, startedAt }: IndexBuild,
): Promise<void> {
  const { rowCount } = await pool.query(
    "SELECT FROM pipeline.replication_slot WHERE slot_name = $1 AND created_at > $2",
    [REPLICATION_SLOT, startedAt],
  );
  const problem = rowCount
    ? "The replication slot was created again after the build started"
    : findGap(await dirty.progress(indexerGroup(index)), startOffsets);
  if (problem) {
    throw new Error(`${problem}, so ${index} misses changes. Abandon it and build a new index`);
  }
}

/** The group must still be able to read everything after the start offsets. */
export function findGap(
  progress: readonly PartitionProgress[],
  startOffsets: IndexBuild["startOffsets"],
): string | undefined {
  for (const { topic, partition, low, high, committed } of progress) {
    const start = startOffsets[topic]?.[partition];
    const next = committed ?? (start === undefined ? low : BigInt(start));
    if (next < low) return `Messages of ${topic}/${partition} expired before they were read`;
    if (next > high) return `${topic}/${partition} is shorter than when the build started`;
  }
  return undefined;
}
