import { setTimeout as sleep } from "node:timers/promises";
import type { DirtyMessage } from "@searchsync/contracts";
import type { Pool } from "pg";
import { affectedProducts, claimJob } from "./jobs.ts";

export { affectedProducts, createFanoutJob, type FanoutScope } from "./jobs.ts";

export type Log = (
  level: "info" | "warn" | "error",
  message: string,
  fields?: Record<string, unknown>,
) => void;

export interface FanoutDeps {
  pool: Pool;
  /** Sends messages to dirty.bulk and resolves once they are acknowledged. */
  publish(messages: DirtyMessage[]): Promise<void>;
  log: Log;
  signal: AbortSignal;
}

export interface FanoutOptions {
  pageSize?: number;
  /** How often to look for a new job when there is none. */
  idleMs?: number;
}

/** Works through fan-out jobs until the signal is aborted. */
export async function runFanout(deps: FanoutDeps, options: FanoutOptions = {}): Promise<void> {
  const { log, signal } = deps;
  const { idleMs = 500 } = options;
  let failures = 0;
  while (!signal.aborted) {
    let worked = false;
    try {
      worked = await publishNextPage(deps, options);
      failures = 0;
    } catch (error) {
      failures++;
      log("error", "Could not publish a page, trying again", { error: String(error), failures });
    }
    if (worked) continue;
    const delay = failures === 0 ? idleMs : Math.min(10_000, 250 * 2 ** failures);
    await sleep(delay, undefined, { signal }).catch(() => {});
  }
}

/**
 * Publishes one page of the oldest job and saves the position. Returns false if there is no job.
 *
 * The position is saved after the messages are acknowledged. A crash in between publishes the
 * page again, which is harmless; the other order could skip a page.
 */
export async function publishNextPage(
  { pool, publish, log }: FanoutDeps,
  { pageSize = 1000 }: FanoutOptions = {},
): Promise<boolean> {
  const client = await pool.connect();
  let broken: Error | undefined;
  try {
    await client.query("BEGIN");
    const job = await claimJob(client);
    if (!job) {
      await client.query("ROLLBACK");
      return false;
    }
    const ids = await affectedProducts(client, job.scope, job.scopeId, job.lastProductId, pageSize);
    if (ids.length > 0) {
      await publish(
        ids.map((productId) => ({ v: 1, productId, cause: job.cause, emittedAtMs: Date.now() })),
      );
    }
    const finished = ids.length < pageSize;
    await client.query(
      `UPDATE pipeline.fanout_job SET last_product_id = $2,
         products_published = products_published + $3,
         finished_at = CASE WHEN $4 THEN now() END
       WHERE id = $1`,
      [job.id, ids.at(-1) ?? job.lastProductId, ids.length, finished],
    );
    await client.query("COMMIT");
    if (finished) {
      log("info", "Fan-out finished", { job: job.id, scope: job.scope, scopeId: job.scopeId });
    }
    return true;
  } catch (error) {
    broken = error instanceof Error ? error : new Error(String(error));
    throw error;
  } finally {
    // Closing the connection of a failed page rolls back and frees the job, even if the
    // connection itself is what failed.
    client.release(broken);
  }
}
