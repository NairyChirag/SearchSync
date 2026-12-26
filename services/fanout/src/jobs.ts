import type { DirtyMessage } from "@searchsync/contracts";
import type { Pool, PoolClient } from "pg";

export type FanoutScope = "seller" | "category";

export interface FanoutJob {
  id: string;
  scope: FanoutScope;
  scopeId: string;
  cause: DirtyMessage["cause"];
  lastProductId: string;
}

/** For the router. The change must already be visible. Adding the same change twice is harmless. */
export async function createFanoutJob(
  pool: Pool,
  job: Pick<FanoutJob, "scope" | "scopeId" | "cause">,
): Promise<void> {
  await pool.query(
    `INSERT INTO pipeline.fanout_job (scope, scope_id, cause) VALUES ($1, $2, $3)
     ON CONFLICT DO NOTHING`,
    [job.scope, job.scopeId, JSON.stringify(job.cause)],
  );
}

/**
 * The oldest open job that no other worker has. The lock lasts as long as the client's
 * transaction, so the job of a crashed worker is free again at once.
 */
export async function claimJob(client: PoolClient): Promise<FanoutJob | undefined> {
  const { rows } = await client.query(
    `SELECT id, scope, scope_id, cause, last_product_id FROM pipeline.fanout_job
     WHERE finished_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`,
  );
  const row = rows[0];
  return (
    row && {
      id: row.id,
      scope: row.scope,
      scopeId: row.scope_id,
      cause: row.cause,
      lastProductId: row.last_product_id,
    }
  );
}

/** The affected products, in id order, starting after `afterId`. */
export async function affectedProducts(
  client: Pool | PoolClient,
  scope: FanoutScope,
  scopeId: string,
  afterId: string,
  limit: number,
): Promise<string[]> {
  const { rows } = await client.query<{ id: string }>(
    scope === "seller"
      ? "SELECT id FROM product WHERE seller_id = $1 AND id > $2 ORDER BY id LIMIT $3"
      : `SELECT product_id AS id FROM product_category
         WHERE category_id = $1 AND product_id > $2 ORDER BY product_id LIMIT $3`,
    [scopeId, afterId, limit],
  );
  return rows.map((row) => row.id);
}
