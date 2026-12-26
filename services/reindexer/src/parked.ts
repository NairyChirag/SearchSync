import type { VersionedWrite } from "@searchsync/versioning";
import type { Pool } from "pg";

export interface RejectedWrite {
  write: VersionedWrite;
  reason: string;
}

/** Lists documents that the index refuses because of their content (spec 6.6). */
export async function park(
  pool: Pool,
  index: string,
  rejected: readonly RejectedWrite[],
): Promise<void> {
  if (rejected.length === 0) return;
  await pool.query(
    `INSERT INTO pipeline.parked_document AS parked (index_name, product_id, version, reason)
     SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::text[])
     ON CONFLICT (index_name, product_id) DO UPDATE
       SET version = excluded.version, reason = excluded.reason, last_parked_at = now()
       WHERE parked.version <= excluded.version`,
    [
      index,
      rejected.map(({ write }) => write.productId),
      rejected.map(({ write }) => write.version),
      rejected.map(({ reason }) => reason),
    ],
  );
}

/** Removes entries older than these writes, because the index now holds something newer. */
export async function clearParked(
  pool: Pool,
  index: string,
  finished: readonly VersionedWrite[],
): Promise<void> {
  if (finished.length === 0) return;
  await pool.query(
    `DELETE FROM pipeline.parked_document AS parked
     USING unnest($2::bigint[], $3::bigint[]) AS finished (product_id, version)
     WHERE parked.index_name = $1 AND parked.product_id = finished.product_id
       AND parked.version < finished.version`,
    [index, finished.map(({ productId }) => productId), finished.map(({ version }) => version)],
  );
}

export async function readParkedIds(pool: Pool, index: string): Promise<string[]> {
  const { rows } = await pool.query<{ product_id: string }>(
    "SELECT product_id FROM pipeline.parked_document WHERE index_name = $1 ORDER BY product_id",
    [index],
  );
  return rows.map((row) => row.product_id);
}

export async function forgetParked(pool: Pool, index: string): Promise<void> {
  await pool.query("DELETE FROM pipeline.parked_document WHERE index_name = $1", [index]);
}
