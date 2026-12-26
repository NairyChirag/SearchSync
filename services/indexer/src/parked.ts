import type { VersionedWrite } from "@searchsync/versioning";
import type { Pool } from "pg";

export interface RejectedWrite {
  write: VersionedWrite;
  reason: string;
}

export interface ParkedStore {
  park(rejected: readonly RejectedWrite[]): Promise<void>;
  /** Removes entries that are older than these writes, because the index now holds newer data. */
  clear(writes: readonly VersionedWrite[]): Promise<void>;
}

/** Documents that one index refuses because of their content (spec 6.6). */
export const createParkedStore = (pool: Pool, index: string): ParkedStore => ({
  async park(rejected) {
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
  },

  async clear(writes) {
    if (writes.length === 0) return;
    await pool.query(
      `DELETE FROM pipeline.parked_document AS parked
       USING unnest($2::bigint[], $3::bigint[]) AS written (product_id, version)
       WHERE parked.index_name = $1
         AND parked.product_id = written.product_id
         AND parked.version < written.version`,
      [index, writes.map(({ productId }) => productId), writes.map(({ version }) => version)],
    );
  },
});
