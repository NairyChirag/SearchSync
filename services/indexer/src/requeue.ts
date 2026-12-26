import { DIRTY_BULK, type DirtyMessage } from "@searchsync/contracts";
import type { DirtyPublisher } from "@searchsync/kafka";
import type { Pool } from "pg";

const PAGE_SIZE = 1_000;

/**
 * Asks for parked products to be indexed again: one product, or all of them. Returns how many
 * were asked for. The entries stay until a write succeeds, so a product that is still broken
 * simply stays parked.
 */
export async function requeueParked(
  pool: Pool,
  publisher: DirtyPublisher,
  index: string,
  productId?: string,
): Promise<number> {
  let requeued = 0;
  let after = "-1";
  while (true) {
    const { rows } = await pool.query<{ product_id: string }>(
      `SELECT product_id FROM pipeline.parked_document
       WHERE index_name = $1 AND product_id > $2 AND ($3::bigint IS NULL OR product_id = $3)
       ORDER BY product_id LIMIT $4`,
      [index, after, productId ?? null, PAGE_SIZE],
    );
    const last = rows.at(-1);
    if (!last) return requeued;
    await publisher.publish(
      DIRTY_BULK,
      rows.map(
        (row): DirtyMessage => ({
          v: 1,
          productId: row.product_id,
          cause: { kind: "repair", source: "unpark" },
          emittedAtMs: Date.now(),
        }),
      ),
    );
    requeued += rows.length;
    after = last.product_id;
  }
}
