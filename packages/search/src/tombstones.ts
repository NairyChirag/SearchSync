import type { Client } from "@opensearch-project/opensearch";

const PAGE_SIZE = 500;

/**
 * Really deletes tombstones older than `maxAgeMs` and returns how many (spec 6.4).
 *
 * Only if a tombstone is unchanged since it was found, so a product that was recreated in the
 * meantime stays. The age must be longer than the retention of the dirty topics, or a late message
 * could still bring an old version back.
 */
export async function removeOldTombstones(
  client: Client,
  index: string,
  maxAgeMs: number,
): Promise<number> {
  const before = new Date(Date.now() - maxAgeMs).toISOString();
  let removed = 0;
  while (true) {
    await client.indices.refresh({ index });
    const { body } = await client.search({
      index,
      body: {
        size: PAGE_SIZE,
        _source: false,
        seq_no_primary_term: true,
        query: {
          bool: {
            filter: [{ term: { deleted: true } }, { range: { deleted_at: { lt: before } } }],
          },
        },
      },
    });
    const { hits } = body.hits;
    if (hits.length === 0) return removed;
    const result = await client.bulk({
      index,
      body: hits.map((hit) => ({
        delete: { _id: hit._id, if_seq_no: hit._seq_no, if_primary_term: hit._primary_term },
      })),
    });
    const items = result.body.items.map((item) => item.delete);
    const deleted = items.filter((item) => item?.status === 200).length;
    const failed = items.find((item) => item?.status !== 200 && item?.status !== 409);
    if (failed) throw new Error(`Cannot remove a tombstone: ${JSON.stringify(failed.error)}`);
    removed += deleted;
    // All of them changed just now. The next run looks again.
    if (deleted === 0) return removed;
  }
}
