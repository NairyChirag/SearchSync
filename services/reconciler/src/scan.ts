import type { Client } from "@opensearch-project/opensearch";

export interface IndexPage {
  /** Documents that are not tombstones. */
  liveIds: string[];
  /** The highest version on this page, tombstones included. */
  highestVersion: number;
}

/** Reads the id and version of every searchable document, from one point in time. */
export async function* scanIndex(
  client: Client,
  index: string,
  pageSize: number,
): AsyncGenerator<IndexPage> {
  const created = await client.createPit({ index: [index], keep_alive: "5m" });
  const id = created.body.pit_id as string;
  try {
    let after: unknown[] | undefined;
    while (true) {
      const { body } = await client.search({
        body: {
          size: pageSize,
          version: true,
          _source: ["deleted"],
          pit: { id, keep_alive: "5m" },
          sort: [{ _shard_doc: "asc" }],
          track_total_hits: false,
          ...(after && { search_after: after }),
        } as never,
      });
      if (body.timed_out || body._shards.failed > 0) throw new Error("A search was incomplete");
      const { hits } = body.hits;
      const last = hits.at(-1);
      if (!last) return;
      yield {
        liveIds: hits
          .filter((hit) => (hit._source as { deleted?: boolean }).deleted !== true)
          .map((hit) => String(hit._id)),
        highestVersion: Math.max(...hits.map((hit) => Number(hit._version))),
      };
      after = last.sort as unknown[];
    }
  } finally {
    await client.deletePit({ body: { pit_id: [id] } as never });
  }
}
