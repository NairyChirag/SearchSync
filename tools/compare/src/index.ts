import type { Client } from "@opensearch-project/opensearch";
import type { LiveDocument } from "@searchsync/contracts";
import type { Pool } from "pg";

/**
 * Compares every document in an index with Postgres (spec section 7). Writes must have stopped.
 *
 * It builds the expected documents with its own queries instead of the ones in
 * @searchsync/versioning: a mistake shared by both sides would otherwise go unnoticed.
 */

export type Difference =
  | { productId: string; kind: "missing" }
  /** The product exists, but search has it as deleted. */
  | { productId: string; kind: "tombstone" }
  | { productId: string; kind: "different"; fields: string[] }
  /** Search shows a product that Postgres does not have. */
  | { productId: string; kind: "extra" };

export interface CompareResult {
  /** Products in Postgres, all of them checked. */
  products: number;
  /** Documents in the index that are not tombstones, all of them checked. */
  documents: number;
  differenceCount: number;
  /** The first differences found, at most `maxExamples`. */
  examples: Difference[];
}

export interface CompareOptions {
  pageSize?: number;
  concurrency?: number;
  maxExamples?: number;
}

export async function compare(
  pool: Pool,
  client: Client,
  index: string,
  { pageSize = 1000, concurrency = 4, maxExamples = 20 }: CompareOptions = {},
): Promise<CompareResult> {
  const result: CompareResult = { products: 0, documents: 0, differenceCount: 0, examples: [] };
  const report = (difference: Difference) => {
    result.differenceCount++;
    if (result.examples.length < maxExamples) result.examples.push(difference);
  };

  await client.indices.refresh({ index });
  await inParallel(concurrency, productIdPages(pool, pageSize), async (ids) => {
    result.products += ids.length;
    await checkProducts(pool, client, index, ids, report);
  });
  await inParallel(concurrency, liveIdPages(client, index, pageSize), async (ids) => {
    result.documents += ids.length;
    const { rows } = await pool.query<{ id: string }>(
      "SELECT id FROM product WHERE id = ANY($1::bigint[])",
      [ids],
    );
    const existing = new Set(rows.map((row) => row.id));
    for (const productId of ids) if (!existing.has(productId)) report({ productId, kind: "extra" });
  });
  return result;
}

async function checkProducts(
  pool: Pool,
  client: Client,
  index: string,
  ids: string[],
  report: (difference: Difference) => void,
): Promise<void> {
  const [expected, response] = await Promise.all([
    expectedDocuments(pool, ids),
    client.mget({ index, body: { ids } }),
  ]);
  const found = new Map<string, Record<string, unknown>>();
  for (const doc of response.body.docs) {
    if ("error" in doc && doc.error) {
      throw new Error(`Cannot read document ${doc._id}: ${JSON.stringify(doc.error)}`);
    }
    if ("found" in doc && doc.found && doc._source) {
      found.set(doc._id, doc._source as Record<string, unknown>);
    }
  }
  for (const [productId, document] of expected) {
    const actual = found.get(productId);
    if (!actual) report({ productId, kind: "missing" });
    else if (actual.deleted === true) report({ productId, kind: "tombstone" });
    else {
      const fields = differingFields({ ...document }, actual);
      if (fields.length > 0) report({ productId, kind: "different", fields });
    }
  }
}

export function differingFields(
  expected: Record<string, unknown>,
  actual: Record<string, unknown>,
): string[] {
  const names = new Set([...Object.keys(expected), ...Object.keys(actual)]);
  return [...names]
    .filter((name) => JSON.stringify(expected[name]) !== JSON.stringify(actual[name]))
    .sort();
}

async function expectedDocuments(pool: Pool, ids: string[]): Promise<Map<string, LiveDocument>> {
  const [products, links] = await Promise.all([
    pool.query(
      `SELECT p.id, p.title, p.description, p.price_minor, p.status,
              s.id AS seller_id, s.name AS seller_name, s.rating
       FROM product p JOIN seller s ON s.id = p.seller_id
       WHERE p.id = ANY($1::bigint[])`,
      [ids],
    ),
    pool.query(
      `SELECT l.product_id, c.id, c.name
       FROM product_category l JOIN category c ON c.id = l.category_id
       WHERE l.product_id = ANY($1::bigint[])
       ORDER BY l.product_id, c.id`,
      [ids],
    ),
  ]);
  const documents = new Map<string, LiveDocument>();
  for (const row of products.rows) {
    documents.set(row.id, {
      product_id: row.id,
      deleted: false,
      title: row.title,
      description: row.description,
      price_minor: Number(row.price_minor),
      status: row.status,
      seller_id: row.seller_id,
      seller_name: row.seller_name,
      seller_rating: Number(row.rating),
      category_ids: [],
      category_names: [],
    });
  }
  for (const link of links.rows) {
    const document = documents.get(link.product_id);
    document?.category_ids.push(link.id);
    document?.category_names.push(link.name);
  }
  return documents;
}

async function* productIdPages(pool: Pool, pageSize: number): AsyncGenerator<string[]> {
  let after: string | undefined;
  while (true) {
    const { rows }: { rows: { id: string }[] } = await pool.query(
      `SELECT id FROM product WHERE $1::bigint IS NULL OR id > $1 ORDER BY id LIMIT $2`,
      [after ?? null, pageSize],
    );
    const last = rows.at(-1);
    if (!last) return;
    yield rows.map((row) => row.id);
    after = last.id;
  }
}

async function* liveIdPages(
  client: Client,
  index: string,
  pageSize: number,
): AsyncGenerator<string[]> {
  const pit = await client.createPit({ index: [index], keep_alive: "5m" });
  const id = pit.body.pit_id as string;
  try {
    let after: unknown[] | undefined;
    while (true) {
      const { body } = await client.search({
        body: {
          size: pageSize,
          _source: false,
          pit: { id, keep_alive: "5m" },
          query: { bool: { must_not: { term: { deleted: true } } } },
          sort: [{ _shard_doc: "asc" }],
          track_total_hits: false,
          ...(after && { search_after: after }),
        } as never,
      });
      if (body.timed_out || body._shards.failed > 0) throw new Error("A search was incomplete");
      const last = body.hits.hits.at(-1);
      if (!last) return;
      yield body.hits.hits.map((hit) => hit._id as string);
      after = last.sort as unknown[];
    }
  } finally {
    await client.deletePit({ body: { pit_id: [id] } as never });
  }
}

/** Runs `work` on each item with at most `limit` at a time. */
async function inParallel<T>(
  limit: number,
  items: AsyncGenerator<T>,
  work: (item: T) => Promise<void>,
): Promise<void> {
  const worker = async () => {
    // Several workers may share one async generator: it queues their next() calls.
    while (true) {
      const next = await items.next();
      if (next.done) return;
      await work(next.value);
    }
  };
  try {
    await Promise.all(Array.from({ length: limit }, worker));
  } finally {
    await items.return(undefined);
  }
}
