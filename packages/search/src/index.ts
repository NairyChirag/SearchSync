import { Client, errors } from "@opensearch-project/opensearch";
import { SEARCH_ALIAS } from "@searchsync/contracts";
import type { VersionedWrite } from "@searchsync/versioning";
import productsV1 from "../../contracts/opensearch/products_v1.json" with { type: "json" };
import { classifyItem, isIndexClosed, isIndexMissing, type WriteOutcome } from "./outcome.ts";

export type { WriteOutcome } from "./outcome.ts";
export { removeOldTombstones } from "./tombstones.ts";

const REQUEST_TIMEOUT_MS = 30_000;
// How long OpenSearch waits for an unavailable shard. Shorter than the request timeout, so that
// we get an answer for each item instead of a timeout for the whole request.
const SHARD_TIMEOUT = "10s";
// Changes to indices and aliases go through the cluster manager, which has its own 30 s limits.
const ADMIN_TIMEOUT_MS = 90_000;

/**
 * `urls` can name several nodes with commas in between, and requests then take turns.
 *
 * Does not retry by default: callers decide when to retry and must see every 429. With `retries`,
 * a request that cannot reach a node goes to another one.
 */
export function createSearchClient(urls: string, { retries = 0 } = {}): Client {
  return new Client({
    nodes: urls.split(","),
    maxRetries: retries,
    requestTimeout: REQUEST_TIMEOUT_MS,
  });
}

/** The cluster cannot be reached, or failed the request as a whole. Pause; never park. */
export class SearchUnavailableError extends Error {
  override name = "SearchUnavailableError";
}

/** The target index does not exist. Stop and alert; retrying cannot help. */
export class IndexMissingError extends Error {
  override name = "IndexMissingError";
}

/**
 * Sends one bulk request with external versions to a concrete index, never an alias.
 * Outcomes are in the same order as `writes`. Does not retry.
 * Rejects with SearchUnavailableError or IndexMissingError.
 */
export async function bulkWrite(
  client: Client,
  index: string,
  writes: readonly VersionedWrite[],
): Promise<WriteOutcome[]> {
  if (index === SEARCH_ALIAS) throw new Error(`Refusing to write through the alias ${index}`);
  if (writes.length === 0) return [];

  const response = await sendBulk(client, index, writes);
  if ("tooLarge" in response && response.tooLarge !== undefined) {
    if (writes.length === 1) return [{ kind: "rejected", reason: response.tooLarge }];
    const middle = Math.ceil(writes.length / 2);
    return [
      ...(await bulkWrite(client, index, writes.slice(0, middle))),
      ...(await bulkWrite(client, index, writes.slice(middle))),
    ];
  }
  if ("throttled" in response) {
    return writes.map(() => ({ kind: "retry", throttled: true, reason: response.throttled }));
  }
  return writes.map((write, position) => {
    const item = response.items[position]?.index;
    if (!item) throw new Error(`The bulk response has no result for product ${write.productId}`);
    if (isIndexMissing(item)) throw new IndexMissingError(`Index ${index} does not exist`);
    // A setup mistake, not a bad document: parking every product would hide it.
    if (item.error?.reason?.includes("no write index is defined")) {
      throw new Error(`${index} is an alias, not an index`);
    }
    if (isIndexClosed(item)) throw new SearchUnavailableError(`Index ${index} is closed`);
    if (item._index !== index) throw new Error(`${index} is an alias of ${item._index}`);
    return classifyItem(item);
  });
}

async function sendBulk(client: Client, index: string, writes: readonly VersionedWrite[]) {
  try {
    const { body } = await client.bulk({
      index,
      require_alias: false,
      timeout: SHARD_TIMEOUT,
      body: writes.flatMap(({ productId, version, document }) => [
        // The version stays a string: a JavaScript number could round it.
        { index: { _id: productId, version, version_type: "external" } },
        document,
      ]),
    });
    return body;
  } catch (error) {
    // The cluster is up but overloaded, so callers must slow down, just as for item 429s.
    if (error instanceof errors.ResponseError && error.statusCode === 429) {
      return { throttled: error.message };
    }
    if (error instanceof errors.ResponseError && error.statusCode === 413) {
      return { tooLarge: `The document is too large: ${error.message}` };
    }
    if (isUnavailable(error)) {
      throw new SearchUnavailableError(`OpenSearch is unavailable: ${error.message}`, {
        cause: error,
      });
    }
    // Any other 4xx is a bug or a wrong setting. Pausing would hide it.
    throw error;
  }
}

const isUnavailable = (error: unknown): error is Error =>
  error instanceof errors.ConnectionError ||
  error instanceof errors.TimeoutError ||
  error instanceof errors.NoLivingConnectionsError ||
  error instanceof errors.RequestAbortedError ||
  (error instanceof errors.ResponseError && (error.statusCode ?? 0) >= 500);

/** Creates an index with the products_v1 mapping. Rejects if it exists. */
export async function createProductIndex(client: Client, index: string): Promise<void> {
  await client.indices.create(
    { index, body: productsV1 as Record<string, unknown> },
    { requestTimeout: ADMIN_TIMEOUT_MS },
  );
}

/** Points the search alias at one index in a single atomic call. The alias hides tombstones. */
export async function pointAliasAt(client: Client, index: string): Promise<void> {
  // By name, because a wildcard skips closed indexes, and then the alias would stay on them.
  const holders = (await aliasHolders(client)).filter((holder) => holder !== index);
  await client.indices.updateAliases(
    {
      body: {
        actions: [
          ...holders.map((holder) => ({ remove: { index: holder, alias: SEARCH_ALIAS } })),
          {
            add: {
              index,
              alias: SEARCH_ALIAS,
              filter: { term: { deleted: false } },
              // Makes OpenSearch itself refuse writes through the alias.
              is_write_index: false,
            },
          },
        ],
      },
    },
    { requestTimeout: ADMIN_TIMEOUT_MS },
  );
}

/** Every index with the search alias, closed ones included. */
async function aliasHolders(client: Client): Promise<string[]> {
  try {
    const { body } = await client.indices.getAlias({ name: SEARCH_ALIAS, expand_wildcards: "all" });
    return Object.keys(body);
  } catch (error) {
    if (error instanceof errors.ResponseError && error.statusCode === 404) return [];
    throw error;
  }
}
