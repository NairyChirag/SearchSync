import type { API, Client } from "@opensearch-project/opensearch";
import { errors } from "@opensearch-project/opensearch";
import { type LiveDocument, SEARCH_ALIAS } from "@searchsync/contracts";
import { type Cursor, encodeCursor, type SearchQuery } from "./request.ts";

/** OpenSearch is down, overloaded, too slow, or has no index behind the alias. */
export class SearchUnavailableError extends Error {}

const FACET_SIZE = 20;

export function buildSearch(query: SearchQuery): API.Search_RequestBody {
  const filter: object[] = [];
  if (query.status) filter.push({ term: { status: query.status } });
  if (query.seller_id) filter.push({ term: { seller_id: query.seller_id } });
  if (query.category_id) filter.push({ term: { category_ids: query.category_id } });
  if (query.price_min !== undefined || query.price_max !== undefined) {
    filter.push({ range: { price_minor: { gte: query.price_min, lte: query.price_max } } });
  }
  if (query.min_rating !== undefined) {
    filter.push({ range: { seller_rating: { gte: query.min_rating } } });
  }

  const sortField = { relevance: "_score", price: "price_minor", rating: "seller_rating" };
  return {
    query: {
      bool: {
        must: query.q
          ? {
              // Every word must appear, but the words may be spread over the fields.
              multi_match: {
                query: query.q,
                type: "cross_fields",
                operator: "and",
                fields: ["title^3", "description", "seller_name", "category_names"],
              },
            }
          : { match_all: {} },
        filter,
      },
    },
    // product_id makes the order total, so paging neither repeats nor skips equal hits.
    sort: [{ [sortField[query.sort]]: { order: query.order } }, { product_id: { order: "asc" } }],
    ...(query.cursor && { search_after: query.cursor.slice(2) as [number, string] }),
    // One extra hit tells whether there is a next page.
    size: query.size + 1,
    _source: { excludes: ["deleted"] },
    track_total_hits: true,
    aggs: {
      statuses: { terms: { field: "status" } },
      sellers: facet("seller_id", ["seller_name"]),
      categories: facet("category_ids", ["category_ids", "category_names"]),
    },
  } as API.Search_RequestBody;
}

/** The most common ids, each with one document to take the name from. */
const facet = (field: string, nameFields: string[]) => ({
  terms: { field, size: FACET_SIZE },
  aggs: { sample: { top_hits: { size: 1, sort: ["_doc"], _source: nameFields } } },
});

/** Fails with SearchUnavailableError when there is no complete answer within `timeoutMs`. */
export async function runSearch(
  client: Client,
  body: API.Search_RequestBody,
  timeoutMs: number,
): Promise<SearchResult> {
  const request = client.search(
    { index: SEARCH_ALIAS, allow_partial_search_results: false, body },
    { maxRetries: 0 },
  );
  // The client's own requestTimeout restarts with every byte and stops once headers arrive.
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new SearchUnavailableError(`No answer within ${timeoutMs} ms`));
      // OpenSearch cancels a search whose connection closes.
      request.abort();
    }, timeoutMs);
  });
  try {
    const response = await Promise.race([request, deadline]);
    return response.body as unknown as SearchResult;
  } catch (error) {
    throw isUnavailable(error)
      ? new SearchUnavailableError((error as Error).message, { cause: error })
      : error;
  } finally {
    clearTimeout(timer);
  }
}

function isUnavailable(error: unknown): boolean {
  if (error instanceof errors.ResponseError) {
    // 404: the alias does not exist, so nothing can be searched yet.
    return error.statusCode === 404 || error.statusCode === 429 || error.statusCode >= 500;
  }
  return error instanceof errors.OpenSearchClientError;
}

type SearchHit = Omit<LiveDocument, "deleted">;

interface Bucket {
  key: string;
  doc_count: number;
}
interface NamedBucket extends Bucket {
  sample: { hits: { hits: { _source: SearchHit }[] } };
}

/** The parts of the response to a buildSearch() request that we read. */
export interface SearchResult {
  hits: { total: { value: number }; hits: { _source: SearchHit; sort: [number, string] }[] };
  aggregations: {
    statuses: { buckets: Bucket[] };
    sellers: { buckets: NamedBucket[] };
    categories: { buckets: NamedBucket[] };
  };
}

export function toResponse(query: SearchQuery, { hits, aggregations }: SearchResult) {
  const page = hits.hits.slice(0, query.size);
  const last = page.at(-1);
  const cursor: Cursor | undefined =
    last && hits.hits.length > query.size ? [query.sort, query.order, ...last.sort] : undefined;
  return {
    total: hits.total.value,
    hits: page.map((hit) => hit._source),
    next_cursor: cursor ? encodeCursor(cursor) : null,
    facets: {
      statuses: aggregations.statuses.buckets.map(({ key, doc_count }) => ({
        status: key,
        count: doc_count,
      })),
      sellers: named(aggregations.sellers.buckets, (_id, hit) => hit.seller_name),
      // The two arrays of a document are in the same order.
      categories: named(
        aggregations.categories.buckets,
        (id, hit) => hit.category_names[hit.category_ids.indexOf(id)],
      ),
    },
  };
}

const named = (
  buckets: NamedBucket[],
  nameOf: (id: string, hit: SearchHit) => string | undefined,
) =>
  buckets.map(({ key, doc_count, sample }) => {
    const hit = sample.hits.hits[0];
    return { id: key, name: hit ? nameOf(key, hit._source) : undefined, count: doc_count };
  });
