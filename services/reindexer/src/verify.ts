import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import type { Client } from "@opensearch-project/opensearch";
import { readDocuments } from "@searchsync/versioning";
import type { Pool } from "pg";
import type { ReindexDeps } from "./deps.ts";
import { readParkedIds } from "./parked.ts";
import { savedQueries } from "./saved-queries.ts";

export interface VerifyOptions {
  /** Products taken at random from Postgres, and as many from the index. At most 10,000. */
  sampleSize?: number | undefined;
  /** A difference may be a change in flight, so it is checked again after this long. */
  recheckMs?: number | undefined;
  /** A difference that is still there after this long is real. */
  verifyTimeoutMs?: number | undefined;
  /** Accept products that this index refuses. They cannot be found after the switch. */
  allowParked?: boolean | undefined;
}

/** Rejects unless the index holds what Postgres holds, as far as counts and samples can tell. */
export async function verify(
  deps: ReindexDeps,
  index: string,
  liveIndex: string | undefined,
  options: VerifyOptions,
): Promise<void> {
  const parked = await readParkedIds(deps.pool, index);
  if (parked.length > 0 && !options.allowParked) {
    throw new Error(
      `${index} refuses ${parked.length} products, such as ${parked.slice(0, 5).join(", ")}. ` +
        "Fix them, or allow parked products",
    );
  }
  await compareCounts(deps, index, parked, options);
  await compareSample(deps, index, parked, options);
  await runSavedQueries(deps, index, liveIndex);
}

/**
 * The index is a little behind Postgres, so its count must lie within the range that Postgres went
 * through while we watched. If nothing changes, that is one number.
 */
async function compareCounts(
  { pool, search, signal, log }: ReindexDeps,
  index: string,
  parked: string[],
  { recheckMs = 1_000, verifyTimeoutMs = 30_000 }: VerifyOptions,
): Promise<void> {
  const deadline = Date.now() + verifyTimeoutMs;
  const expected: number[] = [];
  while (true) {
    expected.push(await countInPostgres(pool, parked));
    const found = await countInIndex(search, index, parked);
    expected.push(await countInPostgres(pool, parked));
    const [least, most] = [Math.min(...expected), Math.max(...expected)];
    if (found >= least && found <= most) {
      log("info", "Counts match", { index, found, least, most });
      return;
    }
    if (Date.now() >= deadline) {
      throw new Error(`${index} has ${found} products, but Postgres has ${least} to ${most}`);
    }
    await sleep(recheckMs, undefined, { signal });
  }
}

async function countInPostgres(pool: Pool, except: string[]): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    "SELECT count(*) FROM product WHERE id <> ALL($1::bigint[])",
    [except],
  );
  return Number(rows[0]?.count);
}

async function countInIndex(search: Client, index: string, except: string[]): Promise<number> {
  await search.indices.refresh({ index });
  const { body } = await search.count({
    index,
    body: {
      query: {
        bool: {
          filter: [{ term: { deleted: false } }],
          must_not: [{ terms: { product_id: except } }],
        },
      },
    },
  });
  return body.count;
}

/** Compares every field of random products. Sampling the index too finds ones that should be gone. */
async function compareSample(
  { pool, search, signal, log }: ReindexDeps,
  index: string,
  parked: string[],
  { sampleSize = 1_000, recheckMs = 1_000, verifyTimeoutMs = 30_000 }: VerifyOptions,
): Promise<void> {
  const except = new Set(parked);
  const sample = new Set([
    ...(await sampleFromPostgres(pool, sampleSize)),
    ...(await sampleFromIndex(search, index, sampleSize)),
  ]);
  const ids = [...sample].filter((id) => !except.has(id));

  const deadline = Date.now() + verifyTimeoutMs;
  let differences = await findDifferences(pool, search, index, ids);
  while (differences.size > 0) {
    if (Date.now() >= deadline) {
      const examples = [...differences].slice(0, 5).map(([id, what]) => `${id} (${what})`);
      throw new Error(
        `${differences.size} of ${ids.length} sampled products differ in ${index}: ` +
          examples.join(", "),
      );
    }
    log("info", "Checking differences again", { index, count: differences.size });
    await sleep(recheckMs, undefined, { signal });
    differences = await findDifferences(pool, search, index, [...differences.keys()]);
  }
  log("info", "The sample matches", { index, products: ids.length });
}

async function sampleFromPostgres(pool: Pool, size: number): Promise<string[]> {
  const { rows } = await pool.query<{ id: string }>(
    "SELECT id FROM product ORDER BY random() LIMIT $1",
    [size],
  );
  return rows.map((row) => row.id);
}

async function sampleFromIndex(search: Client, index: string, size: number): Promise<string[]> {
  const { body } = await search.search({
    index,
    body: {
      size,
      _source: false,
      query: {
        function_score: { query: { term: { deleted: false } }, functions: [{ random_score: {} }] },
      },
    },
  });
  return body.hits.hits.map((hit) => String(hit._id));
}

/** product id -> what is different. */
export async function findDifferences(
  pool: Pool,
  search: Client,
  index: string,
  ids: string[],
): Promise<Map<string, string>> {
  const differences = new Map<string, string>();
  if (ids.length === 0) return differences;
  // Reads by id see writes that are not searchable yet.
  const { body } = await search.mget({ index, body: { ids } });
  const expected = await readDocuments(pool, ids);
  ids.forEach((id, position) => {
    const doc = body.docs[position];
    if (!doc || !("found" in doc)) throw new Error(`Cannot read product ${id} from ${index}`);
    const stored = doc._source as Record<string, unknown> | undefined;
    const product = expected.get(id) as Record<string, unknown> | undefined;
    if (!product) {
      if (stored && stored.deleted !== true) differences.set(id, "should be deleted");
    } else if (!stored) {
      differences.set(id, "missing");
    } else {
      const fields = [...new Set([...Object.keys(product), ...Object.keys(stored)])].filter(
        (field) => !isDeepStrictEqual(product[field], stored[field]),
      );
      if (fields.length > 0) differences.set(id, `different ${fields.join(" and ")}`);
    }
  });
  return differences;
}

/**
 * A mapping change may move results a little, so only a search that fails, or that finds nothing
 * where the live index finds something, is a problem.
 */
async function runSavedQueries(
  { search, log }: ReindexDeps,
  index: string,
  liveIndex: string | undefined,
): Promise<void> {
  for (const [name, query] of Object.entries(savedQueries)) {
    const count = async (target: string): Promise<number> => {
      const { body } = await search.search({
        index: target,
        allow_partial_search_results: false,
        body: { ...query, track_total_hits: true, post_filter: { term: { deleted: false } } },
      });
      const { total } = body.hits;
      return typeof total === "object" ? total.value : (total ?? 0);
    };
    const found = await count(index);
    const foundLive = liveIndex === undefined ? undefined : await count(liveIndex);
    log("info", "Ran a saved query", { name, index, found, liveIndex, foundLive });
    if (found === 0 && foundLive) {
      throw new Error(
        `"${name}" finds ${foundLive} products in ${liveIndex}, but none in ${index}`,
      );
    }
  }
}
