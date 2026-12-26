import { setTimeout as delay } from "node:timers/promises";
import type { LiveDocument, ProductDocument } from "@searchsync/contracts";
import type { Pool } from "pg";

/**
 * The versioning and tombstone rules of spec 6.3 and 6.4. Every service that reads products for
 * indexing uses this module; none implements the rules itself.
 *
 * Functions take a Pool, never a client, because each statement must commit on its own.
 */

/** A transaction from the change stream was aborted or is unknown: a restore or a failover. */
export class HistoryChangedError extends Error {
  override name = "HistoryChangedError";
}

const FIRST_NORMAL_XID = 3n;
// With a synchronous standby, commits usually become visible within 1.5 to 4 ms.
const FIRST_POLL_DELAY_MS = 1;
const MAX_POLL_DELAY_MS = 200;
const INVALID_PARAMETER_VALUE = "22023";

/** Widens a 32-bit transaction id by its signed 32-bit distance from the snapshot's xmax. */
export function widenXid(xid32: string, snapshotXmax: string): string {
  const xid = BigInt(xid32);
  // Postgres never gives a transaction an id below 3, and reports those as finished.
  if (xid < FIRST_NORMAL_XID || xid >= 2n ** 32n) {
    throw new RangeError(`Not a 32-bit transaction id: ${xid32}`);
  }
  const xmax = BigInt(snapshotXmax);
  const full = xmax + BigInt.asIntN(32, xid - xmax);
  if (full < 0n) {
    throw new HistoryChangedError(`Transaction ${xid32} cannot exist when xmax is ${snapshotXmax}`);
  }
  return full.toString();
}

export interface WaitOptions {
  /** Rejects with an ordinary Error when exceeded. Nothing may be published in that case. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

/**
 * Rule 1. Resolves once every transaction (32-bit ids, as Debezium reports them) is visible to
 * any later statement on the primary. Rejects with HistoryChangedError if one never can be.
 */
export async function waitUntilVisible(
  pool: Pool,
  xids: Iterable<string>,
  { timeoutMs, signal }: WaitOptions = {},
): Promise<void> {
  const pending = new Set(xids);
  if (pending.size === 0) return;
  signal?.throwIfAborted();

  // Not AbortSignal.any(): the caller's signal can live as long as the process, and every call
  // must leave nothing attached to it.
  const stop = new AbortController();
  const stopped = new Promise<never>((_, reject) => {
    stop.signal.addEventListener("abort", () => reject(stop.signal.reason), { once: true });
  });
  const onAbort = () => stop.abort(signal?.reason);
  signal?.addEventListener("abort", onAbort, { once: true });
  const onTimeout = () => {
    const ids = [...pending].join(", ");
    stop.abort(new Error(`Transactions still not visible after ${timeoutMs} ms: ${ids}`));
  };
  const timer = timeoutMs === undefined ? undefined : setTimeout(onTimeout, timeoutMs);
  try {
    // A race, so that a query that hangs cannot outlast the timeout.
    await Promise.race([pollUntilFinished(pool, pending, stop.signal), stopped]);
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
  }
}

/** Removes ids from `pending` as their transactions finish. */
async function pollUntilFinished(
  pool: Pool,
  pending: Set<string>,
  signal: AbortSignal,
): Promise<void> {
  const xmax = await readSnapshotXmax(pool);
  const fullIds = new Map([...pending].map((xid) => [widenXid(xid, xmax), xid]));

  for (let delayMs = FIRST_POLL_DELAY_MS; ; delayMs = Math.min(delayMs * 2, MAX_POLL_DELAY_MS)) {
    for (const { xid, status } of await readStatuses(pool, [...fullIds.keys()])) {
      if (status === "aborted") throw new HistoryChangedError(`Transaction ${xid} was aborted`);
      if (status === "in progress") continue;
      // 'committed', or null when Postgres has already discarded the status of an old transaction.
      pending.delete(fullIds.get(xid) as string);
      fullIds.delete(xid);
    }
    if (fullIds.size === 0) return;
    await delay(delayMs, undefined, { signal });
  }
}

async function readSnapshotXmax(pool: Pool): Promise<string> {
  const { rows } = await pool.query<{ xmax: string }>(
    "SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xmax",
  );
  return onlyRow(rows).xmax;
}

interface TransactionStatus {
  xid: string;
  status: "in progress" | "committed" | "aborted" | null;
}

async function readStatuses(pool: Pool, xids: string[]): Promise<TransactionStatus[]> {
  try {
    const { rows } = await pool.query<TransactionStatus>(
      "SELECT xid, pg_xact_status(xid::xid8) AS status FROM unnest($1::text[]) AS xid",
      [xids],
    );
    return rows;
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === INVALID_PARAMETER_VALUE) {
      // "transaction ID ... is in the future": this server never started that transaction.
      throw new HistoryChangedError(error.message, { cause: error });
    }
    throw error;
  }
}

export interface VersionedWrite {
  productId: string;
  version: string;
  document: ProductDocument;
}

/**
 * Rule 2 for known ids: takes one version, then reads. Returns exactly one write per distinct
 * id, in no particular order; a product that does not exist becomes a tombstone.
 */
export async function prepareWrites(
  pool: Pool,
  productIds: Iterable<string>,
): Promise<VersionedWrite[]> {
  const ids = [...new Set(productIds)];
  if (ids.length === 0) return [];

  const version = await takeVersion(pool);
  const documents = await readDocuments(pool, ids);
  const deletedAt = new Date().toISOString();
  return ids.map((productId) => ({
    productId,
    version,
    document: documents.get(productId) ?? {
      product_id: productId,
      deleted: true,
      deleted_at: deletedAt,
    },
  }));
}

/**
 * Rule 2 for backfills: takes one version, then reads the next `limit` existing products with an
 * id above `afterId`, in id order. An empty result means there are none left.
 */
export async function prepareNextWrites(
  pool: Pool,
  afterId: string,
  limit: number,
): Promise<VersionedWrite[]> {
  const version = await takeVersion(pool);
  const documents = await queryDocuments(
    pool,
    "SELECT * FROM product WHERE id > $1 ORDER BY id LIMIT $2",
    [afterId, limit],
  );
  return documents.map((document) => ({ productId: document.product_id, version, document }));
}

/** Reads documents without a version, for comparing only. Missing products are left out. */
export async function readDocuments(
  pool: Pool,
  productIds: Iterable<string>,
): Promise<Map<string, LiveDocument>> {
  const ids = [...new Set(productIds)];
  if (ids.length === 0) return new Map();
  const documents = await queryDocuments(
    pool,
    "SELECT * FROM product WHERE id = ANY($1::bigint[])",
    [ids],
  );
  return new Map(documents.map((document) => [document.product_id, document]));
}

/**
 * Must have returned before the read is sent. A higher version then always means a later
 * snapshot, so the highest version is never on older data.
 */
async function takeVersion(pool: Pool): Promise<string> {
  const { rows } = await pool.query<{ version: string }>(
    "SELECT nextval('doc_version_seq') AS version",
  );
  return onlyRow(rows).version;
}

interface DocumentRow {
  id: string;
  title: string;
  description: string;
  price_minor: string;
  status: LiveDocument["status"];
  seller_id: string;
  seller_name: string;
  seller_rating: string;
  category_ids: string[];
  category_names: string[];
}

/**
 * Builds the documents of the products that `selectProducts` returns, in id order. It is one
 * statement, so all parts of a document come from the same snapshot.
 */
async function queryDocuments(
  pool: Pool,
  selectProducts: string,
  values: unknown[],
): Promise<LiveDocument[]> {
  const { rows } = await pool.query<DocumentRow>(
    `SELECT product.id, product.title, product.description, product.price_minor, product.status,
            product.seller_id, seller.name AS seller_name, seller.rating AS seller_rating,
            categories.category_ids, categories.category_names
     FROM (${selectProducts}) AS product
     JOIN seller ON seller.id = product.seller_id
     CROSS JOIN LATERAL (
       SELECT coalesce(array_agg(category.id ORDER BY category.id), '{}') AS category_ids,
              coalesce(array_agg(category.name ORDER BY category.id), '{}') AS category_names
       FROM product_category
       JOIN category ON category.id = product_category.category_id
       WHERE product_category.product_id = product.id
     ) AS categories
     ORDER BY product.id`,
    values,
  );
  return rows.map(({ id, price_minor, seller_rating, ...rest }) => ({
    ...rest,
    product_id: id,
    deleted: false,
    price_minor: Number(price_minor),
    seller_rating: Number(seller_rating),
  }));
}

function onlyRow<T>(rows: T[]): T {
  const [row] = rows;
  if (row === undefined) throw new Error("Expected one row");
  return row;
}
