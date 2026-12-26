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

/** Widens a 32-bit transaction id by its signed 32-bit distance from the snapshot's xmax. */
export function widenXid(_xid32: string, _snapshotXmax: string): string {
  throw new Error("not implemented");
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
  _pool: Pool,
  _xids: Iterable<string>,
  _options?: WaitOptions,
): Promise<void> {
  throw new Error("not implemented");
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
  _pool: Pool,
  _productIds: Iterable<string>,
): Promise<VersionedWrite[]> {
  throw new Error("not implemented");
}

/**
 * Rule 2 for backfills: takes one version, then reads the next `limit` existing products with an
 * id above `afterId`, in id order. An empty result means there are none left.
 */
export async function prepareNextWrites(
  _pool: Pool,
  _afterId: string,
  _limit: number,
): Promise<VersionedWrite[]> {
  throw new Error("not implemented");
}

/** Reads documents without a version, for comparing only. Missing products are left out. */
export async function readDocuments(
  _pool: Pool,
  _productIds: Iterable<string>,
): Promise<Map<string, LiveDocument>> {
  throw new Error("not implemented");
}
