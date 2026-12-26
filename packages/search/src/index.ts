import type { Client } from "@opensearch-project/opensearch";
import type { VersionedWrite } from "@searchsync/versioning";

export function createSearchClient(_url: string): Client {
  throw new Error("not implemented");
}

/** The cluster cannot be reached, or failed the request as a whole. Pause; never park. */
export class SearchUnavailableError extends Error {
  override name = "SearchUnavailableError";
}

/** The target index does not exist. Stop and alert; retrying cannot help. */
export class IndexMissingError extends Error {
  override name = "IndexMissingError";
}

/** What happened to one item (spec 6.6). */
export type WriteOutcome =
  | { kind: "written" }
  /** 409: something at least as new is already there. */
  | { kind: "superseded" }
  /** 429, 5xx or an item timeout. */
  | { kind: "retry"; throttled: boolean; reason: string }
  /** 400: this document can never be written as it is. */
  | { kind: "rejected"; reason: string };

/**
 * Sends one bulk request with external versions to a concrete index, never an alias.
 * Outcomes are in the same order as `writes`. Does not retry.
 * Rejects with SearchUnavailableError or IndexMissingError.
 */
export async function bulkWrite(
  _client: Client,
  _index: string,
  _writes: readonly VersionedWrite[],
): Promise<WriteOutcome[]> {
  throw new Error("not implemented");
}

/** Creates an index with the products_v1 mapping. Rejects if it exists. */
export async function createProductIndex(_client: Client, _index: string): Promise<void> {
  throw new Error("not implemented");
}

/** Points the search alias at one index in a single atomic call. The alias hides tombstones. */
export async function pointAliasAt(_client: Client, _index: string): Promise<void> {
  throw new Error("not implemented");
}
