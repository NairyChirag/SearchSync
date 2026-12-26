/** What happened to one item (spec 6.6). */
export type WriteOutcome =
  | { kind: "written" }
  /** 409: something at least as new is already there. */
  | { kind: "superseded" }
  /** 429, 5xx or an item timeout. */
  | { kind: "retry"; throttled: boolean; reason: string }
  /** 400: this document can never be written as it is. */
  | { kind: "rejected"; reason: string };

interface ItemError {
  type?: string | undefined;
  reason?: string | null | undefined;
  caused_by?: ItemError | undefined;
}

export interface BulkItem {
  status: number;
  error?: ItemError | undefined;
}

export const isIndexMissing = ({ error }: BulkItem): boolean =>
  error?.type === "index_not_found_exception";

/** A closed index answers 400 for every document, but nothing is wrong with the documents. */
export const isIndexClosed = ({ error }: BulkItem): boolean =>
  error?.type === "index_closed_exception";

/**
 * Only a 400 is the document's own fault. Anything unexpected, such as a 403 from a blocked
 * index, is retried: retrying too much is visible and harmless, while parking leaves the
 * document wrong.
 */
export function classifyItem(item: BulkItem): WriteOutcome {
  const { status, error } = item;
  if (status >= 200 && status < 300) return { kind: "written" };
  if (status === 409) return { kind: "superseded" };
  const reason = describe(error) || `status ${status}`;
  if (status === 400) return { kind: "rejected", reason };
  return { kind: "retry", throttled: status === 429, reason };
}

function describe(error: ItemError | undefined): string {
  if (!error) return "";
  const own = [error.type, error.reason].filter(Boolean).join(": ");
  return [own, describe(error.caused_by)].filter(Boolean).join("; caused by ");
}
