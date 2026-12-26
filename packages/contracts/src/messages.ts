import { z } from "zod";
import { bigintString } from "./ids.ts";
import { tableName } from "./tables.ts";

/** A row change is why the product is dirty. Used for tracing, never as document data. */
export const changeCause = z.object({
  kind: z.literal("change"),
  table: tableName,
  key: z.record(z.string(), bigintString),
  op: z.enum(["insert", "update", "delete"]),
  /** Null when the change event does not carry one, as for most deletes. */
  rowVersion: bigintString.nullable(),
  /** As Debezium reports it: the low 32 bits of the top-level transaction id. */
  txId: bigintString,
  committedAtMs: z.number().int().nonnegative(),
});

/** Something other than a row change asked for a re-read. */
export const repairCause = z.object({
  kind: z.literal("repair"),
  source: z.enum(["reconciler", "unpark"]),
});

/**
 * "This product may have changed; re-read it" (spec 6.2). Carries no document data.
 *
 * Invariant (spec 6.3, rule 1): the causing change was already visible on the primary when this
 * was published. Consumers rely on that and do no visibility check of their own.
 */
export const dirtyMessage = z.object({
  v: z.literal(1),
  productId: bigintString,
  cause: z.discriminatedUnion("kind", [changeCause, repairCause]),
  emittedAtMs: z.number().int().nonnegative(),
});
export type DirtyMessage = z.infer<typeof dirtyMessage>;

/** Same product, same partition: batches then collapse repeated changes. */
export const dirtyMessageKey = (message: DirtyMessage): string => message.productId;
