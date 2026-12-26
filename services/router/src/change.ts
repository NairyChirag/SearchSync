import { type changeCause, type TableName, tableName } from "@searchsync/contracts";
import { z } from "zod";

export type ChangeCause = z.infer<typeof changeCause>;

/** Many products can depend on one of these rows, so their ids are looked up later, in pages. */
export interface SharedRow {
  table: "seller" | "category";
  id: string;
}

export interface Change {
  cause: ChangeCause;
  /** The products this change names itself. */
  productIds: string[];
  /** Set when every product that uses this row is affected. */
  sharedRow?: SharedRow;
}

/** z.int() rejects anything a JavaScript number cannot hold exactly, so nothing is rounded. */
const id = z.int().nonnegative().transform(String);

const envelope = z.object({
  op: z.string(),
  before: z.record(z.string(), z.unknown()).nullish(),
  after: z.record(z.string(), z.unknown()).nullish(),
  source: z.object({ table: tableName, txId: id, ts_ms: z.int().nonnegative() }),
});

const operations = { c: "insert", u: "update", d: "delete" } as const;

const keys = {
  seller: z.object({ id }),
  category: z.object({ id }),
  product: z.object({ id }),
  product_category: z.object({ product_id: id, category_id: id }),
} satisfies Record<TableName, z.ZodType>;

/** The columns of shared rows that appear in search documents. */
const visibleColumns = {
  seller: z.object({ name: z.string(), rating: z.union([z.string(), z.number()]) }),
  category: z.object({ name: z.string() }),
};

/** Reads a Debezium event and works out what it affects. Throws if it does not understand it. */
export function readChange(json: string): Change {
  const { op, before, after, source } = envelope.parse(JSON.parse(json));
  if (op === "t") {
    throw new Error(`${source.table} was truncated, which names no products: reindex everything`);
  }
  if (!isOperation(op)) throw new Error(`Unexpected operation "${op}"`);
  const row = op === "d" ? before : after;
  if (!row) throw new Error(`Operation "${op}" without the row`);

  const { table } = source;
  const cause: ChangeCause = {
    kind: "change",
    table,
    key: keys[table].parse(row),
    op: operations[op],
    rowVersion: op === "d" ? null : id.parse(row.row_version),
    txId: source.txId,
    committedAtMs: source.ts_ms,
  };

  if (table === "product" || table === "product_category") {
    // An update has a `before` only if it changed the key, and then it affects both products.
    const rows = before ? [before, row] : [row];
    const idOf = (keyed: unknown) =>
      table === "product"
        ? keys.product.parse(keyed).id
        : keys.product_category.parse(keyed).product_id;
    return { cause, productIds: [...new Set(rows.map(idOf))] };
  }

  // A new row is not used yet, and a row in use cannot be deleted. Links have their own events.
  if (op !== "u" || (before && !hasVisibleChange(table, before, row))) {
    return { cause, productIds: [] };
  }
  return { cause, productIds: [], sharedRow: { table, id: keys[table].parse(row).id } };
}

const isOperation = (op: string): op is keyof typeof operations => Object.hasOwn(operations, op);

function hasVisibleChange(table: SharedRow["table"], before: unknown, after: unknown): boolean {
  const visible = visibleColumns[table];
  return JSON.stringify(visible.parse(before)) !== JSON.stringify(visible.parse(after));
}
