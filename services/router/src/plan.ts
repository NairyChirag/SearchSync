import type { Change, ChangeCause, SharedRow } from "./change.ts";

export interface Expansion {
  sharedRow: SharedRow;
  cause: ChangeCause;
}

/** What a batch affects, with repeats removed. The latest cause wins. */
export interface Plan {
  products: Map<string, ChangeCause>;
  expansions: Expansion[];
}

export function planBatch(changes: readonly Change[]): Plan {
  const products = new Map<string, ChangeCause>();
  const expansions = new Map<string, Expansion>();
  for (const { cause, productIds, sharedRow } of changes) {
    for (const productId of productIds) products.set(productId, cause);
    if (sharedRow) expansions.set(`${sharedRow.table}/${sharedRow.id}`, { sharedRow, cause });
  }
  return { products, expansions: [...expansions.values()] };
}
