import { expect, test } from "vitest";
import type { Change, ChangeCause } from "./change.ts";
import { planBatch } from "./plan.ts";

const cause = (rowVersion: string): ChangeCause => ({
  kind: "change",
  table: "product",
  key: { id: "1" },
  op: "update",
  rowVersion,
  txId: "5",
  committedAtMs: 0,
});

test("keeps each product and shared row once, with the latest cause", () => {
  const seller = { table: "seller", id: "1" } as const;
  const category = { table: "category", id: "1" } as const;
  const changes: Change[] = [
    { cause: cause("1"), productIds: ["1", "2"] },
    { cause: cause("2"), productIds: [], sharedRow: seller },
    { cause: cause("3"), productIds: ["1"] },
    { cause: cause("4"), productIds: [], sharedRow: category },
    { cause: cause("5"), productIds: [], sharedRow: seller },
    { cause: cause("6"), productIds: [] },
  ];

  const { products, expansions } = planBatch(changes);
  expect([...products]).toEqual([
    ["1", cause("3")],
    ["2", cause("1")],
  ]);
  expect(expansions).toEqual([
    { sharedRow: seller, cause: cause("5") },
    { sharedRow: category, cause: cause("4") },
  ]);
});
