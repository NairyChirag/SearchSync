import { describe, expect, test } from "vitest";
import { changeEvent, type EventParts } from "../testing/events.ts";
import { readChange } from "./change.ts";

const read = (parts: EventParts) => readChange(changeEvent(parts));

const seller = { id: 7, name: "Ada", rating: "4.5", row_version: 20 };
const category = { id: 3, name: "Lamps", parent_id: null, row_version: 21 };
const link = { product_id: 1, category_id: 3, row_version: 22 };
const product = {
  id: 1,
  seller_id: 7,
  title: "Lamp",
  description: "Bright",
  price_minor: 100,
  status: "active",
  row_version: 23,
};

describe("the cause", () => {
  test("describes the change", () => {
    expect(read({ table: "product_category", op: "c", after: link, txId: 55 }).cause).toEqual({
      kind: "change",
      table: "product_category",
      key: { product_id: "1", category_id: "3" },
      op: "insert",
      rowVersion: "22",
      txId: "55",
      committedAtMs: 1_798_318_765_870,
    });
  });

  test("has no row version for a delete, where Debezium fills in made-up values", () => {
    const before = { ...product, title: "", row_version: 0 };
    expect(read({ table: "product", op: "d", before }).cause).toMatchObject({
      key: { id: "1" },
      op: "delete",
      rowVersion: null,
    });
  });
});

describe("products", () => {
  test.each<EventParts>([
    { table: "product", op: "c", after: product },
    { table: "product", op: "u", after: product },
    { table: "product", op: "d", before: { id: 1 } },
    { table: "product_category", op: "c", after: link },
    { table: "product_category", op: "u", after: link },
    { table: "product_category", op: "d", before: { product_id: 1, category_id: 3 } },
  ])("$table $op affects its product", (parts) => {
    const change = read(parts);
    expect(change.productIds).toEqual(["1"]);
    expect(change.sharedRow).toBeUndefined();
  });

  test("a link that moves to another product affects both", () => {
    const change = read({
      table: "product_category",
      op: "u",
      before: { product_id: 1, category_id: 3 },
      after: { ...link, product_id: 2 },
    });
    expect(change.productIds).toEqual(["1", "2"]);
  });
});

describe("sellers and categories", () => {
  test.each<{ what: string; parts: EventParts }>([
    { what: "name", parts: { table: "seller", op: "u", after: { ...seller, name: "Bo" } } },
    { what: "rating", parts: { table: "seller", op: "u", after: { ...seller, rating: "4.0" } } },
  ])("a new seller $what affects all its products", ({ parts }) => {
    expect(read({ ...parts, before: seller }).sharedRow).toEqual({ table: "seller", id: "7" });
  });

  test("a new category name affects all its products", () => {
    const after = { ...category, name: "Lights" };
    const { sharedRow } = read({ table: "category", op: "u", before: category, after });
    expect(sharedRow).toEqual({ table: "category", id: "3" });
  });

  test("an update without the old row is treated as a visible change", () => {
    const { sharedRow } = read({ table: "category", op: "u", after: category });
    expect(sharedRow).toEqual({ table: "category", id: "3" });
  });

  test.each<{ what: string; parts: EventParts }>([
    {
      what: "a new category parent",
      parts: {
        table: "category",
        op: "u",
        before: category,
        after: { ...category, parent_id: 9, row_version: 30 },
      },
    },
    {
      what: "a seller update that changes nothing",
      parts: { table: "seller", op: "u", before: seller, after: { ...seller, row_version: 30 } },
    },
    { what: "a seller insert", parts: { table: "seller", op: "c", after: seller } },
    { what: "a seller delete", parts: { table: "seller", op: "d", before: seller } },
    { what: "a category insert", parts: { table: "category", op: "c", after: category } },
    { what: "a category delete", parts: { table: "category", op: "d", before: category } },
  ])("$what affects nothing", ({ parts }) => {
    const change = read(parts);
    expect(change.productIds).toEqual([]);
    expect(change.sharedRow).toBeUndefined();
  });
});

describe("events it must not accept", () => {
  test("a truncate", () => {
    expect(() => read({ table: "product", op: "t" })).toThrow("product was truncated");
  });

  test("a snapshot row", () => {
    expect(() => read({ table: "product", op: "r", after: product })).toThrow('operation "r"');
  });

  test("an id that a JavaScript number cannot hold", () => {
    const json = changeEvent({ table: "product", op: "c", after: product });
    expect(() => readChange(json.replace('"id":1', '"id":9007199254740993'))).toThrow();
  });

  test("a missing row, a missing column, an unknown table and broken JSON", () => {
    expect(() => read({ table: "product", op: "c" })).toThrow("without the row");
    const { rating: _, ...withoutRating } = seller;
    expect(() =>
      read({ table: "seller", op: "u", before: withoutRating, after: withoutRating }),
    ).toThrow();
    const json = changeEvent({ table: "product", op: "c", after: product });
    expect(() => readChange(json.replace('"table":"product"', '"table":"order"'))).toThrow();
    expect(() => readChange("{")).toThrow();
  });
});
