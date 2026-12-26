import {
  bigintString,
  cdcTopic,
  DIRTY_BULK,
  DIRTY_LIVE,
  type DirtyMessage,
  dirtyMessage,
  dirtyMessageKey,
  liveDocument,
  productDocument,
  type TableName,
  tableNames,
  tombstoneDocument,
  topics,
} from "@searchsync/contracts";
import * as fc from "fast-check";
import { describe, expect, test } from "vitest";
import productsIndex from "../packages/contracts/opensearch/products_v1.json" with { type: "json" };

const MAX_BIGINT = 2n ** 63n - 1n;
const id = fc.bigInt({ min: 0n, max: MAX_BIGINT }).map(String);
const timestampMs = fc.nat({ max: Number.MAX_SAFE_INTEGER });

const primaryKey: Record<TableName, fc.Arbitrary<Record<string, string>>> = {
  seller: fc.record({ id }),
  category: fc.record({ id }),
  product: fc.record({ id }),
  product_category: fc.record({ product_id: id, category_id: id }),
};

const change = fc.constantFrom(...tableNames).chain((table) =>
  fc.record({
    kind: fc.constant("change" as const),
    table: fc.constant(table),
    key: primaryKey[table],
    op: fc.constantFrom("insert" as const, "update" as const, "delete" as const),
    rowVersion: fc.option(id),
    txId: id,
    committedAtMs: timestampMs,
  }),
);
const repair = fc.record({
  kind: fc.constant("repair" as const),
  source: fc.constantFrom("reconciler" as const, "unpark" as const),
});
const anyDirtyMessage: fc.Arbitrary<DirtyMessage> = fc.record({
  v: fc.constant(1 as const),
  productId: id,
  cause: fc.oneof(change, repair),
  emittedAtMs: timestampMs,
});

const changeMessage = {
  v: 1,
  productId: "42",
  cause: {
    kind: "change",
    table: "product",
    key: { id: "42" },
    op: "update",
    rowVersion: "7",
    txId: "900",
    committedAtMs: 1_700_000_000_000,
  },
  emittedAtMs: 1_700_000_000_050,
};

const live = {
  product_id: "42",
  deleted: false,
  title: "Hammer",
  description: "",
  price_minor: 1999,
  status: "active",
  seller_id: "1",
  seller_name: "Acme",
  seller_rating: 4.5,
  category_ids: ["1", "2"],
  category_names: ["Tools", "Garden"],
};
const tombstone = { product_id: "42", deleted: true, deleted_at: "2026-01-02T03:04:05.678Z" };

const malformedIds = [
  ["a JSON number", 42],
  ["null", null],
  ["an empty string", ""],
  ["a negative number", "-1"],
  ["a leading zero", "042"],
  ["a fraction", "4.2"],
  ["an exponent", "4e2"],
  ["surrounding space", " 42"],
  ["a trailing newline", "42\n"],
  ["more digits than a bigint has", "10000000000000000000"],
] as const;

describe("dirty messages", () => {
  test("survive a trip through JSON unchanged", () => {
    fc.assert(
      fc.property(anyDirtyMessage, (message) => {
        expect(dirtyMessage.parse(JSON.parse(JSON.stringify(message)))).toEqual(message);
      }),
    );
  });

  test("are keyed by product, so one product always goes to one partition", () => {
    fc.assert(
      fc.property(anyDirtyMessage, (message) => {
        expect(dirtyMessageKey(message)).toBe(message.productId);
      }),
    );
  });

  test("the example used for the rejections below is valid", () => {
    expect(dirtyMessage.safeParse(changeMessage).success).toBe(true);
  });

  test.each(malformedIds)("reject a product id that is %s", (_, productId) => {
    expect(dirtyMessage.safeParse({ ...changeMessage, productId }).success).toBe(false);
  });

  test.each(malformedIds)("reject a changed row whose key is %s", (_, key) => {
    const cause = { ...changeMessage.cause, key: { id: key } };
    expect(dirtyMessage.safeParse({ ...changeMessage, cause }).success).toBe(false);
  });

  test.each([
    ["an unknown table", { table: "orders" }],
    ["a table with its schema", { table: "public.product" }],
    ["an unknown operation", { op: "truncate" }],
    ["an unknown kind", { kind: "guess" }],
    ["no row version field at all", { rowVersion: undefined }],
  ])("reject a cause with %s", (_, wrong) => {
    const cause = { ...changeMessage.cause, ...wrong };
    expect(dirtyMessage.safeParse({ ...changeMessage, cause }).success).toBe(false);
  });

  test("reject a version of the format that this code does not know", () => {
    expect(dirtyMessage.safeParse({ ...changeMessage, v: 2 }).success).toBe(false);
  });
});

describe("product documents", () => {
  test.each([
    ["live document", live],
    ["live document without categories", { ...live, category_ids: [], category_names: [] }],
    ["tombstone", tombstone],
  ])("accept a valid %s", (_, document) => {
    expect(productDocument.parse(document)).toEqual(document);
  });

  test.each([
    ["a field the index does not have", { ...live, colour: "red" }],
    ["a missing seller name", { ...live, seller_name: undefined }],
    ["an unknown status", { ...live, status: "sold" }],
    ["a negative price", { ...live, price_minor: -1 }],
    ["a fractional price", { ...live, price_minor: 19.99 }],
    ["a numeric product id", { ...live, product_id: 42 }],
    ["a malformed category id", { ...live, category_ids: ["1", "two"] }],
    ["no deleted flag", { ...live, deleted: undefined }],
    ["live fields on a tombstone", { ...tombstone, title: "Hammer" }],
    ["a deletion time on a live document", { ...live, deleted_at: tombstone.deleted_at }],
    ["a tombstone without a deletion time", { ...tombstone, deleted_at: undefined }],
    ["a deletion time that is not a timestamp", { ...tombstone, deleted_at: "yesterday" }],
  ])("reject %s", (_, document) => {
    expect(productDocument.safeParse(document).success).toBe(false);
  });
});

describe("the OpenSearch mapping", () => {
  test("rejects unknown fields", () => {
    expect(productsIndex.mappings.dynamic).toBe("strict");
  });

  test("has exactly the fields that live documents and tombstones use", () => {
    const documentFields = new Set([
      ...Object.keys(liveDocument.shape),
      ...Object.keys(tombstoneDocument.shape),
    ]);
    expect(Object.keys(productsIndex.mappings.properties).sort()).toEqual(
      [...documentFields].sort(),
    );
  });
});

describe("topics", () => {
  const retentionOf = (name: string): number => {
    const topic = topics.find((candidate) => candidate.name === name);
    if (!topic) throw new Error(`no topic named ${name}`);
    return topic.retentionMs;
  };

  test("have unique names", () => {
    const names = topics.map(({ name }) => name);
    expect(new Set(names).size).toBe(names.length);
  });

  test.each(tableNames)("include one for changes to %s", (table) => {
    expect(topics.map(({ name }) => name)).toContain(cdcTopic(table));
  });

  test.each([DIRTY_LIVE, DIRTY_BULK])("keep %s at least as long as any CDC topic", (dirtyTopic) => {
    const longestCdcRetention = Math.max(
      ...tableNames.map((table) => retentionOf(cdcTopic(table))),
    );
    expect(retentionOf(dirtyTopic)).toBeGreaterThanOrEqual(longestCdcRetention);
  });
});

describe("limits found in review", () => {
  test("accepts the largest Postgres bigint and nothing above it", () => {
    expect(bigintString.safeParse("9223372036854775807").success).toBe(true);
    expect(bigintString.safeParse("9223372036854775808").success).toBe(false);
  });

  test("rejects a document whose category ids and names differ in length", () => {
    const doc = {
      product_id: "1",
      deleted: false,
      title: "t",
      description: "d",
      price_minor: 1,
      status: "active",
      seller_id: "1",
      seller_name: "s",
      seller_rating: 4.5,
      category_ids: ["1"],
      category_names: ["a"],
    };
    expect(productDocument.safeParse(doc).success).toBe(true);
    expect(productDocument.safeParse({ ...doc, category_names: [] }).success).toBe(false);
  });
});
