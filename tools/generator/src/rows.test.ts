import { expect, test } from "vitest";
import { type Scale, scales } from "./index.ts";
import { categoryRows, linkRows, productCategories, productRows, sellerRows } from "./rows.ts";

const cells = (rows: Iterable<string>) => [...rows].map((row) => row.slice(0, -1).split("\t"));

function categorySizes(scale: Scale, seed: number): number[] {
  const sizes = Array<number>(scale.categories).fill(0);
  for (const ids of productCategories(scale, seed)) {
    expect(ids.length).toBeGreaterThanOrEqual(1);
    expect(ids.length).toBeLessThanOrEqual(4);
    expect(new Set(ids).size).toBe(ids.length);
    for (const id of ids) sizes[id - 1] = (sizes[id - 1] as number) + 1;
  }
  return sizes.sort((a, b) => b - a);
}

test("the same seed gives the same rows and another seed does not", () => {
  for (const rows of [sellerRows, categoryRows, productRows, linkRows]) {
    const first = [...rows(scales.tiny, 1)];
    expect([...rows(scales.tiny, 1)]).toEqual(first);
    expect([...rows(scales.tiny, 2)]).not.toEqual(first);
  }
});

test.each([1, 2, 3, 4, 5])("exactly one tiny category has the largest size (seed %i)", (seed) => {
  const sizes = categorySizes(scales.tiny, seed);
  expect(sizes[0]).toBe(50);
  expect(sizes[1]).toBeLessThan(50);
});

test("small category sizes are heavy-tailed", () => {
  const sizes = categorySizes(scales.small, 1);
  expect(sizes[0]).toBe(2_000);
  expect(sizes[1]).toBeLessThan(2_000);
  expect(sizes[0]).toBeGreaterThan(5 * (sizes[50] as number));
});

test.each([
  { sellers: 1, categories: 1, products: 10, largestCategory: 10 },
  // Exactly enough places, so every category must fill up.
  { sellers: 1, categories: 3, products: 28, largestCategory: 10 },
])("fits $products products into $categories categories", (scale) => {
  expect(categorySizes(scale, 1)[0]).toBe(10);
});

test("rejects a scale that cannot be met", () => {
  const scale = { sellers: 1, categories: 3, products: 29, largestCategory: 10 };
  expect(() => [...productCategories(scale, 1)]).toThrow(/Impossible scale/);
});

test("products have valid, varied text and a skewed choice of seller", () => {
  const rows = cells(productRows(scales.small, 1));
  const perSeller = new Map<string, number>();
  // One assertion for all rows: an expect() per row takes seconds.
  const invalid = rows.filter((row) => {
    const [, sellerId = "", , description = "", price = "", status = ""] = row;
    perSeller.set(sellerId, (perSeller.get(sellerId) ?? 0) + 1);
    return !(
      row.length === 6 &&
      description.length >= 300 &&
      description.length <= 620 &&
      /^\d+99$/.test(price) &&
      ["draft", "active", "archived"].includes(status)
    );
  });
  expect(invalid).toEqual([]);
  expect(rows.filter((row) => row[5] === "active").length).toBeGreaterThan(rows.length * 0.85);
  expect(new Set(rows.map((row) => row[2])).size).toBeGreaterThan(rows.length * 0.99);
  const counts = [...perSeller.values()].sort((a, b) => b - a);
  expect(counts[0]).toBeGreaterThan(10 * (counts[100] as number));
});

test("categories form a tree with unique names and parents listed first", () => {
  const rows = cells(categoryRows(scales.full, 1));
  expect(new Set(rows.map((row) => row[1])).size).toBe(scales.full.categories);
  for (const [id, , parent] of rows) {
    if (parent !== "\\N") expect(Number(parent)).toBeLessThan(Number(id));
  }
});

test("ratings run from 0.0 to 5.0 with one decimal", () => {
  const ratings = cells(sellerRows(scales.full, 1)).map(([, , rating = ""]) => rating);
  expect(ratings).toHaveLength(scales.full.sellers);
  expect(ratings.filter((rating) => !/^([0-4]\.\d|5\.0)$/.test(rating))).toEqual([]);
});
