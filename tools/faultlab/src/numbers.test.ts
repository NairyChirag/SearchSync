import { expect, test } from "vitest";
import { percentile } from "./numbers.ts";

test("percentiles are values that were really measured", () => {
  const values = Array.from({ length: 100 }, (_, i) => 100 - i);
  expect([0, 0.5, 0.95, 0.99, 1].map((part) => percentile(values, part))).toEqual([
    1, 50, 95, 99, 100,
  ]);
  expect(percentile([7], 0.95)).toBe(7);
  expect(percentile([], 0.5)).toBeNaN();
});
