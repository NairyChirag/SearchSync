import { expect, test } from "vitest";
import { estimateDuration, findGap } from "./preflight.ts";

test("estimates with the slower of the expected and the allowed rate", () => {
  expect(estimateDuration(1_000, { expectedRate: 100 })).toEqual({ rate: 100, totalMs: 20_000 });
  expect(estimateDuration(1_000, { expectedRate: 100, maxRate: 10 })).toEqual({
    rate: 10,
    totalMs: 200_000,
  });
});

test("finds messages that the group can no longer read", () => {
  const at = (low: bigint, high: bigint, committed: bigint | null) =>
    findGap([{ topic: "t", partition: "0", low, high, committed }], { t: { "0": "5" } });

  expect(at(0n, 9n, 5n)).toBeUndefined();
  expect(at(5n, 5n, 5n)).toBeUndefined();
  // Later messages may expire once the group has read them.
  expect(at(7n, 9n, 8n)).toBeUndefined();
  expect(at(6n, 9n, 5n)).toMatch(/expired/);
  expect(at(6n, 9n, null)).toMatch(/expired/);
  // The topic was deleted and created again.
  expect(at(0n, 3n, 5n)).toMatch(/shorter/);
});
