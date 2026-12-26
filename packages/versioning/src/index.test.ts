import * as fc from "fast-check";
import { describe, expect, test } from "vitest";
import { HistoryChangedError, widenXid } from "./index.ts";

const EPOCH = 2n ** 32n;
const low32 = (full: bigint): string => (full % EPOCH).toString();

describe("widenXid", () => {
  test("recovers any real transaction id less than 2^31 away from xmax", () => {
    const xmax = fc.oneof(
      fc.bigInt({ min: 3n, max: 2n ** 48n }),
      // Close to an epoch boundary, where a plain comparison goes wrong.
      fc
        .tuple(fc.bigInt({ min: 1n, max: 1000n }), fc.bigInt({ min: -5n, max: 5n }))
        .map(([epoch, offset]) => epoch * EPOCH + offset),
    );
    const distance = fc.oneof(
      fc.bigInt({ min: -(2n ** 31n), max: 2n ** 31n - 1n }),
      fc.bigInt({ min: -10n, max: 10n }),
      fc.constantFrom(-(2n ** 31n), 2n ** 31n - 1n),
    );
    fc.assert(
      fc.property(xmax, distance, (xmax, distance) => {
        const full = xmax + distance;
        fc.pre(full >= 3n && full % EPOCH >= 3n);
        expect(widenXid(low32(full), xmax.toString())).toBe(full.toString());
      }),
      { numRuns: 2000 },
    );
  });

  test.each([
    { name: "just before xmax, across a boundary", xid: EPOCH - 1n, xmax: EPOCH + 4n },
    { name: "just after xmax, across a boundary", xid: EPOCH + 3n, xmax: EPOCH - 1n },
    { name: "equal to xmax, because it has only just committed", xid: 800n, xmax: 800n },
    { name: "above xmax", xid: 5n * EPOCH + 900n, xmax: 5n * EPOCH + 800n },
  ])("$name", ({ xid, xmax }) => {
    expect(widenXid(low32(xid), xmax.toString())).toBe(xid.toString());
  });

  test.each(["0", "1", "2", "-5", "4294967296"])("refuses %s, which no transaction has", (xid) => {
    expect(() => widenXid(xid, "1000")).toThrow(RangeError);
  });

  test("reports a changed history for an id from before epoch 0", () => {
    expect(() => widenXid("4294967290", "800")).toThrow(HistoryChangedError);
  });
});
