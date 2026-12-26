import { expect, test } from "vitest";
import { PressureLimit } from "./pressure.ts";

const healthy = (at: number) => ({ startedAt: at, endedAt: at + 10, throttled: false });
const throttled = (at: number) => ({ startedAt: at, endedAt: at + 10, throttled: true });

function raisedTo(limit: number): PressureLimit {
  const pressure = new PressureLimit(limit, 1_000);
  while (pressure.limit < limit) pressure.record(healthy(0));
  return pressure;
}

test("starts at one and rises by one per healthy round, up to the maximum", () => {
  const pressure = new PressureLimit(3, 1_000);
  const limits = [pressure.limit];
  for (let i = 0; i < 6; i += 1) {
    pressure.record(healthy(i));
    limits.push(pressure.limit);
  }
  expect(limits).toEqual([1, 2, 2, 3, 3, 3, 3]);
});

test("halves when throttled or slow, but never goes below one", () => {
  const pressure = raisedTo(8);
  pressure.record(throttled(100));
  expect(pressure.limit).toBe(4);
  pressure.record({ startedAt: 200, endedAt: 1_201, throttled: false });
  expect(pressure.limit).toBe(2);
  pressure.record(throttled(2_000));
  pressure.record(throttled(3_000));
  expect(pressure.limit).toBe(1);
});

test("lowers only once for requests that were in flight together", () => {
  const pressure = raisedTo(8);
  for (let i = 0; i < 4; i += 1) pressure.record(throttled(100 + i));
  expect(pressure.limit).toBe(4);
});
