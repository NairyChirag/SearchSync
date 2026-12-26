import { expect, test } from "vitest";
import { type Lane, LaneLimiter } from "./lanes.ts";

/** Starts work that ends only when told to. */
function start(limiter: LaneLimiter, lane: Lane) {
  const work = { started: false, finish: () => {} };
  const done = limiter.run(lane, () => {
    work.started = true;
    return new Promise<void>((resolve) => {
      work.finish = resolve;
    });
  });
  return { work, done };
}
const settle = () => new Promise((resolve) => setImmediate(resolve));

test("bulk work never takes the last place", async () => {
  const limiter = new LaneLimiter({ min: 3 });
  const bulk = [1, 2, 3, 4].map(() => start(limiter, "bulk"));
  const live = start(limiter, "live");
  await settle();
  expect(bulk.map(({ work }) => work.started)).toEqual([true, true, false, false]);
  expect(live.work.started).toBe(true);
});

test("a live request starts even while bulk work fills a limit that just dropped", async () => {
  const limiter = new LaneLimiter({ min: 2, max: 8 });
  while (limiter.limit < 8) limiter.succeeded();
  for (let i = 0; i < 7; i++) start(limiter, "bulk");
  limiter.throttled();
  limiter.throttled(Date.now() + 2_000);
  expect(limiter.limit).toBe(2);
  const live = start(limiter, "live");
  await settle();
  expect(live.work.started).toBe(true);
});

test("waiting work starts when a place is free, live first", async () => {
  const limiter = new LaneLimiter({ min: 2 });
  const running = [start(limiter, "live"), start(limiter, "live")];
  const bulk = start(limiter, "bulk");
  const live = start(limiter, "live");
  await settle();
  expect([bulk.work.started, live.work.started]).toEqual([false, false]);
  running[0]?.work.finish();
  await settle();
  expect([bulk.work.started, live.work.started]).toEqual([false, true]);
  running[1]?.work.finish();
  await settle();
  expect(bulk.work.started).toBe(true);
});

test("a failure frees its place", async () => {
  const limiter = new LaneLimiter({ min: 2 });
  await expect(limiter.run("bulk", () => Promise.reject(new Error("no")))).rejects.toThrow("no");
  await expect(limiter.run("bulk", async () => "yes")).resolves.toBe("yes");
});

test("the limit rises slowly, halves once per slowdown, and stays within its bounds", () => {
  const limiter = new LaneLimiter({ min: 2, max: 8 });
  limiter.succeeded();
  expect(limiter.limit).toBe(2);
  for (let i = 0; i < 100; i++) limiter.succeeded();
  expect(limiter.limit).toBe(8);
  limiter.throttled(10_000);
  limiter.throttled(10_500);
  expect(limiter.limit).toBe(4);
  for (const now of [12_000, 14_000, 16_000]) limiter.throttled(now);
  expect(limiter.limit).toBe(2);
});
