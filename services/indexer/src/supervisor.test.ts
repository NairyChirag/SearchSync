import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, expect, test, vi } from "vitest";
import { collectLogs } from "../../../packages/kafka/testing/logs.ts";
import { superviseIndexes } from "./supervisor.ts";

const stops: AbortController[] = [];
afterEach(() => {
  for (const stop of stops.splice(0)) stop.abort();
});

/** A supervisor of fake indexers, which take a moment to stop. */
function setup() {
  const list: { active: string[] | Error } = { active: ["v1"] };
  const running = new Set<string>();
  const starts: string[] = [];
  const failures = new Map<string, (error: Error) => void>();
  const stop = new AbortController();
  stops.push(stop);
  const { entries, log } = collectLogs();
  const done = superviseIndexes({
    readActive: async () => {
      if (list.active instanceof Error) throw list.active;
      return list.active;
    },
    runIndex: async (index, signal) => {
      starts.push(index);
      running.add(index);
      const failed = new Promise<void>((_, reject) => failures.set(index, reject));
      const stopped = new Promise((resolve) => signal.addEventListener("abort", resolve));
      try {
        await Promise.race([failed, stopped]);
        await sleep(20);
      } finally {
        running.delete(index);
      }
    },
    log,
    signal: stop.signal,
    intervalMs: 5,
  });
  done.catch(() => {});
  const expectRunning = (...indexes: string[]) =>
    vi.waitFor(() => expect([...running].sort()).toEqual(indexes), { interval: 1 });
  return { list, running, starts, failures, stop, done, logs: entries, expectRunning };
}

test("starts and stops indexers as the list changes", async () => {
  const { list, starts, expectRunning } = setup();
  await expectRunning("v1");
  list.active = ["v1", "v2"];
  await expectRunning("v1", "v2");
  list.active = ["v2"];
  await expectRunning("v2");
  expect(starts).toEqual(["v1", "v2"]);
});

test("does not run an index twice when it comes back while still stopping", async () => {
  const { list, running, starts, expectRunning, logs } = setup();
  await expectRunning("v1");
  list.active = [];
  await vi.waitFor(() => expect(logs.at(-1)?.message).toContain("Stopping"), { interval: 1 });
  expect(running.has("v1")).toBe(true);
  list.active = ["v1"];
  await vi.waitFor(() => expect(starts).toEqual(["v1", "v1"]), { interval: 1 });
  await expectRunning("v1");
});

test("keeps everything running while the list cannot be read", async () => {
  const { list, starts, expectRunning, logs } = setup();
  await expectRunning("v1");
  list.active = new Error("connection lost");
  await vi.waitFor(() =>
    expect(logs.filter(({ level }) => level === "warn").length > 2).toBe(true),
  );
  await expectRunning("v1");
  expect(starts).toEqual(["v1"]);
});

test("stops the others and rejects when an active index fails", async () => {
  const { list, running, failures, done, expectRunning } = setup();
  list.active = ["v1", "v2"];
  await expectRunning("v1", "v2");
  failures.get("v2")?.(new Error("index v2 is missing"));
  await expect(done).rejects.toThrow("index v2 is missing");
  expect(running.size).toBe(0);
});

test("ignores the failure of an index that was just retired", async () => {
  const { list, failures, expectRunning, logs } = setup();
  list.active = ["v1", "v2"];
  await expectRunning("v1", "v2");
  list.active = ["v2"];
  failures.get("v1")?.(new Error("index v1 is missing"));
  await vi.waitFor(() => expect(logs.map(({ message }) => message).join()).toContain("retired"));
  await expectRunning("v2");
});

test("waits for every indexer when it is stopped", async () => {
  const { running, stop, done, expectRunning } = setup();
  await expectRunning("v1");
  stop.abort();
  await done;
  expect(running.size).toBe(0);
});
