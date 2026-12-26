import { setTimeout as sleep } from "node:timers/promises";
import type { Message } from "@confluentinc/kafka-javascript";
import { afterEach, expect, test, vi } from "vitest";
import { collectLogs, type LogEntry } from "../testing/logs.ts";
import { useRedpanda } from "../testing/redpanda.ts";
import { type ConsumerTuning, consumeBatches } from "./consumer.ts";

const redpanda = useRedpanda();

/** The poll interval may not be shorter than the session, and Redpanda refuses less than 6 s. */
const SHORT_LIMITS = { "session.timeout.ms": 6_000, "max.poll.interval.ms": 6_000 };
const waiting = { timeout: 30_000, interval: 50 };

let running: { stop: AbortController; done: Promise<void> }[] = [];

afterEach(async () => {
  for (const { stop } of running) stop.abort();
  await Promise.allSettled(running.map(({ done }) => done));
  running = [];
});

function startConsumer(
  topic: string,
  handle: (values: string[]) => Promise<void>,
  tuning: ConsumerTuning = {},
) {
  const { entries, log } = collectLogs();
  const stop = new AbortController();
  const done = consumeBatches(
    {
      brokers: redpanda.brokers,
      groupId: groupOf(topic),
      topics: [topic],
      log,
      signal: stop.signal,
      tuning: { pauseAfterMs: 300, client: SHORT_LIMITS, ...tuning },
    },
    (messages) => handle(messages.map(textOf)),
  );
  done.catch(() => {});
  const consumer = { stop, done, logs: entries };
  running.push(consumer);
  return consumer;
}

const groupOf = (topic: string): string => `group-of-${topic}`;
const lagOf = (topic: string) => redpanda.lag(groupOf(topic), [topic]);
const textOf = (message: Message): string => String(message.value);
const byNumber = (a: string, b: string): number => Number(a) - Number(b);
const numbered = (from: number, to: number): string[] =>
  Array.from({ length: to - from }, (_, index) => String(from + index));
const send = (topic: string, values: string[]) =>
  redpanda.send(
    topic,
    values.map((value) => ({ key: value, value })),
  );
const rebalances = (logs: LogEntry[]): string[] =>
  logs.map(({ message }) => message).filter((message) => message.startsWith("Partitions"));

test("one batch mixes partitions and respects the maximum size", async () => {
  await redpanda.createTopic("mixed", 6);
  await send("mixed", numbered(0, 250));
  const batches: string[][] = [];
  startConsumer("mixed", async (values) => void batches.push(values), {
    maxMessages: 100,
    lingerMs: 1_000,
  });

  await vi.waitFor(() => expect(batches.flat()).toHaveLength(250), waiting);
  expect(batches.map((batch) => batch.length)).toEqual([100, 100, 50]);
});

test("a batch that outlasts the poll interval keeps its membership and loses nothing", async () => {
  await redpanda.createTopic("slow", 3);
  await send("slow", numbered(0, 50));
  const handled: string[] = [];
  const started = Promise.withResolvers<void>();
  const outage = Promise.withResolvers<void>();
  const { logs } = startConsumer("slow", async (values) => {
    started.resolve();
    await outage.promise;
    handled.push(...values);
  });
  await started.promise;

  // Well past the 6 s after which a consumer that does not poll is expelled.
  await sleep(10_000);
  await send("slow", numbered(50, 100));
  await sleep(5_000);
  expect(handled).toEqual([]);
  expect(await lagOf("slow")).toBe(100);

  outage.resolve();
  await vi.waitFor(async () => expect(await lagOf("slow")).toBe(0), waiting);
  expect(handled.toSorted(byNumber)).toEqual(numbered(0, 100));
  expect(rebalances(logs)).toEqual(["Partitions assigned"]);
});

test("stopping finishes and commits the batch in progress", async () => {
  await redpanda.createTopic("stopped", 3);
  await send("stopped", numbered(0, 20));
  const handled: string[] = [];
  const started = Promise.withResolvers<void>();
  const first = startConsumer("stopped", async (values) => {
    started.resolve();
    await sleep(500);
    handled.push(...values);
  });
  await started.promise;
  first.stop.abort();
  await first.done;
  expect(handled.length).toBeGreaterThan(0);
  expect(await lagOf("stopped")).toBe(20 - handled.length);

  await send("stopped", numbered(20, 40));
  startConsumer("stopped", async (values) => void handled.push(...values));
  await vi.waitFor(() => expect(handled.toSorted(byNumber)).toEqual(numbered(0, 40)), waiting);
});

test("a failed batch ends the consumer without a commit, and is delivered again", async () => {
  await redpanda.createTopic("failed", 1);
  await send("failed", ["a", "b"]);
  const first = startConsumer("failed", async () => {
    throw new Error("cannot go on");
  });
  await expect(first.done).rejects.toThrow("cannot go on");
  expect(await lagOf("failed")).toBe(2);

  const handled: string[] = [];
  startConsumer("failed", async (values) => void handled.push(...values));
  await vi.waitFor(() => expect(handled).toEqual(["a", "b"]), waiting);
});

test("a consumer that joins during a slow batch gets work, and no message is lost", async () => {
  await redpanda.createTopic("shared", 4);
  await send("shared", numbered(0, 100));
  const byFirst: string[] = [];
  const bySecond: string[] = [];
  const started = Promise.withResolvers<void>();
  const outage = Promise.withResolvers<void>();
  startConsumer(
    "shared",
    async (values) => {
      started.resolve();
      await outage.promise;
      byFirst.push(...values);
    },
    { maxMessages: 10 },
  );
  await started.promise;
  startConsumer("shared", async (values) => void bySecond.push(...values));

  await vi.waitFor(() => expect(bySecond.length).toBeGreaterThan(0), waiting);
  expect(byFirst).toEqual([]);
  outage.resolve();
  await vi.waitFor(async () => expect(await lagOf("shared")).toBe(0), waiting);
  const handled = new Set([...byFirst, ...bySecond]);
  expect([...handled].toSorted(byNumber)).toEqual(numbered(0, 100));
});
