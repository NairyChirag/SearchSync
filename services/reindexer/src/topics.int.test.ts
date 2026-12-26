import { afterAll, beforeAll, expect, test } from "vitest";
import { startRedpanda, type TestRedpanda } from "../testing/redpanda.ts";
import { connectTopics, type DirtyTopics, lagOf } from "./topics.ts";

let redpanda: TestRedpanda;
let topics: DirtyTopics;

beforeAll(async () => {
  redpanda = await startRedpanda();
  topics = await connectTopics(redpanda.brokers, () => {});
});

afterAll(async () => {
  await topics?.close();
  await redpanda?.stop();
});

test("reads and sets the position of a group that nothing uses yet", async () => {
  await expect(topics.endOffsets()).rejects.toThrow(/dirty.live. Does it exist/);
  await redpanda.createDirtyTopics();
  await redpanda.markDirty("dirty.live", ["1", "2", "3", "4", "5"]);

  const group = "indexer.test";
  expect(lagOf(await topics.progress(group))).toBe(5);
  const offsets = await topics.endOffsets();
  await topics.commit(group, offsets);
  await redpanda.markDirty("dirty.bulk", ["6"]);

  const progress = await topics.progress(group);
  expect(lagOf(progress)).toBe(1);
  for (const { topic, partition, committed } of progress) {
    expect(String(committed)).toBe(offsets[topic]?.[partition]);
  }
  expect(await topics.memberCount(group)).toBe(0);

  await topics.deleteGroup(group);
  await topics.deleteGroup(group);
  expect(lagOf(await topics.progress(group))).toBe(6);
});
