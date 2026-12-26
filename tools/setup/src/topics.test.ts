import { expect, test } from "vitest";
import { topicDifferences } from "./topics.ts";

const expected = { name: "dirty.live", partitions: 12, retentionMs: 1_000 };

test("a matching topic has no differences", () => {
  expect(topicDifferences(expected, { partitions: 12, retentionMs: 1_000 })).toEqual([]);
});

test("reports every difference, with the topic's name", () => {
  expect(topicDifferences(expected, { partitions: 6, retentionMs: 500 })).toEqual([
    "dirty.live has 6 partitions, expected 12",
    "dirty.live keeps messages for 500 ms, expected 1000 ms",
  ]);
});

test("a retention that could not be read is a difference", () => {
  expect(topicDifferences(expected, { partitions: 12, retentionMs: Number.NaN })).toHaveLength(1);
});
