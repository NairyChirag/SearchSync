import { expect, test } from "vitest";
import { findPositionProblem, type Position } from "./slot.ts";

const healthy: Position = { stored: 150n, slotCreated: 100n, current: 200n, delivering: true };

test("accepts a position between the slot's creation and now", () => {
  expect(findPositionProblem(healthy, "none")).toBeUndefined();
});

test("accepts a first start, and one that stopped before the first position was stored", () => {
  const first = { ...healthy, stored: undefined, delivering: false };
  expect(findPositionProblem(first, "create")).toBeUndefined();
  expect(findPositionProblem(first, "none")).toBeUndefined();
});

test("notices that Kafka lost the position", () => {
  expect(findPositionProblem({ ...healthy, stored: undefined }, "none")).toMatch(
    /lost its position/,
  );
});

test("notices that Postgres was replaced or restored", () => {
  expect(findPositionProblem({ ...healthy, stored: 201n }, "none")).toMatch(/ahead of Postgres/);
});

test("notices a position that belongs to an earlier slot", () => {
  expect(findPositionProblem({ ...healthy, stored: 99n }, "none")).toMatch(/before the slot/);
  expect(findPositionProblem(healthy, "create")).toMatch(/before the slot/);
});
