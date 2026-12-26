import { describe, expect, test } from "vitest";
import { classifyItem } from "./outcome.ts";

const failure = (status: number, type = "some_exception") => ({
  status,
  error: { type, reason: "why" },
});

describe("classifyItem", () => {
  test.each([200, 201])("%i is written", (status) => {
    expect(classifyItem({ status })).toEqual({ kind: "written" });
  });

  test("409 is superseded", () => {
    expect(classifyItem(failure(409, "version_conflict_engine_exception"))).toEqual({
      kind: "superseded",
    });
  });

  test("429 is retried and asks callers to slow down", () => {
    expect(classifyItem(failure(429))).toEqual({
      kind: "retry",
      throttled: true,
      reason: "some_exception: why",
    });
  });

  test.each([500, 502, 503, 504])("%i is retried", (status) => {
    expect(classifyItem(failure(status))).toMatchObject({ kind: "retry", throttled: false });
  });

  test.each([401, 403, 404, 408, 413])("%i is not the document's fault, so retried", (status) => {
    expect(classifyItem(failure(status))).toMatchObject({ kind: "retry", throttled: false });
  });

  test("400 is rejected with the whole chain of causes", () => {
    const error = {
      type: "mapper_parsing_exception",
      reason: "failed to parse",
      caused_by: { type: "illegal_argument_exception", reason: "too long" },
    };
    expect(classifyItem({ status: 400, error })).toEqual({
      kind: "rejected",
      reason:
        "mapper_parsing_exception: failed to parse; caused by illegal_argument_exception: too long",
    });
  });

  test("a failure without details still has a reason", () => {
    expect(classifyItem({ status: 503 })).toMatchObject({ reason: "status 503" });
  });
});
