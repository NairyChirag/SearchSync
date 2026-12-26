import { expect, test } from "vitest";
import { reason, waitFor } from "./wait.ts";

test("returns the first result that is not an error", async () => {
  let calls = 0;
  const check = async (): Promise<number> => {
    calls += 1;
    if (calls < 3) throw new Error("not yet");
    return calls;
  };

  expect(await waitFor("It", check, { timeoutMs: 1_000, intervalMs: 1 })).toBe(3);
});

test("says what was not ready, for how long, and why", async () => {
  const refused = Object.assign(new AggregateError([]), { code: "ECONNREFUSED" });
  const check = async (): Promise<never> => {
    throw new TypeError("fetch failed", { cause: refused });
  };

  await expect(waitFor("Postgres", check, { timeoutMs: 20, intervalMs: 5 })).rejects.toThrow(
    "Postgres not ready after 0.02 s: ECONNREFUSED",
  );
});

test("an error without a message is described by its code or name", () => {
  expect(reason(new RangeError())).toBe("RangeError");
  expect(reason("plain text")).toBe("plain text");
});
