import { describe, expect, test, vi } from "vitest";
import { fullJitter, growingDelay, repeatUntilDone } from "./retry.ts";

test("growingDelay doubles from the base up to the maximum", () => {
  const delays = [0, 1, 2, 3, 4, 2_000].map((attempt) => growingDelay(attempt, 100, 1_000));
  expect(delays).toEqual([100, 200, 400, 800, 1_000, 1_000]);
});

test("fullJitter uses the whole range", () => {
  const random = vi.spyOn(Math, "random").mockReturnValueOnce(0).mockReturnValueOnce(0.5);
  expect([fullJitter(100), fullJitter(100)]).toEqual([0, 50]);
  random.mockRestore();
});

describe("repeatUntilDone", () => {
  const setup = () => {
    const stop = new AbortController();
    const onFailure = vi.fn<(error: unknown, nextTryMs: number) => void>();
    const options = { signal: stop.signal, isFatal: () => false, onFailure, baseMs: 1, maxMs: 4 };
    return { stop, onFailure, options };
  };

  test("repeats until the work succeeds, reporting each failure", async () => {
    const { onFailure, options } = setup();
    const work = vi.fn<() => Promise<string>>().mockResolvedValue("done");
    for (let failures = 0; failures < 4; failures += 1) work.mockRejectedValueOnce(new Error("x"));

    expect(await repeatUntilDone(work, options)).toBe("done");
    expect(onFailure.mock.calls.map(([, nextTryMs]) => nextTryMs)).toEqual([1, 2, 4, 4]);
  });

  test("does not repeat after a fatal error", async () => {
    const { options } = setup();
    const work = vi.fn<() => Promise<void>>().mockRejectedValue(new Error("fatal"));
    await expect(repeatUntilDone(work, { ...options, isFatal: () => true })).rejects.toThrow(
      "fatal",
    );
    expect(work).toHaveBeenCalledTimes(1);
  });

  test("stops waiting when aborted", async () => {
    const { stop, options } = setup();
    const work = vi.fn<() => Promise<void>>().mockRejectedValue(new Error("x"));
    const result = repeatUntilDone(work, { ...options, baseMs: 60_000, maxMs: 60_000 });
    setTimeout(() => stop.abort(), 5);
    await expect(result).rejects.toThrow(/abort/i);
    expect(work).toHaveBeenCalledTimes(1);
  });
});
