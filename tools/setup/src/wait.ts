import { setTimeout as sleep } from "node:timers/promises";

/** Runs the check until it stops throwing, and returns its result. */
export async function waitFor<T>(
  what: string,
  check: () => Promise<T>,
  { timeoutMs = 120_000, intervalMs = 1_000 } = {},
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await check();
    } catch (error) {
      if (Date.now() + intervalMs > deadline) {
        throw new Error(`${what} not ready after ${timeoutMs / 1000} s: ${reason(error)}`, {
          cause: error,
        });
      }
    }
    await sleep(intervalMs);
  }
}

/** Connection errors often have an empty message and only a code, or hide behind "fetch failed". */
export function reason(error: unknown): string {
  if (!(error instanceof Error)) return String(error);
  if (error.cause instanceof Error) return reason(error.cause);
  const code = "code" in error ? String(error.code) : error.name;
  return error.message || code;
}
