import { setTimeout as sleep } from "node:timers/promises";

/** 1x, 2x, 4x... the base, up to the maximum. `attempt` starts at 0. */
export const growingDelay = (attempt: number, baseMs: number, maxMs: number): number =>
  Math.min(maxMs, baseMs * 2 ** attempt);

/** Spreads retries over the whole delay, so workers that failed together do not return together. */
export const fullJitter = (delayMs: number): number => Math.random() * delayMs;

export interface RepeatOptions {
  signal: AbortSignal;
  /** Errors that repeating cannot fix. */
  isFatal: (error: unknown) => boolean;
  onFailure: (error: unknown, nextTryMs: number) => void;
  baseMs?: number;
  maxMs?: number;
}

/** Repeats work that is safe to repeat until it succeeds, however long a dependency is down. */
export async function repeatUntilDone<T>(
  work: () => Promise<T>,
  { signal, isFatal, onFailure, baseMs = 200, maxMs = 5_000 }: RepeatOptions,
): Promise<T> {
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await work();
    } catch (error) {
      if (signal.aborted || isFatal(error)) throw error;
      const nextTryMs = growingDelay(attempt, baseMs, maxMs);
      onFailure(error, nextTryMs);
      await sleep(nextTryMs, undefined, { signal });
    }
  }
}
