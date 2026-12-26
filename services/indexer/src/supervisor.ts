import { setTimeout as sleep } from "node:timers/promises";
import { errorText, type Log } from "@searchsync/kafka";
import type { Pool } from "pg";

/**
 * The indexes to keep up to date. An index that is still backfilling is not one of them: its
 * consumer offsets may not be saved yet, and without them the indexer would start elsewhere.
 */
export async function readActiveIndexes(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ index_name: string }>(
    `SELECT index_name FROM pipeline.index_build
     WHERE state IN ('catching_up', 'live', 'standby') ORDER BY index_name`,
  );
  return rows.map((row) => row.index_name);
}

export interface SupervisorOptions {
  readActive: () => Promise<string[]>;
  /** Runs until the signal aborts. A rejection means that it cannot go on. */
  runIndex: (index: string, signal: AbortSignal) => Promise<void>;
  log: Log;
  signal: AbortSignal;
  intervalMs?: number;
}

interface Runner {
  stop: AbortController;
  done: Promise<void>;
}

/**
 * Runs one indexer for each active index, starting and stopping them as the list changes.
 * Rejects, after stopping the others gracefully, if the indexer of an active index fails.
 */
export async function superviseIndexes(options: SupervisorOptions): Promise<void> {
  const { readActive, runIndex, log, signal, intervalMs = 5_000 } = options;
  const runners = new Map<string, Runner>();
  const failures = new Map<string, unknown>();
  // Aborted when anything needs attention before the next regular check.
  let wake = new AbortController();
  const onStop = () => wake.abort();
  signal.addEventListener("abort", onStop, { once: true });

  const start = (index: string): void => {
    log("info", "Starting an index", { index });
    const stop = new AbortController();
    const done = runIndex(index, stop.signal)
      .catch((error: unknown) => {
        failures.set(index, error);
        wake.abort();
      })
      .then(() => {
        runners.delete(index);
      });
    runners.set(index, { stop, done });
  };

  const check = async (): Promise<void> => {
    let active: Set<string>;
    try {
      active = new Set(await readActive());
    } catch (error) {
      // Each indexer waits for Postgres by itself, so they all stay as they are.
      log("warn", "Could not read the list of indexes", { error: errorText(error) });
      return;
    }
    for (const [index, error] of failures) {
      if (active.has(index)) throw error;
      // It was retired, and probably removed, before we noticed.
      log("info", "The indexer of a retired index ended", { index, error: errorText(error) });
      failures.delete(index);
    }
    for (const [index, runner] of runners) {
      if (active.has(index) || runner.stop.signal.aborted) continue;
      log("info", "Stopping an index that is no longer active", { index });
      runner.stop.abort();
    }
    for (const index of active) if (!runners.has(index)) start(index);
  };

  try {
    while (!signal.aborted) {
      wake = new AbortController();
      await check();
      if (signal.aborted) break;
      await sleep(intervalMs, undefined, { signal: wake.signal }).catch(() => {});
    }
  } finally {
    signal.removeEventListener("abort", onStop);
    for (const { stop } of runners.values()) stop.abort();
    await Promise.all([...runners.values()].map(({ done }) => done));
  }
}
