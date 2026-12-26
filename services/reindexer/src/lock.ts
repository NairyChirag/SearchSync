import type { ReindexDeps } from "./deps.ts";

// Any number that nothing else in this database locks.
const REINDEX_LOCK = 7_326_010;
const LOCK_NOT_AVAILABLE = "55P03";

/**
 * Runs one command at a time. The lock belongs to a connection, so it is freed when the process
 * dies. If the connection is lost, the work is aborted, because another command may now start.
 */
export async function withLock<T>(
  deps: ReindexDeps,
  work: (deps: ReindexDeps) => Promise<T>,
): Promise<T> {
  const client = await deps.pool.connect();
  const lost = new AbortController();
  client.on("error", (cause) =>
    lost.abort(new Error("Lost the Postgres connection that holds the reindex lock", { cause })),
  );
  try {
    // Long enough for Postgres to notice that a command that was just killed is gone.
    await client.query("SET lock_timeout = '5s'");
    try {
      await client.query("SELECT pg_advisory_lock($1)", [REINDEX_LOCK]);
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === LOCK_NOT_AVAILABLE) {
        throw new Error("Another reindex command is running", { cause: error });
      }
      throw error;
    }
    return await work({ ...deps, signal: AbortSignal.any([deps.signal, lost.signal]) });
  } finally {
    client.release(true);
  }
}
