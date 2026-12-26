import type { Pool } from "pg";

/** Pool for the primary. bigint columns come back as strings, never rounded. */
export function createPool(_databaseUrl: string): Pool {
  throw new Error("not implemented");
}

/**
 * Applies the pending `*.sql` files in `db/migrations` in name order, one transaction each,
 * and returns the names applied. Safe to run from several processes at once. Rejects if an
 * already applied file has changed since.
 */
export async function migrate(_databaseUrl: string, _directory?: string): Promise<string[]> {
  throw new Error("not implemented");
}
