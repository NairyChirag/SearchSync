import type { Pool } from "pg";
import type { Offsets } from "./topics.ts";

export type BuildState = "backfilling" | "catching_up" | "live" | "standby" | "retired";

/** A row of pipeline.index_build. */
export interface IndexBuild {
  index: string;
  state: BuildState;
  startOffsets: Offsets;
  lastProductId: string;
  productsWritten: number;
  startedAt: Date;
  /** When the alias last moved to this index, or away from it. */
  switchedAt: Date | null;
}

export async function readBuilds(pool: Pool): Promise<IndexBuild[]> {
  const { rows } = await pool.query<Omit<IndexBuild, "productsWritten"> & { written: string }>(
    `SELECT index_name AS index, state, start_offsets AS "startOffsets",
            last_product_id AS "lastProductId", products_written AS written,
            started_at AS "startedAt", switched_at AS "switchedAt"
     FROM pipeline.index_build ORDER BY started_at, index_name`,
  );
  return rows.map(({ written, ...build }) => ({ ...build, productsWritten: Number(written) }));
}

export const findBuild = async (pool: Pool, index: string): Promise<IndexBuild | undefined> =>
  (await readBuilds(pool)).find((build) => build.index === index);

export async function insertBuild(pool: Pool, index: string, offsets: Offsets): Promise<void> {
  await pool.query(
    `INSERT INTO pipeline.index_build (index_name, state, start_offsets)
     VALUES ($1, 'backfilling', $2)`,
    [index, JSON.stringify(offsets)],
  );
}

/** Both values are totals, so checkpoints that arrive out of order cannot move it back. */
export async function saveCheckpoint(
  pool: Pool,
  index: string,
  lastProductId: string,
  productsWritten: number,
): Promise<void> {
  await pool.query(
    `UPDATE pipeline.index_build SET last_product_id = $2, products_written = $3
     WHERE index_name = $1 AND last_product_id < $2`,
    [index, lastProductId, productsWritten],
  );
}

/** From here on the indexer consumes for this index. */
export async function startCatchingUp(pool: Pool, index: string): Promise<void> {
  await pool.query(
    `UPDATE pipeline.index_build SET state = 'catching_up'
     WHERE index_name = $1 AND state = 'backfilling'`,
    [index],
  );
}

/** Records that the alias points at `index`. The previous live index becomes the standby. */
export async function recordSwitch(pool: Pool, index: string): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `UPDATE pipeline.index_build SET state = 'standby', switched_at = now()
       WHERE state = 'live' AND index_name <> $1`,
      [index],
    );
    await client.query(
      `UPDATE pipeline.index_build SET state = 'live', switched_at = now() WHERE index_name = $1`,
      [index],
    );
    await client.query("COMMIT");
  } finally {
    // Closing the connection rolls back whatever was not committed.
    client.release(true);
  }
}

export async function markRetired(pool: Pool, index: string): Promise<void> {
  await pool.query("UPDATE pipeline.index_build SET state = 'retired' WHERE index_name = $1", [
    index,
  ]);
}
