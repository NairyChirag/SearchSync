import type { Pool } from "pg";

/**
 * Moves doc_version_seq past the highest stored version (spec 6.3). After a restore of Postgres it
 * can be lower, and then every write would be rejected as old while looking successful.
 */
export async function raiseSequence(
  pool: Pool,
  highestVersion: number,
): Promise<{ from: string; to: string } | undefined> {
  const { rows } = await pool.query<{ last_value: string }>(
    "SELECT last_value FROM doc_version_seq",
  );
  const from = rows[0]?.last_value as string;
  if (BigInt(highestVersion) <= BigInt(from)) return undefined;
  // The margin covers numbers that other processes take while this runs, so it never moves back.
  const raised = await pool.query<{ to: string }>(
    `SELECT setval('doc_version_seq', greatest($1::bigint, nextval('doc_version_seq')) + 10000) AS to`,
    [highestVersion],
  );
  return { from, to: raised.rows[0]?.to as string };
}
