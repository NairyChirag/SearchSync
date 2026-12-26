import { setTimeout as sleep } from "node:timers/promises";
import { REPLICATION_SLOT } from "@searchsync/contracts";
import type { Pool } from "pg";

export interface DeliveredOptions {
  timeoutMs?: number;
  /** Time for the router to handle what Debezium has already published. */
  routerMs?: number;
  signal: AbortSignal;
}

/** Waits until Debezium has confirmed everything committed so far, then a little for the router. */
export async function changesDelivered(
  pool: Pool,
  { timeoutMs = 300_000, routerMs = 10_000, signal }: DeliveredOptions,
): Promise<void> {
  const { rows } = await pool.query<{ lsn: string }>("SELECT pg_current_wal_lsn() AS lsn");
  const target = rows[0]?.lsn;
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const slot = await pool.query<{ reached: boolean | null }>(
      `SELECT confirmed_flush_lsn >= $1::pg_lsn AS reached
       FROM pg_replication_slots WHERE slot_name = $2`,
      [target, REPLICATION_SLOT],
    );
    if (slot.rows.length === 0) throw new Error(`Replication slot ${REPLICATION_SLOT} is missing`);
    if (slot.rows[0]?.reached) break;
    if (Date.now() >= deadline) throw new Error("Debezium is behind, so drift cannot be judged");
    await sleep(1_000, undefined, { signal });
  }
  await sleep(routerMs, undefined, { signal });
}
