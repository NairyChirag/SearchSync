import { REPLICATION_SLOT } from "@searchsync/contracts";
import { Client } from "pg";
import { waitFor } from "./wait.ts";

const PLUGIN = "pgoutput";

// Any fixed number works, as long as nothing else in this database locks the same one.
const SETUP_LOCK = 7_326_003;

/** The slot as Postgres reports it. */
export interface Slot {
  plugin: string | null;
  database: string | null;
  walStatus: string | null;
}

export type SlotAction = "create" | "record" | "none";

/**
 * Decides what to do from the slot and our record of it (spec 6.7). Throws if changes were lost, or
 * if the slot is not one we could have created.
 */
export function decideSlotAction(
  slot: Slot | undefined,
  recorded: boolean,
  database: string,
): SlotAction {
  if (!slot) {
    if (recorded) throw changesLost("no longer exists");
    return "create";
  }
  if (slot.plugin !== PLUGIN || slot.database !== database) {
    throw new Error(
      `Replication slot ${REPLICATION_SLOT} belongs to something else: it uses ${slot.plugin} ` +
        `on database ${slot.database}, expected ${PLUGIN} on ${database}`,
    );
  }
  if (slot.walStatus === "lost") throw changesLost("lost WAL that it still needed");
  return recorded ? "none" : "record";
}

const changesLost = (what: string): Error =>
  new Error(
    `Replication slot ${REPLICATION_SLOT} ${what}, so changes were lost and the search index ` +
      "can be out of date. Not starting the connector: run `npm run recover`, then a full reindex.",
  );

/**
 * Makes sure our slot exists and is recorded in pipeline.replication_slot. Must run before the
 * connector is registered: without a stored offset, Debezium creates a missing slot by itself,
 * and nobody would notice the gap.
 */
export async function ensureSlot(databaseUrl: string): Promise<SlotAction> {
  // Creating a slot waits for every running transaction, so a forgotten one could block forever.
  const client = new Client({ connectionString: databaseUrl, statement_timeout: 60_000 });
  // A lost connection also rejects the running query. Without a listener it would end the process.
  client.on("error", () => {});
  await client.connect();
  try {
    // Held until the connection closes, so two setups cannot both decide to create the slot.
    await client.query("SELECT pg_advisory_lock($1)", [SETUP_LOCK]);

    const { rows: slots } = await client.query<Slot>(
      `SELECT plugin, database, wal_status AS "walStatus"
         FROM pg_replication_slots WHERE slot_name = $1`,
      [REPLICATION_SLOT],
    );
    const { rows: records } = await client.query(
      "SELECT FROM pipeline.replication_slot WHERE slot_name = $1",
      [REPLICATION_SLOT],
    );
    const { rows: current } = await client.query<{ name: string }>(
      "SELECT current_database() AS name",
    );
    const action = decideSlotAction(slots[0], records.length > 0, current[0]?.name ?? "");

    // Two separate transactions, because a transaction that has written cannot create a slot.
    // Slot first: a crash in between leaves a slot without a record, which the next run records.
    // The other way round would leave a record without a slot, which looks like lost changes.
    if (action === "create") {
      await client.query("SELECT pg_create_logical_replication_slot($1, $2)", [
        REPLICATION_SLOT,
        PLUGIN,
      ]);
    }
    if (action !== "none") {
      // Nothing has read from the slot yet, so its position is still where it was created.
      await client.query(
        `INSERT INTO pipeline.replication_slot (slot_name, created_lsn)
         SELECT slot_name, confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1`,
        [REPLICATION_SLOT],
      );
    }
    return action;
  } finally {
    await client.end();
  }
}

export interface Position {
  /** What Connect has stored, if anything. */
  stored: bigint | undefined;
  slotCreated: bigint;
  current: bigint;
  /** The connector has had a position before. */
  delivering: boolean;
}

/** What is wrong with the stored position, if anything. Each case would skip changes silently. */
export function findPositionProblem(
  { stored, slotCreated, current, delivering }: Position,
  action: SlotAction,
): string | undefined {
  if (stored === undefined) {
    return delivering ? "Kafka Connect lost its position in the WAL" : undefined;
  }
  if (stored > current) return "Kafka Connect is ahead of Postgres, which was replaced or restored";
  if (action === "create" || stored < slotCreated) {
    return "Kafka Connect has a position from before the slot was created";
  }
  return undefined;
}

export async function checkPosition(
  databaseUrl: string,
  storedLsn: string | undefined,
  action: SlotAction,
): Promise<void> {
  const [row] = await query<{ created: string; current: string; delivering: boolean }>(
    databaseUrl,
    `SELECT (created_lsn - '0/0')::text AS created,
            (pg_current_wal_lsn() - '0/0')::text AS current,
            delivering_since IS NOT NULL AS delivering
     FROM pipeline.replication_slot WHERE slot_name = $1`,
  );
  if (!row) throw new Error(`Replication slot ${REPLICATION_SLOT} is not recorded`);
  const problem = findPositionProblem(
    {
      stored: storedLsn === undefined ? undefined : BigInt(storedLsn),
      slotCreated: BigInt(row.created),
      current: BigInt(row.current),
      delivering: row.delivering,
    },
    action,
  );
  if (problem) {
    throw new Error(
      `${problem}, so changes were lost. Run \`npm run recover\`, then a full reindex.`,
    );
  }
}

export const markDelivering = (databaseUrl: string): Promise<unknown> =>
  query(
    databaseUrl,
    `UPDATE pipeline.replication_slot SET delivering_since = now()
     WHERE slot_name = $1 AND delivering_since IS NULL`,
  );

export const isSlotRecorded = async (databaseUrl: string): Promise<boolean> =>
  (await query(databaseUrl, "SELECT 1 FROM pipeline.replication_slot WHERE slot_name = $1"))
    .length > 0;

/** Removes the slot, if it is still there, and our record of it. */
export async function forgetSlot(databaseUrl: string): Promise<void> {
  // The connector's connection can take a moment to let go of the slot.
  await waitFor(`Replication slot ${REPLICATION_SLOT} to be free`, () =>
    query(
      databaseUrl,
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
    ),
  );
  await query(databaseUrl, "DELETE FROM pipeline.replication_slot WHERE slot_name = $1");
}

/** Runs one statement about our slot on its own connection. */
async function query<Row extends object>(databaseUrl: string, sql: string): Promise<Row[]> {
  const client = new Client({ connectionString: databaseUrl, statement_timeout: 60_000 });
  client.on("error", () => {});
  await client.connect();
  try {
    return (await client.query<Row & Record<string, unknown>>(sql, [REPLICATION_SLOT])).rows;
  } finally {
    await client.end();
  }
}
