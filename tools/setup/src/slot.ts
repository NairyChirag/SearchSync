import { REPLICATION_SLOT } from "@searchsync/contracts";
import { Client } from "pg";

const PLUGIN = "pgoutput";

// Any fixed number works, as long as nothing else in this database locks the same one.
const SETUP_LOCK = 7_326_002;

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
      "can be out of date. Not starting the connector: recreate the slot and run a full reindex " +
      "(spec 6.7).",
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
