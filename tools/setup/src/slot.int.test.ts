import { REPLICATION_SLOT } from "@searchsync/contracts";
import type { Pool } from "pg";
import { afterEach, expect, test } from "vitest";
import { queryValue, type TestDatabase, usePostgres } from "../../../tests/support/postgres.ts";
import { ensureSlot } from "./slot.ts";

const postgres = usePostgres();
let database: TestDatabase | undefined;

// Slot names are unique in the whole server, not per database.
afterEach(async () => {
  await database?.pool.query(
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
    [REPLICATION_SLOT],
  );
  database = undefined;
});

async function migratedDatabase(): Promise<TestDatabase> {
  database = await postgres.migratedDatabase();
  return database;
}

const createSlot = (pool: Pool, plugin = "pgoutput") =>
  pool.query("SELECT pg_create_logical_replication_slot($1, $2)", [REPLICATION_SLOT, plugin]);

const dropSlot = (pool: Pool) =>
  pool.query("SELECT pg_drop_replication_slot($1)", [REPLICATION_SLOT]);

const slotExists = (pool: Pool): Promise<boolean> =>
  queryValue(pool, "SELECT count(*) = 1 FROM pg_replication_slots WHERE slot_name = $1", [
    REPLICATION_SLOT,
  ]);

const recordCount = (pool: Pool): Promise<number> =>
  queryValue(pool, "SELECT count(*)::int FROM pipeline.replication_slot");

/** True if the record holds the position that the slot starts from. */
const recordMatchesSlot = (pool: Pool): Promise<boolean> =>
  queryValue(
    pool,
    `SELECT created_lsn = confirmed_flush_lsn
       FROM pipeline.replication_slot JOIN pg_replication_slots USING (slot_name)`,
  );

test("no slot, no record: creates and records the slot", async () => {
  const { url, pool } = await migratedDatabase();

  expect(await ensureSlot(url)).toBe("create");

  expect(await recordMatchesSlot(pool)).toBe(true);
});

test("slot and record: changes nothing", async () => {
  const { url, pool } = await migratedDatabase();
  await ensureSlot(url);

  expect(await ensureSlot(url)).toBe("none");

  expect(await recordMatchesSlot(pool)).toBe(true);
});

test("slot without a record, after a crash between the two steps: records it", async () => {
  const { url, pool } = await migratedDatabase();
  await createSlot(pool);

  expect(await ensureSlot(url)).toBe("record");

  expect(await recordMatchesSlot(pool)).toBe(true);
});

test("record without a slot: refuses, and does not create a new slot", async () => {
  const { url, pool } = await migratedDatabase();
  await ensureSlot(url);
  await dropSlot(pool);

  await expect(ensureSlot(url)).rejects.toThrow(/no longer exists.*changes were lost.*reindex/);

  expect(await slotExists(pool)).toBe(false);
  expect(await recordCount(pool)).toBe(1);
});

test.each([true, false])("slot that lost its WAL (recorded: %s): refuses", async (recorded) => {
  const { url, pool } = await migratedDatabase();
  await createSlot(pool);
  if (recorded) await ensureSlot(url);
  await invalidateSlot(pool);

  await expect(ensureSlot(url)).rejects.toThrow(/lost WAL.*changes were lost.*reindex/);

  expect(await recordCount(pool)).toBe(recorded ? 1 : 0);
});

test("slot with another plugin: refuses to adopt it", async () => {
  const { url, pool } = await migratedDatabase();
  await createSlot(pool, "test_decoding");

  await expect(ensureSlot(url)).rejects.toThrow("uses test_decoding");

  expect(await recordCount(pool)).toBe(0);
});

test("slot of another database: refuses to adopt it", async () => {
  const other = await migratedDatabase();
  const { url, pool } = await postgres.migratedDatabase();
  await createSlot(other.pool);

  await expect(ensureSlot(url)).rejects.toThrow("belongs to something else");

  expect(await recordCount(pool)).toBe(0);
});

test("two setups at the same time create one slot", async () => {
  const { url, pool } = await migratedDatabase();

  const actions = await Promise.all([ensureSlot(url), ensureSlot(url)]);

  expect(actions.sort()).toEqual(["create", "none"]);
  expect(await recordMatchesSlot(pool)).toBe(true);
});

/** Makes the server remove WAL that the slot still needs, as a long outage would. */
async function invalidateSlot(pool: Pool): Promise<void> {
  await pool.query("ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'");
  await pool.query("SELECT pg_reload_conf()");
  try {
    for (let i = 0; i < 3; i++) {
      await pool.query("SELECT pg_logical_emit_message(false, 'test', 'x')");
      await pool.query("SELECT pg_switch_wal()");
    }
    await pool.query("CHECKPOINT");
    const walStatus = await queryValue(
      pool,
      "SELECT wal_status FROM pg_replication_slots WHERE slot_name = $1",
      [REPLICATION_SLOT],
    );
    expect(walStatus).toBe("lost");
  } finally {
    await pool.query("ALTER SYSTEM RESET max_slot_wal_keep_size");
    await pool.query("SELECT pg_reload_conf()");
  }
}
