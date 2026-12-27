import type { Client } from "@opensearch-project/opensearch";
import { createPool } from "@searchsync/db";
import { register } from "@searchsync/metrics";
import { afterEach, expect, test } from "vitest";
import { usePostgres } from "../../../tests/support/postgres.ts";
import { createSources, QUERY_TIMEOUT_MS, refresh } from "./index.ts";

const postgres = usePostgres();
let pools: { end(): Promise<void> }[] = [];
afterEach(async () => {
  await Promise.all(pools.map((pool) => pool.end()));
  pools = [];
});

/** Reads only what comes from Postgres, as the monitor does, and returns the metrics. */
async function monitor(url: string, timeoutMs = QUERY_TIMEOUT_MS) {
  const pool = createPool(url, timeoutMs);
  pools.push(pool);
  const all = createSources({
    pool,
    search: {} as Client,
    connectUrl: "",
    lag: { read: async () => new Map(), progress: async () => [], close: async () => {} },
  });
  const source = all.postgres;
  if (!source) throw new Error("There is no postgres source");
  return async () => {
    await refresh({ postgres: source }, () => {});
    return register.metrics();
  };
}

const value = (metrics: string, name: string): number | undefined => {
  const line = metrics.split("\n").find((text) => text.startsWith(`searchsync_${name} `));
  return line === undefined ? undefined : Number(line.split(" ").at(-1));
};

test("shows how long the oldest fan-out job has waited", async () => {
  const { pool, url } = await postgres.migratedDatabase();
  const read = await monitor(url);
  expect(value(await read(), "fanout_waiting_seconds")).toBe(0);

  await pool.query(
    `INSERT INTO pipeline.fanout_job (scope, scope_id, cause, created_at, finished_at) VALUES
       ('seller', 1, '{}', now() - interval '3 hours', now()),
       ('seller', 2, '{}', now() - interval '20 minutes', NULL),
       ('seller', 3, '{}', now(), NULL)`,
  );
  const seconds = value(await read(), "fanout_waiting_seconds");
  expect(seconds).toBeGreaterThanOrEqual(1_200);
  expect(seconds).toBeLessThan(1_300);
});

test("shows how long ago each index was checked, from the switch if it never was", async () => {
  const { pool, url } = await postgres.migratedDatabase();
  await pool.query(
    `INSERT INTO pipeline.index_build (index_name, state, start_offsets, switched_at, reconciled_at)
     VALUES ('products_v1', 'retired', '{}', now() - interval '9 days', now() - interval '8 days'),
            ('products_v2', 'standby', '{}', now() - interval '1 hour', now() - interval '2 hours'),
            ('products_v3', 'live', '{}', now() - interval '1 hour', NULL),
            ('products_v4', 'catching_up', '{}', NULL, NULL)`,
  );
  const lines = (await (await monitor(url))())
    .split("\n")
    .filter((line) => line.startsWith("searchsync_reconciled_seconds_ago{"));
  const hours = Object.fromEntries(
    lines.map((line) => {
      const [, index, seconds] = /index="(\w+)"} (.+)/.exec(line) ?? [];
      return [index, Math.round(Number(seconds) / 3_600)];
    }),
  );
  expect(hours).toEqual({ products_v2: 2, products_v3: 1 });
});

test("leaves out the open drift of an index that is retired", async () => {
  const { pool, url } = await postgres.migratedDatabase();
  await pool.query(
    `INSERT INTO pipeline.index_build (index_name, state, start_offsets)
     VALUES ('products_v1', 'retired', '{}'), ('products_v2', 'live', '{}')`,
  );
  await pool.query(
    `INSERT INTO pipeline.drift (index_name, product_id, difference, likely_cause)
     VALUES ('products_v1', 1, 'missing', 'test'), ('products_v2', 2, 'missing', 'test')`,
  );
  const metrics = await (await monitor(url))();
  expect(value(metrics, "drift_open")).toBe(1);
  expect(value(metrics, "drift_found")).toBe(2);
});

test("reports Postgres as unreadable when it stops answering", async () => {
  const { pool, url } = await postgres.migratedDatabase();
  const read = await monitor(url, 500);
  expect(await read()).toContain('searchsync_source_up{source="postgres"} 1');

  const blocker = await pool.connect();
  try {
    await blocker.query("BEGIN; LOCK TABLE pipeline.fanout_job");
    const metrics = await read();
    expect(metrics).toContain('searchsync_source_up{source="postgres"} 0');
    expect(value(metrics, "drift_open")).toBeUndefined();
  } finally {
    await blocker.query("ROLLBACK");
    blocker.release();
  }
  expect(await read()).toContain('searchsync_source_up{source="postgres"} 1');
}, 20_000);
