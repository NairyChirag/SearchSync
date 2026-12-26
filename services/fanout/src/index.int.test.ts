import type { DirtyMessage } from "@searchsync/contracts";
import type { Pool } from "pg";
import { beforeEach, expect, test } from "vitest";
import { usePostgres } from "../../../tests/support/postgres.ts";
import { createFanoutJob, type FanoutDeps, publishNextPage, runFanout } from "./index.ts";

const postgres = usePostgres();
let pool: Pool;
let published: string[];
let deps: FanoutDeps;

const cause: DirtyMessage["cause"] = {
  kind: "change",
  table: "category",
  key: { id: "1" },
  op: "update",
  rowVersion: "77",
  txId: "900",
  committedAtMs: 1,
};
const range = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, i) => String(from + i));

beforeEach(async () => {
  ({ pool } = await postgres.migratedDatabase());
  await pool.query(`
    INSERT INTO seller (name, rating) VALUES ('A', 1), ('B', 2);
    INSERT INTO category (name) VALUES ('Big'), ('Small');
    INSERT INTO product (seller_id, title, description, price_minor, status)
      SELECT CASE WHEN n <= 5 THEN 2 ELSE 1 END, 'P', '', 1, 'active' FROM generate_series(1, 25) n;
    INSERT INTO product_category (product_id, category_id)
      SELECT n, 1 FROM generate_series(1, 23) n`);
  published = [];
  deps = {
    pool,
    log: () => {},
    signal: new AbortController().signal,
    publish: async (messages) => {
      expect(messages.every((message) => message.cause.kind === "change")).toBe(true);
      published.push(...messages.map(({ productId }) => productId));
    },
  };
});

const openJobs = async () =>
  (await pool.query("SELECT count(*)::int AS n FROM pipeline.fanout_job WHERE finished_at IS NULL"))
    .rows[0].n;

test("publishes every affected product once, a page at a time", async () => {
  await createFanoutJob(pool, { scope: "category", scopeId: "1", cause });
  while (await publishNextPage(deps, { pageSize: 10 }));
  expect(published).toEqual(range(1, 23));
  expect(await openJobs()).toBe(0);
});

test("expands a seller too, and finishes when the last page is exactly full", async () => {
  await createFanoutJob(pool, { scope: "seller", scopeId: "1", cause });
  while (await publishNextPage(deps, { pageSize: 10 }));
  expect(published).toEqual(range(6, 25));
  expect(await openJobs()).toBe(0);
});

test("the same change seen twice becomes one job", async () => {
  await createFanoutJob(pool, { scope: "category", scopeId: "1", cause });
  await createFanoutJob(pool, { scope: "category", scopeId: "1", cause });
  await createFanoutJob(pool, {
    scope: "category",
    scopeId: "1",
    cause: { ...cause, txId: "901" },
  });
  expect(await openJobs()).toBe(2);
});

test("a page that is not acknowledged is published again, and none is skipped", async () => {
  await createFanoutJob(pool, { scope: "category", scopeId: "1", cause });
  await publishNextPage(deps, { pageSize: 10 });
  const failing = {
    ...deps,
    publish: async () => {
      throw new Error("broker down");
    },
  };
  await expect(publishNextPage(failing, { pageSize: 10 })).rejects.toThrow("broker down");
  while (await publishNextPage(deps, { pageSize: 10 }));
  expect(published).toEqual(range(1, 23));
});

test("workers never publish the same page at the same time", async () => {
  await createFanoutJob(pool, { scope: "category", scopeId: "1", cause });
  await createFanoutJob(pool, { scope: "seller", scopeId: "2", cause });
  const stop = new AbortController();
  const workers = [1, 2, 3].map(() =>
    runFanout({ ...deps, signal: stop.signal }, { pageSize: 3, idleMs: 5 }),
  );
  await expect.poll(openJobs, { timeout: 10_000 }).toBe(0);
  stop.abort();
  await Promise.all(workers);
  const sorted = [...published].sort((a, b) => Number(a) - Number(b));
  const expected = [...range(1, 23), ...range(1, 5)].sort((a, b) => Number(a) - Number(b));
  expect(sorted).toEqual(expected);
});
