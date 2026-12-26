import type { WriteOutcome } from "@searchsync/search";
import { SearchUnavailableError } from "@searchsync/search";
import type { VersionedWrite } from "@searchsync/versioning";
import { beforeEach, expect, test, vi } from "vitest";
import type { ReindexDeps } from "./deps.ts";
import { PressureLimit } from "./pressure.ts";
import { writeBatch } from "./write-batch.ts";

const bulkWrite = vi.hoisted(() => vi.fn());
vi.mock("@searchsync/search", async (original) => ({
  ...(await original<typeof import("@searchsync/search")>()),
  bulkWrite,
}));
beforeEach(() => bulkWrite.mockReset());

const writes: VersionedWrite[] = ["1", "2", "3"].map((productId) => ({
  productId,
  version: "1",
  document: { product_id: productId, deleted: true, deleted_at: "" },
}));
const written: WriteOutcome = { kind: "written" };
const retry: WriteOutcome = { kind: "retry", throttled: true, reason: "busy" };
const idsSent = () =>
  bulkWrite.mock.calls.map((call) => (call[2] as VersionedWrite[]).map((w) => w.productId));

function setUp() {
  const query = vi.fn().mockResolvedValue({ rows: [] });
  const stop = new AbortController();
  const deps = { pool: { query }, log: () => {}, signal: stop.signal } as unknown as ReindexDeps;
  const parkedIds = () =>
    query.mock.calls.filter(([sql]) => sql.startsWith("INSERT")).map(([, values]) => values[1]);
  return { deps, stop, parkedIds, pressure: new PressureLimit(4, 60_000) };
}

test("handles each outcome separately and sends only the unfinished writes again", async () => {
  const { deps, parkedIds, pressure } = setUp();
  bulkWrite
    .mockResolvedValueOnce([written, { kind: "rejected", reason: "bad" }, retry])
    .mockResolvedValueOnce([{ kind: "superseded" }]);

  expect(await writeBatch(deps, "products_v2", writes, pressure)).toBe(2);
  expect(idsSent()).toEqual([["1", "2", "3"], ["3"]]);
  expect(parkedIds()).toEqual([["2"]]);
});

test("waits during an outage without parking anything, and lowers the limit", async () => {
  const { deps, parkedIds, pressure } = setUp();
  while (pressure.limit < 4) pressure.record({ startedAt: 0, endedAt: 0, throttled: false });
  bulkWrite
    .mockRejectedValueOnce(new SearchUnavailableError("down"))
    .mockResolvedValueOnce([written, written, written]);

  expect(await writeBatch(deps, "products_v2", writes, pressure)).toBe(3);
  expect(parkedIds()).toEqual([]);
  expect(pressure.limit).toBeLessThan(4);
});

test("stops at once when aborted or when the index is missing", async () => {
  const { deps, stop, pressure } = setUp();
  bulkWrite.mockRejectedValueOnce(new Error("missing"));
  await expect(writeBatch(deps, "products_v2", writes, pressure)).rejects.toThrow("missing");

  stop.abort(new Error("stopped"));
  await expect(writeBatch(deps, "products_v2", writes, pressure)).rejects.toThrow("stopped");
  expect(bulkWrite).toHaveBeenCalledTimes(1);
});
