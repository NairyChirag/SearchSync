import { SearchUnavailableError, type WriteOutcome } from "@searchsync/search";
import type { VersionedWrite } from "@searchsync/versioning";
import { describe, expect, test, vi } from "vitest";
import { collectLogs } from "../../../packages/kafka/testing/logs.ts";
import { type BatchDeps, indexProducts } from "./batch.ts";
import type { ParkedStore } from "./parked.ts";

const written: WriteOutcome = { kind: "written" };
const superseded: WriteOutcome = { kind: "superseded" };
const retry: WriteOutcome = { kind: "retry", throttled: true, reason: "busy" };
const rejected: WriteOutcome = { kind: "rejected", reason: "bad field" };

/** Answers each bulk request with the next step: outcomes by product id, or an error. */
function setup(...steps: (Record<string, WriteOutcome> | Error)[]) {
  let version = 0;
  const requests: string[][] = [];
  const stop = new AbortController();
  const { entries, log } = collectLogs();
  const parked = {
    park: vi.fn<ParkedStore["park"]>().mockResolvedValue(),
    clear: vi.fn<ParkedStore["clear"]>().mockResolvedValue(),
  };
  const deps: BatchDeps = {
    prepareWrites: vi.fn(async (productIds: Iterable<string>) => {
      version += 1;
      return [...productIds].map(
        (productId): VersionedWrite => ({
          productId,
          version: String(version),
          document: { product_id: productId, deleted: true, deleted_at: "2026-12-27T00:00:00Z" },
        }),
      );
    }),
    bulkWrite: async (writes) => {
      requests.push(writes.map((write) => `${write.productId}@${write.version}`));
      const step = steps.shift();
      if (!step) throw new Error("Unexpected bulk request");
      if (step instanceof Error) throw step;
      return writes.map(({ productId }) => step[productId] ?? written);
    },
    parked,
    log,
    signal: stop.signal,
    retryDelayMs: () => 0,
    maxOutageDelayMs: 1,
  };
  return { deps, requests, parked, stop, logs: entries };
}

const idsOf = (writes: readonly VersionedWrite[]) => writes.map(({ productId }) => productId);

describe("indexProducts", () => {
  test("retries only the affected items, with the same version", async () => {
    const { deps, requests, logs } = setup({ b: retry, c: retry, d: superseded }, { c: retry }, {});
    const counts = await indexProducts(["a", "b", "c", "d"], deps);

    expect(requests).toEqual([["a@1", "b@1", "c@1", "d@1"], ["b@1", "c@1"], ["c@1"]]);
    expect(counts).toEqual({ written: 3, superseded: 1, parked: 0, retried: 3 });
    expect(logs.map(({ level, fields }) => [level, fields.reason])).toEqual([
      ["warn", "busy"],
      ["warn", "busy"],
    ]);
  });

  test("parks a rejected item and finishes the others", async () => {
    const { deps, parked } = setup({ b: rejected });
    const counts = await indexProducts(["a", "b"], deps);

    expect(counts).toEqual({ written: 1, superseded: 0, parked: 1, retried: 0 });
    expect(parked.park).toHaveBeenCalledWith([
      { write: expect.objectContaining({ productId: "b", version: "1" }), reason: "bad field" },
    ]);
  });

  test("clears parked entries of written and superseded items only", async () => {
    const { deps, parked } = setup({ b: superseded, c: rejected, d: retry }, { d: rejected });
    await indexProducts(["a", "b", "c", "d"], deps);
    expect(parked.clear.mock.calls.flatMap(([writes]) => idsOf(writes))).toEqual(["a", "b"]);
  });

  test("waits out an outage without parking, then writes fresh reads", async () => {
    const down = new SearchUnavailableError("down");
    const { deps, requests, parked, logs } = setup(down, down, { a: retry }, down, {});
    const counts = await indexProducts(["a", "b"], deps);

    expect(requests).toEqual([["a@1", "b@1"], ["a@2", "b@2"], ["a@3", "b@3"], ["a@3"], ["a@4"]]);
    expect(counts).toEqual({ written: 2, superseded: 0, parked: 0, retried: 1 });
    expect(parked.park.mock.calls.flatMap(([items]) => items)).toEqual([]);
    expect(logs.filter(({ message }) => message.includes("unavailable"))).toHaveLength(3);
  });

  test("repeats the batch when Postgres fails, and counts each product once", async () => {
    const { deps, parked } = setup({ b: rejected }, { b: rejected }, { b: rejected });
    vi.mocked(deps.prepareWrites).mockRejectedValueOnce(new Error("connection lost"));
    parked.clear.mockRejectedValueOnce(new Error("connection lost"));
    parked.park.mockRejectedValueOnce(new Error("connection lost"));

    const counts = await indexProducts(["a", "b"], deps);
    expect(counts).toEqual({ written: 1, superseded: 0, parked: 1, retried: 0 });
  });

  test("gives up at once when OpenSearch refuses the request", async () => {
    const { deps, requests } = setup(new Error("no such index"));
    await expect(indexProducts(["a"], deps)).rejects.toThrow("no such index");
    expect(requests).toHaveLength(1);
  });

  test.each([
    { what: "an outage", step: new SearchUnavailableError("down") },
    { what: "item retries", step: { a: retry } },
  ])("stops waiting during $what when aborted", async ({ step }) => {
    const { deps, stop } = setup(step);
    const slow = { ...deps, retryDelayMs: () => 60_000, maxOutageDelayMs: 60_000 };
    const result = indexProducts(["a"], slow);
    setTimeout(() => stop.abort(), 20);
    await expect(result).rejects.toThrow(/abort/i);
  });
});
