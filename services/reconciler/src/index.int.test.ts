import { DIRTY_BULK, FIRST_INDEX } from "@searchsync/contracts";
import { firstLoad } from "@searchsync/reindexer";
import { expect, test } from "vitest";
import { type Scenario, useEnvironment } from "../../reindexer/testing/environment.ts";
import { type ReconcilerDeps, reconcile } from "./index.ts";

const environment = useEnvironment();
const options = { pageSize: 100, pauseMs: 0, catchUpTimeoutMs: 60_000 };

async function start(): Promise<Scenario & { reconciler: ReconcilerDeps; published: string[] }> {
  const scenario = await environment.scenario();
  scenario.startIndexer();
  await firstLoad(scenario.deps);
  const published: string[] = [];
  const reconciler: ReconcilerDeps = {
    ...scenario.deps,
    // These tests have no Debezium. They publish their changes themselves.
    changesDelivered: async () => {},
    publish: async (messages) => {
      const ids = messages.map(({ productId }) => productId);
      published.push(...ids);
      await environment.redpanda().markDirty(DIRTY_BULK, ids);
    },
  };
  return { ...scenario, reconciler, published };
}

test("finds nothing in a healthy index", async () => {
  const { reconciler, published } = await start();
  const [result] = await reconcile(reconciler, options);
  expect(result).toMatchObject({ products: 500, documents: 500, drift: 0, repaired: 0 });
  expect(published).toEqual([]);
});

// Fault 13 of the spec.
test("finds and repairs documents altered, removed or added directly", async () => {
  const { reconciler, search, pool, differences } = await start();
  const index = FIRST_INDEX;
  await search.update({ index, id: "10", body: { doc: { title: "Altered" } } });
  await search.update({ index, id: "11", body: { doc: { deleted: true } } });
  await search.delete({ index, id: "12" });
  const { body: copy } = await search.get({ index, id: "13" });
  await search.index({ index, id: "9999", body: { ...copy._source, product_id: "9999" } });
  await search.indices.refresh({ index });

  const [result] = await reconcile(reconciler, options);
  expect(result).toMatchObject({ drift: 4, repaired: 4 });
  expect(await differences(index)).toEqual([]);

  const { rows } = await pool.query(
    `SELECT product_id, difference, repaired_at IS NOT NULL AS repaired
     FROM pipeline.drift ORDER BY product_id`,
  );
  expect(rows).toEqual([
    { product_id: "10", difference: "different title", repaired: true },
    { product_id: "11", difference: "different deleted", repaired: true },
    { product_id: "12", difference: "missing", repaired: true },
    { product_id: "9999", difference: "should be deleted", repaired: true },
  ]);
  const [again] = await reconcile(reconciler, options);
  expect(again).toMatchObject({ suspects: 0, drift: 0 });
});

test("does not count a change that is still in flight as drift", async () => {
  const { reconciler, pool, published } = await start();
  await pool.query("UPDATE product SET title = 'In flight' WHERE id = 20");
  const [result] = await reconcile(
    {
      ...reconciler,
      changesDelivered: () => environment.redpanda().markDirty(DIRTY_BULK, ["20"]),
    },
    options,
  );
  expect(result).toMatchObject({ suspects: 1, drift: 0 });
  expect(published).toEqual([]);
});

test("does not count a product that keeps changing as drift", async () => {
  const { reconciler, pool } = await start();
  await pool.query("UPDATE product SET title = 'First change' WHERE id = 21");
  const [result] = await reconcile(
    {
      ...reconciler,
      // Changes again after everything so far was delivered, as a busy product does.
      changesDelivered: async () => {
        await pool.query("UPDATE product SET title = 'Second change' WHERE id = 21");
      },
    },
    options,
  );
  expect(result).toMatchObject({ suspects: 1, drift: 0 });
});

test("repairs even when stored versions are above the sequence, as after a restore", async () => {
  const { reconciler, pool, differences } = await start();
  await pool.query("SELECT setval('doc_version_seq', 1)");
  await pool.query("UPDATE product SET title = 'After the restore' WHERE id = 30");

  const [result] = await reconcile(reconciler, options);
  expect(result).toMatchObject({ drift: 1, repaired: 1 });
  expect(await differences(FIRST_INDEX)).toEqual([]);
});

test("leaves parked documents to the parking lot", async () => {
  const { reconciler, pool } = await start();
  await pool.query("UPDATE product SET title = 'Refused' WHERE id = 40");
  await pool.query(
    `INSERT INTO pipeline.parked_document (index_name, product_id, version, reason)
     VALUES ($1, 40, 1, 'test')`,
    [FIRST_INDEX],
  );
  const [result] = await reconcile(reconciler, options);
  expect(result).toMatchObject({ suspects: 1, drift: 0 });
});

test("closes drift that was repaired after its own pass had failed", async () => {
  const { reconciler, pool } = await start();
  // As if the pass had stopped right after it sent the repair.
  await pool.query(
    `INSERT INTO pipeline.drift (index_name, product_id, difference, likely_cause)
     VALUES ($1, 50, 'missing', 'test')`,
    [FIRST_INDEX],
  );
  await reconcile(reconciler, options);
  const { rows } = await pool.query(
    "SELECT repaired_at IS NOT NULL AS repaired FROM pipeline.drift",
  );
  expect(rows).toEqual([{ repaired: true }]);
});

test("records when it finished, and only if it did", async () => {
  const { reconciler, pool } = await start();
  const finished = async () =>
    (await pool.query("SELECT reconciled_at AS at FROM pipeline.index_build")).rows[0].at;

  await pool.query("UPDATE product SET title = 'Different' WHERE id = 51");
  const failing = {
    ...reconciler,
    changesDelivered: () => Promise.reject(new Error("Debezium is down")),
  };
  await expect(reconcile(failing, options)).rejects.toThrow("Debezium is down");
  expect(await finished()).toBeNull();

  await reconcile(reconciler, options);
  expect(await finished()).toBeInstanceOf(Date);
});
