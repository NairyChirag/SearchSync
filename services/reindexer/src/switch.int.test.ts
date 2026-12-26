import type { Client } from "@opensearch-project/opensearch";
import { FIRST_INDEX, indexerGroup, SEARCH_ALIAS } from "@searchsync/contracts";
import { describe, expect, test, vi } from "vitest";
import productsV1 from "../../../packages/contracts/opensearch/products_v1.json" with {
  type: "json",
};
import { type CrashPoint, crashingAt } from "../testing/crash.ts";
import { type Scenario, useEnvironment } from "../testing/environment.ts";
import { readBuilds } from "./builds.ts";
import { build, firstLoad, readStatus, retire, rollback, switchTo } from "./index.ts";
import { aliasTargets } from "./target.ts";

const environment = useEnvironment();
const NEXT = "products_v2";
const quick = { pollMs: 100, recheckMs: 200, catchUpTimeoutMs: 60_000, verifyTimeoutMs: 10_000 };
const impatient = { ...quick, catchUpTimeoutMs: 1_000, verifyTimeoutMs: 1_000 };

const states = async ({ pool }: Scenario) =>
  Object.fromEntries((await readBuilds(pool)).map(({ index, state }) => [index, state]));

/** A live first index, and a second one that is ready to switch to. */
async function twoIndexes(): Promise<Scenario> {
  const scenario = await environment.scenario();
  scenario.startIndexer();
  await firstLoad(scenario.deps, quick);
  await build(scenario.deps, { index: NEXT, definition: withTitleKeyword() });
  return scenario;
}

function withTitleKeyword() {
  const definition = structuredClone(productsV1) as {
    mappings: { properties: Record<string, object> };
  };
  definition.mappings.properties.title = { type: "text", fields: { raw: { type: "keyword" } } };
  return definition;
}

/** Searches through the alias without a pause until stopped. */
function startSearching(search: Client) {
  let running = true;
  const run = async () => {
    const result = { searches: 0, problems: [] as string[] };
    while (running) {
      try {
        const { body } = await search.search({
          index: SEARCH_ALIAS,
          allow_partial_search_results: false,
          body: { query: { term: { status: "active" } } },
        });
        if (body.hits.hits.length === 0) result.problems.push("found nothing");
      } catch (error) {
        result.problems.push(String(error));
      }
      result.searches += 1;
    }
    return result;
  };
  const done = run();
  return {
    stop() {
      running = false;
      return done;
    },
  };
}

/** What a user finds for a product, once the change to it had time to arrive. */
const expectTitle = (search: Client, id: string, title: string) =>
  vi.waitFor(
    async () => {
      const { body } = await search.search({
        index: SEARCH_ALIAS,
        body: { query: { term: { product_id: id } } },
      });
      expect(body.hits.hits[0]?._source).toMatchObject({ title });
    },
    { timeout: 20_000, interval: 100 },
  );

describe("switching", () => {
  test("under constant writes, searches never fail and nothing is lost, there and back", async () => {
    const scenario = await environment.scenario();
    const { deps, pool, search, market } = scenario;
    scenario.startIndexer();
    const traffic = market.startTraffic();
    await firstLoad(deps, quick);
    const searching = startSearching(search);

    await build(deps, { index: NEXT, definition: withTitleKeyword(), batchSize: 50 });
    await switchTo(deps, NEXT, quick);
    expect(await aliasTargets(search)).toEqual([NEXT]);
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "standby", [NEXT]: "live" });

    // Written after the switch, so only a standby that is still updated has it.
    const [id = ""] = await market.add("written after the switch");
    expect(await rollback(deps, quick)).toBe(FIRST_INDEX);
    await expectTitle(search, id, "written after the switch");
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "live", [NEXT]: "standby" });

    const { searches, problems } = await searching.stop();
    expect(problems).toEqual([]);
    expect(searches).toBeGreaterThan(0);
    expect(await traffic.stop()).toBeGreaterThan(0);

    // Switching again waits until everything has arrived.
    await switchTo(deps, NEXT, quick);
    expect(await scenario.wrongDocuments(NEXT)).toEqual({});
    await rollback(deps, quick);
    expect(await scenario.wrongDocuments(FIRST_INDEX)).toEqual({});
    expect((await pool.query("SELECT FROM pipeline.parked_document")).rowCount).toBe(0);
  });

  test("the first load does nothing the second time", async () => {
    const scenario = await environment.scenario();
    scenario.startIndexer();
    await firstLoad(scenario.deps, quick);
    const before = await readBuilds(scenario.pool);
    await firstLoad(scenario.deps, quick);
    expect(await readBuilds(scenario.pool)).toEqual(before);
    expect(await readStatus(scenario.deps)).toEqual([
      expect.objectContaining({ state: "live", hasAlias: true, lag: 0, productsWritten: 500 }),
    ]);
  });

  const crashes: Record<string, CrashPoint> = {
    "before moving the alias": { when: "before", call: /^search\.indices\.updateAliases$/ },
    "after moving the alias": { when: "after", call: /^search\.indices\.updateAliases$/ },
  };
  test.each(Object.entries(crashes))("a crash %s is repaired", async (_name, crash) => {
    const scenario = await twoIndexes();
    const { deps, search, market } = scenario;
    await expect(switchTo(crashingAt(deps, crash), NEXT, quick)).rejects.toThrow("Crashed");

    // Whichever index the alias points at is still updated.
    expect(await aliasTargets(search)).toEqual([crash.when === "after" ? NEXT : FIRST_INDEX]);
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "live", [NEXT]: "catching_up" });
    await market.retitle("7", "changed after the crash");
    await expectTitle(search, "7", "changed after the crash");

    await switchTo(deps, NEXT, quick);
    expect(await aliasTargets(search)).toEqual([NEXT]);
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "standby", [NEXT]: "live" });
  });

  test("a rollback that crashed cannot make retire delete the index that serves", async () => {
    const scenario = await twoIndexes();
    const { deps, search } = scenario;
    await switchTo(deps, NEXT, quick);
    const crash = crashes["after moving the alias"] as CrashPoint;
    await expect(rollback(crashingAt(deps, crash), quick)).rejects.toThrow("Crashed");
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "standby", [NEXT]: "live" });

    await expect(retire(deps, FIRST_INDEX, { force: true })).rejects.toThrow(/is live/);
    expect(await aliasTargets(search)).toEqual([FIRST_INDEX]);
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "live", [NEXT]: "standby" });
  });
});

describe("a switch is refused", () => {
  test("while the indexer is behind or not running", async () => {
    const scenario = await environment.scenario();
    const { deps, search, market } = scenario;
    await build(deps, { index: NEXT });
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/Nothing consumes/);
    await market.retitle("1", "waiting");
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/not caught up: 1 messages/);
    expect(await aliasTargets(search)).toEqual([]);

    scenario.startIndexer();
    await switchTo(deps, NEXT, quick);
    expect(await scenario.wrongDocuments(NEXT)).toEqual({});
  });

  test("when documents are wrong, missing or left over", async () => {
    const { deps, search } = await twoIndexes();
    const document = async (id: string) =>
      (await search.get({ index: NEXT, id })).body._source as Record<string, unknown>;
    // The sample covers all 500 products, so it must find each of these.
    const original = await document("9");
    await search.index({ index: NEXT, id: "9", body: { ...original, title: "tampered" } });
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/9 \(different title\)/);
    await search.index({ index: NEXT, id: "9", body: original });

    await search.delete({ index: NEXT, id: "9" });
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/has 499 products/);
    await search.index({ index: NEXT, id: "900", body: { ...original, product_id: "900" } });
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/900 \(should be deleted\)/);
    expect(await aliasTargets(search)).toEqual([FIRST_INDEX]);
  });

  test("when a saved query stops finding anything", async () => {
    const scenario = await environment.scenario();
    const { deps, search } = scenario;
    scenario.startIndexer();
    await firstLoad(deps, quick);
    const definition = withTitleKeyword();
    // The documents are right, but no status is short enough to be searchable.
    definition.mappings.properties.status = { type: "keyword", ignore_above: 1 };
    await build(deps, { index: NEXT, definition });
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(
      /"active products, cheapest first" finds \d+ products in products_v1, but none/,
    );
    expect(await aliasTargets(search)).toEqual([FIRST_INDEX]);
  });

  test("while products are parked, unless that is allowed", async () => {
    const scenario = await environment.scenario();
    const { deps, pool } = scenario;
    // Lucene refuses a keyword longer than 32,766 bytes.
    await pool.query("UPDATE seller SET name = repeat('x', 40000) WHERE id = 20");
    const { rowCount } = await pool.query("SELECT FROM product WHERE seller_id = 20");
    expect(rowCount).toBeGreaterThan(0);
    await build(deps, { index: NEXT });
    expect((await pool.query("SELECT FROM pipeline.parked_document")).rowCount).toBe(rowCount);

    scenario.startIndexer();
    await expect(switchTo(deps, NEXT, impatient)).rejects.toThrow(/refuses .* products/);
    await switchTo(deps, NEXT, { ...quick, allowParked: true });
    expect(await states(scenario)).toEqual({ [NEXT]: "live" });
  });
});

describe("retire", () => {
  test("only removes an old standby, and continues after a crash", async () => {
    const scenario = await twoIndexes();
    const { deps, pool, search } = scenario;
    const group = indexerGroup(FIRST_INDEX);
    await expect(retire(deps, FIRST_INDEX)).rejects.toThrow(/was live 0.0 hours ago/);
    await expect(retire(deps, FIRST_INDEX, { force: true })).rejects.toThrow(/is live/);
    await switchTo(deps, NEXT, quick);
    await expect(retire(deps, FIRST_INDEX)).rejects.toThrow(/cannot roll back/);
    await pool.query("UPDATE pipeline.index_build SET switched_at = now() - interval '25 hours'");

    // Before the indexer has left, and between deleting the index and the group.
    const marked: CrashPoint = { when: "after", call: /SET state = 'retired'/ };
    await expect(retire(crashingAt(deps, marked), FIRST_INDEX)).rejects.toThrow("Crashed");
    const deleted: CrashPoint = { when: "after", call: /^search\.indices\.delete$/ };
    await expect(retire(crashingAt(deps, deleted), FIRST_INDEX)).rejects.toThrow("Crashed");
    await retire(deps, FIRST_INDEX);
    await retire(deps, FIRST_INDEX);

    expect((await search.indices.exists({ index: FIRST_INDEX })).body).toBe(false);
    const { groups } = await environment.redpanda().admin.listGroups();
    expect(groups.map(({ groupId }) => groupId)).not.toContain(group);
    expect(await states(scenario)).toEqual({ [FIRST_INDEX]: "retired", [NEXT]: "live" });
    await expect(rollback(deps, quick)).rejects.toThrow(/no standby/);
  });
});
