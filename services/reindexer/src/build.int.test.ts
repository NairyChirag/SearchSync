import { spawn } from "node:child_process";
import { once } from "node:events";
import { text } from "node:stream/consumers";
import { indexerGroup } from "@searchsync/contracts";
import { describe, expect, test, vi } from "vitest";
import { repositoryRoot } from "../../../tests/support/postgres.ts";
import { type CrashPoint, crashingAt } from "../testing/crash.ts";
import { type Scenario, useEnvironment } from "../testing/environment.ts";
import { findBuild } from "./builds.ts";
import { waitUntilCaughtUp } from "./catch-up.ts";
import { abandon, build, readStatus } from "./index.ts";

const environment = useEnvironment();
const INDEX = "products_v2";
const small = { index: INDEX, batchSize: 50 };

async function caughtUp({ deps, pool }: Scenario): Promise<void> {
  const current = await findBuild(pool, INDEX);
  if (!current) throw new Error("Not built");
  await waitUntilCaughtUp(deps, current, { pollMs: 100, catchUpTimeoutMs: 60_000 });
}

describe("a build that crashes", () => {
  const points: Record<string, CrashPoint> = {
    "after creating the index": { when: "after", call: /^search\.indices\.create$/ },
    "before the backfill settings": { when: "before", call: /^search\.indices\.putSettings$/ },
    "after reading the offsets": { when: "after", call: /^topics\.endOffsets$/, occurrence: 2 },
    "after inserting the row, before committing offsets": {
      when: "after",
      call: /INSERT INTO pipeline\.index_build/,
    },
    "after committing offsets, before the first read": { when: "after", call: /^topics\.commit / },
    "between two bulk requests": { when: "after", call: /^search\.bulk$/, occurrence: 4 },
    "before saving a checkpoint": {
      when: "before",
      call: /SET last_product_id/,
      occurrence: 3,
    },
    "before restoring the settings": {
      when: "before",
      call: /^search\.indices\.putSettings$/,
      occurrence: 2,
    },
    "before handing over": { when: "before", call: /SET state = 'catching_up'/ },
    "after handing over": { when: "after", call: /SET state = 'catching_up'/ },
  };

  test.each(Object.entries(points))("%s", async (_name, point) => {
    const scenario = await environment.scenario();
    const { deps, pool, market } = scenario;
    scenario.startIndexer();

    await expect(build(crashingAt(deps, point), small)).rejects.toThrow("Crashed");
    const interrupted = await findBuild(pool, INDEX);
    // Reach products that were copied already and ones that were not.
    await market.changeALittle();

    await build(deps, small);
    const finished = await findBuild(pool, INDEX);
    expect(finished?.state).toBe("catching_up");
    if (interrupted) expect(finished?.startOffsets).toEqual(interrupted.startOffsets);

    await caughtUp(scenario);
    expect(await scenario.differences(INDEX)).toEqual([]);
  });
});

describe("build", () => {
  test("a delete during the backfill does not come back", async () => {
    const scenario = await environment.scenario();
    const { deps, pool, search, market } = scenario;
    // The product is deleted after the backfill has read it and before it is written.
    const bulk = search.bulk.bind(search);
    const spy = vi
      .spyOn(search, "bulk")
      .mockImplementationOnce(((...args: [never]) =>
        market.remove("1").then(() => bulk(...args))) as never);
    try {
      await build(deps, small);
    } finally {
      spy.mockRestore();
    }
    expect(await scenario.differences(INDEX)).toEqual([{ productId: "1", kind: "extra" }]);

    scenario.startIndexer();
    await caughtUp(scenario);
    expect(await scenario.differences(INDEX)).toEqual([]);
    expect((await search.get({ index: INDEX, id: "1" })).body._source).toMatchObject({
      deleted: true,
    });
    expect((await findBuild(pool, INDEX))?.productsWritten).toBe(500);
  });

  test("a killed process resumes where it stopped", async () => {
    const scenario = await environment.scenario();
    const { pool, market } = scenario;
    scenario.startIndexer();
    const traffic = market.startTraffic();
    const run = (...args: string[]) =>
      spawn(process.execPath, ["services/reindexer/src/cli.ts", ...args], {
        cwd: repositoryRoot,
        env: { ...process.env, ...scenario.environment },
        stdio: ["ignore", "pipe", "inherit"],
      });

    const first = run("build", `--index=${INDEX}`, "--max-rate=100");
    const checkpoint = await vi.waitFor(
      async () => {
        const id = Number((await findBuild(pool, INDEX))?.lastProductId ?? 0);
        expect(id).toBeGreaterThan(0);
        return id;
      },
      { timeout: 30_000, interval: 50 },
    );
    first.kill("SIGKILL");
    await once(first, "exit");
    const [status] = await readStatus(scenario.deps, 300);
    expect(status).toMatchObject({ state: "backfilling", backfill: { secondsLeft: null } });
    expect(status?.backfill?.remaining).toBeGreaterThan(0);

    const second = run("build", `--index=${INDEX}`);
    const [output, exit] = await Promise.all([text(second.stdout), once(second, "exit")]);
    expect(exit).toEqual([0, null]);
    expect(output).toContain("Resuming the backfill");
    expect(await text(run("status").stdout)).toContain(`${INDEX}: catching_up;`);
    const finished = await findBuild(pool, INDEX);
    expect(finished?.state).toBe("catching_up");
    expect(Number(finished?.lastProductId)).toBeGreaterThan(checkpoint);

    expect(await traffic.stop()).toBeGreaterThan(0);
    await caughtUp(scenario);
    expect(await scenario.differences(INDEX)).toEqual([]);
  });

  test("restores the settings of the mapping file, and nothing sees the index before", async () => {
    const { deps, search } = await environment.scenario();
    const settings = async () => {
      const { body } = await search.indices.getSettings({ index: INDEX });
      return body[INDEX]?.settings?.index;
    };
    const definition = {
      settings: { refresh_interval: "7s", number_of_shards: 1, auto_expand_replicas: "0-1" },
      mappings: { _meta: { owner: "shop" }, properties: { title: { type: "text" } } },
    };
    const crash: CrashPoint = { when: "after", call: /^search\.bulk$/ };
    await expect(build(crashingAt(deps, crash), { ...small, definition })).rejects.toThrow();
    expect(await settings()).toMatchObject({
      refresh_interval: "-1",
      number_of_replicas: "0",
      auto_expand_replicas: "false",
    });

    await build(deps, small);
    expect(await settings()).toMatchObject({
      refresh_interval: "7s",
      number_of_shards: "1",
      auto_expand_replicas: "0-1",
    });
    const { body } = await search.indices.getMapping({ index: INDEX });
    expect(body[INDEX]?.mappings._meta).toMatchObject({ owner: "shop" });
    await expect(
      build(deps, { index: "products_v3", definition: { ...definition, aliases: {} } }),
    ).rejects.toThrow(/must not contain aliases/);
  });

  test("refuses to start when it could not succeed", async () => {
    const { deps, pool, search } = await environment.scenario();
    await expect(build(deps, { ...small, expectedRate: 0.001 })).rejects.toThrow(/keep messages/);
    await expect(build(deps, { index: "products" })).rejects.toThrow(/Not a usable index name/);
    await search.indices.create({ index: "products_v9" });
    await search.index({ index: "products_v9", id: "1", body: { title: "not ours" } });
    await expect(build(deps, { index: "products_v9" })).rejects.toThrow(/already exists/);
    expect((await search.indices.exists({ index: INDEX })).body).toBe(false);

    await build(deps, small);
    await expect(build(deps, { index: "products_v3" })).rejects.toThrow(/not finished/);
    await abandon(deps, INDEX);
    expect((await search.indices.exists({ index: INDEX })).body).toBe(false);
    await expect(build(deps, small)).rejects.toThrow(/was retired/);
    await build(deps, { index: "products_v3" });
    expect((await findBuild(pool, "products_v3"))?.state).toBe("catching_up");
  });

  test("refuses to continue when changes were lost in between", async () => {
    const { deps, pool, market } = await environment.scenario();
    const crash: CrashPoint = { when: "after", call: /^search\.bulk$/ };
    await expect(build(crashingAt(deps, crash), small)).rejects.toThrow("Crashed");

    const slot = "INSERT INTO pipeline.replication_slot (slot_name, created_lsn, created_at)";
    await pool.query(`${slot} VALUES ('searchsync_cdc', '0/0', now() + interval '1 second')`);
    await expect(build(deps, small)).rejects.toThrow(/slot was created again/);
    await pool.query("DELETE FROM pipeline.replication_slot");

    await market.renameSeller(1, "renamed");
    const { admin } = environment.redpanda();
    const ends = await admin.fetchTopicOffsets("dirty.bulk");
    await admin.deleteTopicRecords({
      topic: "dirty.bulk",
      partitions: ends.map(({ partition, high }) => ({ partition, offset: high })),
    });
    await expect(build(deps, small)).rejects.toThrow(/expired before they were read/);
  });

  test("only one command runs at a time", async () => {
    const { deps } = await environment.scenario();
    const stop = new AbortController();
    const slow = build({ ...deps, signal: stop.signal }, { ...small, maxRate: 50 });
    slow.catch(() => {});
    await vi.waitFor(async () => expect(await findBuild(deps.pool, INDEX)).toBeDefined());
    await expect(build(deps, small)).rejects.toThrow(/Another reindex command is running/);
    stop.abort(new Error("Stopped"));
    await expect(slow).rejects.toThrow();
    await build(deps, small);
  });

  test("does not move the offsets of a group that is in use", async () => {
    const { deps } = await environment.scenario();
    const consumer = environment
      .redpanda()
      .kafka.consumer({ kafkaJS: { groupId: indexerGroup(INDEX) } });
    await consumer.connect();
    try {
      await consumer.subscribe({ topic: "dirty.live" });
      await consumer.run({ eachMessage: async () => {} });
      await vi.waitFor(
        async () => expect(await deps.topics.isInUse(indexerGroup(INDEX))).toBe(true),
        { timeout: 30_000 },
      );
      await expect(build(deps, small)).rejects.toThrow(/something is consuming/);
    } finally {
      await consumer.disconnect();
    }
  });
});
