import { setTimeout as sleep } from "node:timers/promises";
import { DIRTY_BULK, DIRTY_LIVE, dirtyMessage, indexerGroup } from "@searchsync/contracts";
import { bulkWrite } from "@searchsync/search";
import { prepareWrites } from "@searchsync/versioning";
import type { Lab } from "./lab.ts";
import { percentile, summary } from "./numbers.ts";

export interface Scenario {
  /** As in section 7 of the spec. Numbers above 13 are our own. */
  id: number;
  name: string;
  /** How long the fault lasts, in seconds: in a quick run, and as the spec asks. */
  seconds: { quick: number; full: number };
  run(lab: Lab, seconds: number): Promise<void>;
  /** Needs the three OpenSearch nodes of compose.cluster.yaml. */
  cluster?: true;
}

const RATE = 50;
const REINDEXER = "services/reindexer/src/cli.ts";

const restartsOf = async (lab: Lab, service: string): Promise<string> =>
  (await lab.compose("ps", "--format", "{{.ID}} {{.RunningFor}}", service)).split(" ")[0] ?? "";

const nextIndex = async (lab: Lab): Promise<string> =>
  `products_v${(await lab.count("pipeline.index_build")) + 1}`;

/** Documents hold only the categories a product is directly in, so subcategories do not count. */
async function renameLargestCategory(lab: Lab): Promise<string> {
  const { rows } = await lab.pool.query<{ id: string; products: string }>(
    `WITH largest AS (
       SELECT category_id, count(*) AS products FROM product_category
       GROUP BY category_id ORDER BY products DESC LIMIT 1
     )
     UPDATE category SET name = 'Renamed ' || extract(epoch FROM clock_timestamp())
     FROM largest WHERE category.id = largest.category_id RETURNING id, products`,
  );
  const [renamed] = rows;
  if (!renamed) throw new Error("There is no category to rename");
  lab.note(`Renamed a category with ${renamed.products} products`);
  return renamed.id;
}

export const scenarios: Scenario[] = [
  {
    id: 1,
    name: "Indexer killed mid-batch",
    seconds: { quick: 20, full: 120 },
    async run(lab, seconds) {
      await lab.withTraffic(RATE, async () => {
        for (const end = Date.now() + seconds * 1000; Date.now() < end; ) {
          await sleep(4_000);
          await lab.compose("kill", "-s", "KILL", "indexer");
          await lab.compose("up", "-d", "--no-deps", "indexer");
        }
      });
      await lab.expectConverged();
    },
  },
  {
    id: 2,
    name: "Indexer frozen, replaced, then resumed",
    seconds: { quick: 60, full: 120 },
    async run(lab, seconds) {
      // A second indexer takes over the partitions, so the first wakes up with old work in hand.
      await lab.compose(
        "up",
        "-d",
        "--no-deps",
        "--scale",
        "indexer=2",
        "--no-recreate",
        "indexer",
      );
      try {
        await lab.withTraffic(RATE, async () => {
          await sleep(5_000);
          const [first] = (await lab.compose("ps", "-q", "indexer")).trim().split("\n");
          await lab.docker("pause", first as string);
          await sleep(seconds * 1000);
          // The second has taken over if changes arrive while the first is still frozen.
          lab.note(`Searchable while frozen after ${await lab.timeToSearch()} ms`);
          await lab.docker("unpause", first as string);
          await sleep(3_000);
        });
        await lab.expectConverged();
      } finally {
        await lab.compose("up", "-d", "--no-deps", "--scale", "indexer=1", "indexer");
      }
    },
  },
  {
    id: 3,
    name: "OpenSearch down",
    seconds: { quick: 45, full: 600 },
    async run(lab, seconds) {
      const before = await restartsOf(lab, "indexer");
      await lab.withTraffic(RATE, async () => {
        await sleep(3_000);
        await lab.compose("stop", "opensearch");
        await sleep(seconds * 1000);
        await lab.compose("up", "-d", "--no-deps", "--wait", "opensearch");
      });
      // Also checks that nothing was parked.
      await lab.expectConverged();
      if ((await restartsOf(lab, "indexer")) !== before) throw new Error("The indexer restarted");
    },
  },
  {
    id: 4,
    name: "OpenSearch slow and refusing requests",
    seconds: { quick: 40, full: 300 },
    async run(lab, seconds) {
      const chaos = async (behaviour: { delayMs: number; rejectRate: number }) => {
        const body = JSON.stringify(behaviour);
        const response = await fetch("http://127.0.0.1:19299/_chaos", { method: "POST", body });
        return (await response.json()) as {
          bulkRequests: number;
          rejected: number;
          mostAtOnce: number;
        };
      };
      await lab.compose("up", "-d", "--no-deps", "chaos-proxy");
      try {
        const proxied = { INDEXER_OPENSEARCH_URL: "http://chaos-proxy:9299" };
        await lab.composeWith(proxied, "up", "-d", "--no-deps", "indexer");
        await lab.timeToSearch();
        const overloaded = { delayMs: 500, rejectRate: 0.7 };
        await lab.withTraffic(RATE, async () => {
          await chaos(overloaded);
          await renameLargestCategory(lab);
          await sleep(5_000);
          // Only counts from here, when the indexer has had time to slow down.
          await chaos(overloaded);
          const startedAt = Date.now();
          const probes: number[] = [];
          while (Date.now() - startedAt < seconds * 1000) probes.push(await lab.timeToSearch());
          const elapsed = (Date.now() - startedAt) / 1000;
          const seen = await chaos({ delayMs: 0, rejectRate: 0 });
          lab.note(
            `${(seen.bulkRequests / elapsed).toFixed(1)} requests/s, ${seen.rejected} of ` +
              `${seen.bulkRequests} refused, at most ${seen.mostAtOnce} at once`,
          );
          lab.note(`Live changes searchable after ${summary(probes)}`);
          if (seen.rejected === 0) throw new Error("The fault had no effect");
          // The limit is 8 when healthy. Each request takes 0.5 s, so 4 at once are 8 per second.
          if (seen.mostAtOnce > 4) throw new Error("The indexer did not slow down");
          if (Math.max(...probes) > 60_000) throw new Error("The live lane did not move");
        });
      } finally {
        await lab.compose("up", "-d", "--no-deps", "indexer");
        await lab.compose("rm", "-sf", "chaos-proxy");
      }
      await lab.expectConverged();
    },
  },
  {
    id: 5,
    name: "One OpenSearch node lost out of 3",
    seconds: { quick: 40, full: 300 },
    cluster: true,
    async run(lab, seconds) {
      const waitForGreen = () =>
        lab.search.cluster.health(
          { wait_for_status: "green", wait_for_nodes: "3", timeout: "120s" },
          { requestTimeout: 130_000 },
        );
      await waitForGreen();
      const probes: number[] = [];
      const searches: { at: number; ok: boolean }[] = [];
      let lostAt = 0;
      let stop = false;
      const searching = (async () => {
        while (!stop) {
          const at = Date.now();
          const ok = await fetch("http://127.0.0.1:13002/search?q=speaker").then(
            (response) => response.ok,
            () => false,
          );
          searches.push({ at, ok });
          await sleep(20);
        }
      })();
      await lab.withTraffic(RATE, async () => {
        await sleep(3_000);
        lostAt = Date.now();
        await lab.compose("kill", "-s", "KILL", "opensearch-2");
        while (Date.now() - lostAt < seconds * 1000) probes.push(await lab.timeToSearch());
        await lab.compose("up", "-d", "--no-deps", "opensearch-2");
        const { body } = await waitForGreen();
        if (body.timed_out) throw new Error("The lost node did not recover");
      });
      stop = true;
      await searching;
      const failed = searches.filter(({ ok }) => !ok);
      const last = Math.max(0, ...failed.map(({ at }) => at - lostAt));
      lab.note(`${failed.length} of ${searches.length} searches failed, the last after ${last} ms`);
      lab.note(`Changes searchable after ${summary(probes)}`);
      // OpenSearch needs a moment to notice that a node is gone.
      if (last > 30_000) throw new Error("Searches kept failing");
      await lab.expectConverged();
    },
  },
  {
    id: 6,
    name: "Debezium down",
    seconds: { quick: 45, full: 600 },
    async run(lab, seconds) {
      await lab.withTraffic(RATE, async () => {
        const startedAt = Date.now();
        await lab.compose("stop", "connect");
        await lab.waitForAlert("SlotLag");
        await sleep(Math.max(0, seconds * 1000 - (Date.now() - startedAt)));
        await lab.compose("up", "-d", "--no-deps", "--wait", "connect");
      });
      const startedAt = Date.now();
      await lab.expectConverged();
      lab.note(`Caught up and compared in ${Math.round((Date.now() - startedAt) / 1000)} s`);
    },
  },
  {
    id: 7,
    name: "Replication slot lost",
    seconds: { quick: 5, full: 5 },
    async run(lab, seconds) {
      await lab.compose("stop", "connect");
      await lab.pool.query("SELECT pg_drop_replication_slot('searchsync_cdc')");
      // Nobody will ever hear about these changes.
      await lab.withTraffic(RATE, () => sleep(seconds * 1000));
      await lab.compose("up", "-d", "--no-deps", "--wait", "connect");
      const refused = await lab.tool("tools/setup/src/cli.ts").then(
        () => false,
        () => true,
      );
      if (!refused) throw new Error("Setup did not notice that the slot was lost");
      // The steps of the runbook.
      await lab.tool("tools/setup/src/recover.ts");
      const index = await nextIndex(lab);
      await lab.tool(REINDEXER, ["build", `--index=${index}`]);
      await lab.tool(REINDEXER, ["switch", `--index=${index}`]);
      await lab.expectConverged();
    },
  },
  {
    id: 8,
    name: "Messages duplicated and shuffled",
    seconds: { quick: 15, full: 60 },
    async run(lab, seconds) {
      await lab.withTraffic(RATE, async () => {
        await sleep(seconds * 1000);
        const messages = [
          ...(await lab.readNewest(DIRTY_LIVE, 100_000)),
          ...(await lab.readNewest(DIRTY_BULK, 100_000)),
        ];
        const again = [...messages, ...messages]
          .map((message) => ({ message, order: Math.random() }))
          .sort((a, b) => a.order - b.order)
          .map(({ message }) => dirtyMessage.parse(JSON.parse(message)));
        lab.note(`Sending ${again.length} old messages again, in random order`);
        for (let i = 0; i < again.length; i += 1_000) {
          await lab.publisher.publish(DIRTY_LIVE, again.slice(i, i + 1_000));
        }
      });
      await lab.expectConverged();
    },
  },
  {
    id: 9,
    name: "Largest category renamed under load",
    // Repeats the rename for this long. One rename of 200,000 products already takes a while.
    seconds: { quick: 20, full: 120 },
    async run(lab, seconds) {
      const probes: Promise<number>[] = [];
      let renaming = true;
      const probe = async () => {
        while (renaming) {
          probes.push(lab.timeToSearch());
          await sleep(200);
        }
      };
      const rename = async () => {
        for (const end = Date.now() + seconds * 1000; Date.now() < end; ) {
          const { rows } = await lab.pool.query<{ id: string }>(
            "SELECT coalesce(max(id), 0) AS id FROM pipeline.fanout_job",
          );
          const newest = rows[0]?.id;
          const category = await renameLargestCategory(lab);
          // The random writes add jobs too, so wait for this one.
          const itsJob = `pipeline.fanout_job WHERE scope = 'category' AND scope_id = $1 AND id > $2`;
          while ((await lab.count(itsJob, [category, newest])) === 0) await sleep(50);
          const index = indexerGroup(await lab.liveIndex());
          while (
            (await lab.count("pipeline.fanout_job WHERE finished_at IS NULL")) > 0 ||
            (await lab.lag(index, [DIRTY_BULK])) > 0
          ) {
            await sleep(50);
          }
        }
        renaming = false;
      };
      let times: number[] = [];
      await lab.withTraffic(RATE, async () => {
        await Promise.all([rename(), probe()]);
        times = await Promise.all(probes);
      });
      lab.note(`During the fan-out, live changes were searchable after ${summary(times)}`);
      if (times.length < 20) throw new Error("Too few measurements");
      if (percentile(times, 0.95) > 5_000) throw new Error("The target is a p95 below 5 s");
      await lab.expectConverged();
    },
  },
  {
    id: 10,
    name: "Document that breaks the mapping",
    seconds: { quick: 5, full: 5 },
    async run(lab, seconds) {
      // Longer than the 32,766 bytes that a keyword field accepts.
      const { rows } = await lab.pool.query<{ id: string }>(
        `WITH bad AS (INSERT INTO seller (name, rating) VALUES (repeat('x', 40000), 1) RETURNING id)
         INSERT INTO product (seller_id, title, description, price_minor, status)
         SELECT id, 'Refused', '', 1, 'active' FROM bad RETURNING seller_id AS id`,
      );
      await lab.withTraffic(RATE, () => sleep(seconds * 1000));
      await lab.expectConverged(1);
      lab.note("Fixing the seller name");
      await lab.pool.query("UPDATE seller SET name = 'Fixed' WHERE id = $1", [rows[0]?.id]);
      await lab.expectConverged(0);
    },
  },
  {
    id: 11,
    name: "Delete, then a very late old write",
    // Longer than index.gc_deletes, after which a real delete would be forgotten.
    seconds: { quick: 65, full: 180 },
    async run(lab, seconds) {
      const index = await lab.liveIndex();
      const { rows } = await lab.pool.query<{ id: string }>("SELECT max(id) AS id FROM product");
      const id = rows[0]?.id as string;
      const late = await prepareWrites(lab.pool, [id]);
      await lab.pool.query("DELETE FROM product WHERE id = $1", [id]);
      await lab.drain();
      await sleep(seconds * 1000);
      const [outcome] = await bulkWrite(lab.search, index, late);
      if (outcome?.kind !== "superseded") throw new Error(`The late write was ${outcome?.kind}`);
      await lab.expectConverged();
    },
  },
  {
    id: 12,
    name: "Reindex during heavy writes, with a crash in the middle",
    seconds: { quick: 5, full: 30 },
    async run(lab, seconds) {
      const index = await nextIndex(lab);
      await lab.withTraffic(RATE * 2, async () => {
        const crash = new AbortController();
        const build = lab.tool(
          REINDEXER,
          ["build", `--index=${index}`, "--max-rate=400"],
          crash.signal,
        );
        // Kill it during the backfill, not before.
        while (
          (await lab.count("pipeline.index_build WHERE index_name = $1 AND last_product_id > 0", [
            index,
          ])) === 0
        ) {
          await sleep(20);
        }
        crash.abort();
        await build.then(
          () => {
            throw new Error("The build finished before it could be killed");
          },
          () => lab.note("Killed the build during its backfill"),
        );
        await sleep(seconds * 1000);
        await lab.tool(REINDEXER, ["build", `--index=${index}`]);
        await lab.tool(REINDEXER, ["switch", `--index=${index}`]);
        await sleep(2_000);
      });
      if ((await lab.liveIndex()) !== index) throw new Error("The alias did not move");
      await lab.expectConverged();
    },
  },
  {
    id: 13,
    name: "Documents changed directly in OpenSearch",
    seconds: { quick: 0, full: 0 },
    async run(lab) {
      const index = await lab.liveIndex();
      const { rows } = await lab.pool.query<{ id: string }>(
        "SELECT id FROM product ORDER BY random() LIMIT 40",
      );
      const ids = rows.map((row) => row.id);
      for (const id of ids.slice(0, 20)) {
        await lab.search.update({ index, id, body: { doc: { title: "Altered" } } });
      }
      for (const id of ids.slice(20)) await lab.search.delete({ index, id });
      await lab.search.indices.refresh({ index });
      const before = await lab.count("pipeline.drift");
      await lab.tool("services/reconciler/src/main.ts", ["--once"]);
      const found = (await lab.count("pipeline.drift")) - before;
      lab.note(`The reconciler found ${found} of 40`);
      if (found !== 40) throw new Error(`Expected 40, found ${found}`);
      await lab.expectConverged();
    },
  },
  {
    id: 14,
    name: "Redpanda killed under load",
    seconds: { quick: 20, full: 60 },
    async run(lab, seconds) {
      await lab.withTraffic(RATE * 2, async () => {
        for (const end = Date.now() + seconds * 1000; Date.now() < end; ) {
          await sleep(5_000);
          await lab.compose("kill", "-s", "KILL", "redpanda");
          await lab.compose("up", "-d", "--no-deps", "--wait", "redpanda");
        }
      });
      await lab.expectConverged();
    },
  },
];
