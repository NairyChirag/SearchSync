import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { loadConfig } from "@searchsync/contracts";
import { Lab } from "./lab.ts";
import { summary } from "./numbers.ts";

// npm run bench -- [--seconds=60] [--rate=500] [--reindex] [--no-renames]   Needs a running stack.
const { values } = parseArgs({
  options: {
    seconds: { type: "string", default: "60" },
    rate: { type: "string", default: "500" },
    reindex: { type: "boolean", default: false },
    "no-renames": { type: "boolean", default: false },
  },
});
const seconds = Number(values.seconds);
const rate = Number(values.rate);
const lab = await Lab.connect(loadConfig());

/** Changes a product every 200 ms while `during` runs, and times how long each stays invisible. */
async function measureFreshness(during: () => Promise<void>): Promise<number[]> {
  const probes: Promise<number>[] = [];
  let running = true;
  const probe = async () => {
    while (running) {
      probes.push(lab.timeToSearch());
      await sleep(200);
    }
  };
  const work = during().finally(() => {
    running = false;
  });
  await Promise.all([work, probe()]);
  return Promise.all(probes);
}

/** Searches through the search API without a pause. */
async function searchUntil(done: () => boolean): Promise<{ ms: number[]; failed: number }> {
  const words = ["speaker", "lamp", "garden", "steel", "travel", "kitchen", "blue", "classic"];
  const ms: number[] = [];
  let failed = 0;
  while (!done()) {
    const startedAt = performance.now();
    const word = words[ms.length % words.length];
    const ok = await fetch(`http://127.0.0.1:13002/search?q=${word}&size=20`).then(
      async (response) => {
        await response.arrayBuffer();
        return response.ok;
      },
      () => false,
    );
    if (!ok) failed++;
    ms.push(Math.round(performance.now() - startedAt));
  }
  return { ms, failed };
}

const products = await lab.count("product");
console.log(`${products} products, ${rate} changes/s, ${seconds} s`);

const readRows = async (): Promise<number> => {
  const { rows } = await lab.pool.query<{ n: string }>(
    "SELECT sum(seq_tup_read + coalesce(idx_tup_fetch, 0)) AS n FROM pg_stat_user_tables",
  );
  return Number(rows[0]?.n);
};

let stop = false;
const searches = searchUntil(() => stop);
let committed = 0;
const readBefore = await readRows();
const startedAt = Date.now();
const freshness = await measureFreshness(async () => {
  const renames = !values["no-renames"];
  const work = async () => {
    if (values.reindex) {
      const index = `products_v${(await lab.count("pipeline.index_build")) + 1}`;
      const reindexer = "services/reindexer/src/cli.ts";
      const buildAt = Date.now();
      await lab.tool(reindexer, ["build", `--index=${index}`]);
      const built = (Date.now() - buildAt) / 1000;
      lab.note(
        `Built ${index} in ${built.toFixed(0)} s, ${(products / built).toFixed(0)} products/s`,
      );
      await lab.tool(reindexer, ["switch", `--index=${index}`]);
      lab.note(`Switched to ${index}`);
      await sleep(5_000);
    } else await sleep(seconds * 1000);
  };
  committed = await lab.withTraffic(rate, work, { renames });
});
const elapsed = (Date.now() - startedAt) / 1000;
stop = true;
const { ms, failed } = await searches;

console.log(`Changes:   ${(committed / elapsed).toFixed(0)}/s committed`);
console.log(`Freshness: ${summary(freshness)}`);
console.log(`Searches:  ${summary(ms)}, ${failed} failed`);
console.log(
  `Postgres:  ${(((await readRows()) - readBefore) / elapsed).toFixed(0)} rows read/s in all`,
);
await lab.expectConverged();
await lab.close();
process.exit();
