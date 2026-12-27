import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { loadConfig } from "@searchsync/contracts";
import { Lab } from "./lab.ts";

/**
 * What the pipeline costs Postgres: the same writes without it, with it, and with a pass of the
 * reconciler as well. Needs a running stack.
 *
 *   npm run bench:reads -- [--seconds=60] [--rate=500] [--no-renames]
 */
const { values } = parseArgs({
  options: {
    seconds: { type: "string", default: "60" },
    rate: { type: "string", default: "500" },
    "no-renames": { type: "boolean", default: false },
  },
});
const seconds = Number(values.seconds);
const rate = Number(values.rate);
const lab = await Lab.connect(loadConfig());

// The reconciler comes last, because it reads all the time while it checks, whatever is written.
const PIPELINE = ["connect", "router", "fanout", "indexer", "monitor"];
const RECONCILER = "reconciler";
/** An idle Postgres connection reports what it counted after 10 seconds. */
const STATISTICS_DELAY_MS = 11_000;

interface Usage {
  cpuSeconds: number;
  rows: number;
  /** Pages of 8 kB, from its own memory or not. */
  pages: number;
  /** Pages that were not in its own memory. */
  misses: number;
}

async function readCpuSeconds(): Promise<number> {
  const stat = await lab.compose("exec", "-T", "postgres", "cat", "/sys/fs/cgroup/cpu.stat");
  const microseconds = /^usage_usec (\d+)$/m.exec(stat)?.[1];
  if (!microseconds) throw new Error("Cannot read the CPU time of Postgres");
  return Number(microseconds) / 1e6;
}

async function readStatistics(): Promise<Omit<Usage, "cpuSeconds">> {
  await sleep(STATISTICS_DELAY_MS);
  const { rows } = await lab.pool.query<Record<"rows" | "hits" | "misses", string>>(
    `SELECT (SELECT sum(seq_tup_read + coalesce(idx_tup_fetch, 0)) FROM pg_stat_user_tables) AS rows,
            blks_hit AS hits, blks_read AS misses
     FROM pg_stat_database WHERE datname = current_database()`,
  );
  const [row] = rows;
  if (!row) throw new Error("Postgres has no statistics");
  const misses = Number(row.misses);
  return { rows: Number(row.rows), pages: Number(row.hits) + misses, misses };
}

/** Runs the writes, waits until `settled`, and reports what Postgres did in that time. */
async function measure(name: string, settled: () => Promise<void>): Promise<void> {
  const before = await readStatistics();
  const cpuBefore = await readCpuSeconds();
  const startedAt = Date.now();
  const committed = await lab.withTraffic(rate, () => sleep(seconds * 1000), {
    renames: !values["no-renames"],
  });
  const writing = (Date.now() - startedAt) / 1000;
  await settled();
  const elapsed = (Date.now() - startedAt) / 1000;
  const cpu = (await readCpuSeconds()) - cpuBefore;
  const after = await readStatistics();
  const perChange = (total: number) => (total / committed).toFixed(1);
  console.log(
    `${name}: ${(committed / writing).toFixed(0)} changes/s, done after ${elapsed.toFixed(0)} s. ` +
      `${(cpu / elapsed).toFixed(2)} cores, ${((cpu * 1000) / committed).toFixed(2)} ms CPU, ` +
      `${perChange(after.rows - before.rows)} rows, ${perChange(after.pages - before.pages)} pages ` +
      `and ${perChange(after.misses - before.misses)} misses per change`,
  );
}

const nothing = async () => {};
try {
  await lab.compose("stop", RECONCILER, ...PIPELINE);
  await measure("Writes only", nothing);
  await lab.compose("start", ...PIPELINE);
  await lab.drain();
  await measure("With the pipeline", () => lab.drain());
  await lab.compose("start", RECONCILER);
  await measure("And the reconciler", () => lab.drain());
} finally {
  await lab.compose("start", RECONCILER, ...PIPELINE);
}
await lab.expectConverged();
await lab.close();
process.exit();
