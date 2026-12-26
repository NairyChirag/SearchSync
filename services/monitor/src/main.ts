import { setTimeout as sleep } from "node:timers/promises";
import { loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createLagReader, createLog, errorText, type LagReader } from "@searchsync/kafka";
import { Gauge, Histogram, serveMetrics } from "@searchsync/metrics";
import { createSearchClient } from "@searchsync/search";
import { Canary, createSources, refresh } from "./index.ts";

const REFRESH_MS = 5_000;
const CANARY_MS = 5_000;

const config = loadConfig();
const log = createLog("monitor");
const pool = createPool(config.DATABASE_URL);
const search = createSearchClient(config.OPENSEARCH_URL);
const stop = new AbortController();
const { signal } = stop;
for (const name of ["SIGINT", "SIGTERM"] as const) process.once(name, () => stop.abort());

const freshness = new Histogram({
  name: "searchsync_freshness_seconds",
  help: "From a commit in Postgres until a search finds the change",
  buckets: [0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 30, 60, 300, 900],
});
const canary = new Canary(pool, search, (seconds) => freshness.observe(seconds));
new Gauge({
  name: "searchsync_canary_waiting_seconds",
  help: "How long the latest change of the canary has not been searchable",
  collect() {
    this.set(canary.waitingSeconds);
  },
});

// Connects when first needed: the monitor must start, and report, while Kafka is down.
let reader: Promise<LagReader> | undefined;
const sources = createSources({
  pool,
  search,
  connectUrl: config.CONNECT_URL,
  lag: () => {
    reader ??= createLagReader(config.KAFKA_BROKERS, log).catch((error) => {
      reader = undefined;
      throw error;
    });
    return reader;
  },
});

const server = serveMetrics(config.METRICS_PORT ?? 9100);

const every = async (ms: number, name: string, work: () => Promise<void>): Promise<void> => {
  while (!signal.aborted) {
    await work().catch((error) => log("warn", `${name} failed`, { error: errorText(error) }));
    await sleep(ms, undefined, { signal }).catch(() => {});
  }
};
await Promise.all([
  every(CANARY_MS, "The canary", () => canary.measure(signal)),
  every(REFRESH_MS, "Refreshing", () =>
    refresh(sources, (source, error) =>
      log("warn", "Cannot read a source", { source, error: errorText(error) }),
    ),
  ),
]);

server?.close();
process.exit();
