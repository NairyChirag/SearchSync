import { parseArgs } from "node:util";
import { loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createLog, errorText } from "@searchsync/kafka";
import { serveMetrics } from "@searchsync/metrics";
import { createSearchClient } from "@searchsync/search";
import { runIndexer } from "./index.ts";
import { readActiveIndexes, superviseIndexes } from "./supervisor.ts";

// Without --index, it follows pipeline.index_build and keeps every active index up to date.
const { values } = parseArgs({ options: { index: { type: "string" } } });

const config = loadConfig();
const log = createLog("indexer");
const pool = createPool(config.DATABASE_URL);
const search = createSearchClient(config.OPENSEARCH_URL);
serveMetrics(config.METRICS_PORT);
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());

const runIndex = (index: string, signal: AbortSignal) =>
  runIndexer({ pool, search, brokers: config.KAFKA_BROKERS, index, log, signal });

try {
  if (values.index !== undefined) {
    await runIndex(values.index, stop.signal);
  } else {
    await superviseIndexes({
      readActive: () => readActiveIndexes(pool),
      runIndex,
      log,
      signal: stop.signal,
    });
  }
  log("info", "Stopped");
} catch (error) {
  log("error", "The indexer cannot continue", { error: errorText(error) });
  process.exitCode = 1;
} finally {
  await search.close();
  await pool.end();
}
// A Kafka client that failed to connect would keep the process alive, and nothing would restart it.
process.exit();
