import { parseArgs } from "node:util";
import { FIRST_INDEX, loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createLog, errorText } from "@searchsync/kafka";
import { createSearchClient } from "@searchsync/search";
import { runIndexer } from "./index.ts";

const { values } = parseArgs({ options: { index: { type: "string", default: FIRST_INDEX } } });

const config = loadConfig();
const log = createLog("indexer");
const pool = createPool(config.DATABASE_URL);
const search = createSearchClient(config.OPENSEARCH_URL);
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());

try {
  await runIndexer({
    pool,
    search,
    brokers: config.KAFKA_BROKERS,
    index: values.index,
    log,
    signal: stop.signal,
  });
  log("info", "Stopped");
} catch (error) {
  log("error", "The indexer cannot continue", { error: errorText(error) });
  process.exitCode = 1;
} finally {
  await search.close();
  await pool.end();
}
