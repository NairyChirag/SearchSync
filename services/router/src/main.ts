import { loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createLog, errorText } from "@searchsync/kafka";
import { runRouter } from "./index.ts";

const config = loadConfig();
const log = createLog("router");
const pool = createPool(config.DATABASE_URL);
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());

try {
  await runRouter({ pool, brokers: config.KAFKA_BROKERS, log, signal: stop.signal });
  log("info", "Stopped");
} catch (error) {
  log("error", "The router cannot continue", { error: errorText(error) });
  process.exitCode = 1;
} finally {
  await pool.end();
}
// A Kafka client that failed to connect would keep the process alive, and nothing would restart it.
process.exit();
