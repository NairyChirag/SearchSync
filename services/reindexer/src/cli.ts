import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import { FIRST_INDEX, loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createSearchClient } from "@searchsync/search";
import { errorText, type Log, type ReindexDeps } from "./deps.ts";
import {
  abandon,
  build,
  connectTopics,
  firstLoad,
  type IndexStatus,
  readStatus,
  retire,
  rollback,
  switchTo,
} from "./index.ts";

const USAGE = `Usage: npm run reindex -- <command>

  first-load                 Build ${FIRST_INDEX} and make it live, unless an index is live
  build --index=<name>       Create and fill an index. Run it again to resume
  switch --index=<name>      Check the index and point searches at it
  rollback                   Switch back to the index that was live before
  retire --index=<name>      Delete an earlier live index
  abandon --index=<name>     Delete an index that never went live
  status                     Show every index

build and first-load:
  --mapping=<file.json>      Settings and mappings of the new index (default: those of products_v1)
  --max-rate=<n>             Copy at most this many products per second
  --expected-rate=<n>        Products per second for the time estimate (default: 1000)
  --ignore-retention         Start even if the estimate does not fit in the topic retention
switch, rollback and first-load:
  --timeout-minutes=<n>      How long to wait for the indexer to catch up (default: 10)
  --allow-parked             Accept products that the index refuses
retire:
  --force                    Do not wait until 24 hours after the switch`;

function readArguments() {
  try {
    const { values, positionals } = parseArgs({
      allowPositionals: true,
      options: {
        index: { type: "string" },
        mapping: { type: "string" },
        "max-rate": { type: "string" },
        "expected-rate": { type: "string" },
        "ignore-retention": { type: "boolean" },
        "timeout-minutes": { type: "string" },
        "allow-parked": { type: "boolean" },
        force: { type: "boolean" },
      },
    });
    if (positionals.length !== 1) throw new Error("Expected one command");
    const minutes = positiveNumber("timeout-minutes", values["timeout-minutes"]);
    return {
      command: positionals[0] as string,
      index: values.index,
      mapping: values.mapping,
      force: values.force,
      buildOptions: {
        maxRate: positiveNumber("max-rate", values["max-rate"]),
        expectedRate: positiveNumber("expected-rate", values["expected-rate"]),
        ignoreRetention: values["ignore-retention"],
      },
      switchOptions: {
        catchUpTimeoutMs: minutes === undefined ? undefined : minutes * 60_000,
        allowParked: values["allow-parked"],
      },
    };
  } catch (error) {
    return exitWithUsage((error as Error).message);
  }
}

function positiveNumber(name: string, text: string | undefined): number | undefined {
  if (text === undefined) return undefined;
  const value = Number(text);
  if (!(value > 0 && Number.isFinite(value))) throw new Error(`--${name} must be above zero`);
  return value;
}

function exitWithUsage(problem: string): never {
  console.error(`${problem}\n\n${USAGE}`);
  process.exit(2);
}

const args = readArguments();
const { command, buildOptions, switchOptions } = args;
const index = (): string => args.index ?? exitWithUsage(`${command} needs --index`);
const definition = async () =>
  args.mapping === undefined ? undefined : JSON.parse(await readFile(args.mapping, "utf8"));

const commands: Record<string, (deps: ReindexDeps) => Promise<unknown>> = {
  "first-load": async (deps) =>
    firstLoad(deps, { ...buildOptions, ...switchOptions, definition: await definition() }),
  build: async (deps) =>
    build(deps, { ...buildOptions, index: index(), definition: await definition() }),
  switch: (deps) => switchTo(deps, index(), switchOptions),
  rollback: (deps) => rollback(deps, switchOptions),
  retire: (deps) => retire(deps, index(), { force: args.force }),
  abandon: (deps) => abandon(deps, index()),
  status: async (deps) => printStatus(await readStatus(deps)),
};

function printStatus(statuses: IndexStatus[]): void {
  if (statuses.length === 0) console.log("There are no indexes yet");
  for (const { index, state, hasAlias, productsWritten, lag, inUse, backfill } of statuses) {
    const parts = [`${index}: ${state}${hasAlias ? ", serves searches" : ""}`];
    parts.push(`${productsWritten} products written by the backfill`);
    if (backfill) {
      const { remaining, productsPerSecond, secondsLeft } = backfill;
      parts.push(`${remaining} left at ${productsPerSecond.toFixed(0)}/s`);
      parts.push(
        secondsLeft === null
          ? "no progress right now"
          : `done in about ${Math.ceil(secondsLeft / 60)} min`,
      );
    }
    if (lag !== null)
      parts.push(`${lag} messages behind, ${inUse ? "being consumed" : "NOT being consumed"}`);
    console.log(parts.join("; "));
  }
}

const run = commands[command] ?? exitWithUsage(`Unknown command ${command}`);
const log: Log = (level, message, fields = {}) =>
  console.log(
    JSON.stringify({
      time: new Date().toISOString(),
      level,
      service: "reindexer",
      message,
      ...fields,
    }),
  );
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => stop.abort(new Error(`Stopped by ${signal}. Run it again to resume`)));
}

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const search = createSearchClient(config.OPENSEARCH_URL);
try {
  const topics = await connectTopics(config.KAFKA_BROKERS, log);
  try {
    await run({ pool, search, topics, log, signal: stop.signal });
  } finally {
    await topics.close();
  }
} catch (error) {
  log("error", "Failed", { error: errorText(stop.signal.aborted ? stop.signal.reason : error) });
  process.exitCode = 1;
} finally {
  await search.close();
  await pool.end();
}
