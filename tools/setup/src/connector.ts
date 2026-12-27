import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import {
  CDC_PREFIX,
  CONNECTOR_NAME,
  PUBLICATION,
  REPLICATION_SLOT,
  type TableName,
  tableNames,
} from "@searchsync/contracts";
import { reason, waitFor } from "./wait.ts";

const keyColumns: Record<TableName, string> = {
  seller: "id",
  category: "id",
  product: "id",
  product_category: "product_id,category_id",
};

/** A reference that Connect itself resolves, from its own environment (see compose.yaml). */
const fromConnectEnv = (name: string): string => `\${env:${name}}`;

/** What Kafka Connect runs. Defaults are repeated here only where the pipeline depends on them. */
export const connectorConfig: Record<string, string> = {
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",

  // Connect may reach Postgres at another address than this process does. This also keeps the
  // password out of Kafka, where Connect stores this config.
  "database.hostname": fromConnectEnv("SOURCE_DB_HOST"),
  "database.port": fromConnectEnv("SOURCE_DB_PORT"),
  "database.dbname": fromConnectEnv("SOURCE_DB_NAME"),
  "database.user": fromConnectEnv("SOURCE_DB_USER"),
  "database.password": fromConnectEnv("SOURCE_DB_PASSWORD"),

  // Migrations create the publication and setup creates the slot. The connector owns neither.
  "plugin.name": "pgoutput",
  "publication.name": PUBLICATION,
  "publication.autocreate.mode": "disabled",
  "slot.name": REPLICATION_SLOT,
  "slot.drop.on.stop": "false",
  "table.include.list": tableNames.map((table) => `public.${table}`).join(","),

  // The first load goes through the reindex path instead (spec 6.8).
  "snapshot.mode": "no_data",

  // The key decides the partition, so all changes to one row stay in order.
  "message.key.columns": tableNames
    .map((table) => `public.${table}:${keyColumns[table]}`)
    .join(";"),
  "topic.prefix": CDC_PREFIX,
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
  "decimal.handling.mode": "string",
  "tombstones.on.delete": "false",

  // By default a TRUNCATE is skipped silently. The router has to see it, so that it can stop.
  "skipped.operations": "none",

  // How long new changes may wait before they are picked up. The default is 500 ms.
  "poll.interval.ms": "50",

  // Lets the slot move forward, and WAL be removed, while only other tables change.
  "heartbeat.interval.ms": "10000",
  "heartbeat.action.query": "UPDATE pipeline.heartbeat SET beat_at = now() WHERE id = 1",

  // Dirty messages never use these. Leaving them out keeps events small, whatever their length.
  "column.exclude.list": "public.product.title,public.product.description",

  // Stop on an event that cannot be handled. Skipping it would lose a change.
  "errors.tolerance": "none",
  "event.converting.failure.handling.mode": "fail",
};

interface State {
  state: string;
  trace?: string;
}

export interface ConnectorStatus {
  connector: State;
  tasks: State[];
}

const states = ({ connector, tasks }: ConnectorStatus): State[] => [connector, ...tasks];

export const isRunning = (status: ConnectorStatus): boolean =>
  status.tasks.length > 0 && states(status).every(({ state }) => state === "RUNNING");

/** The stack trace of the connector or task that failed, if one did. */
export function findFailure(status: ConnectorStatus): string | undefined {
  const failed = states(status).find(({ state }) => state === "FAILED");
  return failed && (failed.trace ?? "no stack trace");
}

export async function waitForConnect(connectUrl: string): Promise<void> {
  await waitFor(`Kafka Connect at ${connectUrl}`, () => request(connectUrl, "GET", "/connectors"));
}

// A restarted task can still show its old failure for a moment, and a broken one runs for a moment
// before it fails. So a state counts only once this many polls in a row, 1 s apart, agree.
const SETTLED_POLLS = 4;

/** Creates or updates the connector, and waits until its task runs and has stored an offset. */
export async function registerConnector(connectUrl: string): Promise<void> {
  const path = `/connectors/${CONNECTOR_NAME}`;
  const exists = await connectorExists(connectUrl);
  const { name: _, ...current } = exists
    ? ((await request(connectUrl, "GET", `${path}/config`)) as Record<string, string>)
    : {};
  const before = exists
    ? ((await request(connectUrl, "GET", `${path}/status`)) as ConnectorStatus)
    : undefined;
  // Only what is needed: a worker can keep streaming and yet be unable to save a change.
  if (!isDeepStrictEqual(current, connectorConfig)) {
    await request(connectUrl, "PUT", `${path}/config`, connectorConfig);
  }
  // Recovery stops the connector, and a new config does not start it again.
  if (before?.connector.state === "STOPPED" || before?.connector.state === "PAUSED") {
    await request(connectUrl, "PUT", `${path}/resume`);
  }
  // An unchanged config does not restart a task that failed earlier. This does, and only that.
  if (before && findFailure(before)) {
    await request(connectUrl, "POST", `${path}/restart?includeTasks=true&onlyFailed=true`);
  }

  let previous = "";
  let repeats = 0;
  const failure = await waitFor(`Connector ${CONNECTOR_NAME}`, async () => {
    const status = (await request(connectUrl, "GET", `${path}/status`)) as ConnectorStatus;
    const current = JSON.stringify(states(status).map(({ state }) => state));
    repeats = current === previous ? repeats + 1 : 1;
    previous = current;
    const failure = findFailure(status);
    if (repeats < SETTLED_POLLS || !(failure || isRunning(status))) {
      throw new Error(`states are ${current}`);
    }
    return failure;
  });
  if (failure) throw new Error(`Connector ${CONNECTOR_NAME} failed:\n${failure}`);

  // If the slot disappears later, Debezium fails loudly only if it has an offset. Without one it
  // creates a new slot, and as Connect starts before setup does, setup could not tell. The first
  // heartbeat stores an offset, even if no row changes.
  await waitFor("First offset of the connector", async () => {
    if ((await readStoredLsn(connectUrl)) === undefined) throw new Error("none stored yet");
  });
}

/** The WAL position that Connect has stored, or undefined if there is none. */
export async function readStoredLsn(connectUrl: string): Promise<string | undefined> {
  if (!(await connectorExists(connectUrl))) return undefined;
  const { offsets } = (await request(
    connectUrl,
    "GET",
    `/connectors/${CONNECTOR_NAME}/offsets`,
  )) as { offsets: { offset: { lsn?: number } }[] };
  const lsn = offsets[0]?.offset.lsn;
  return lsn === undefined ? undefined : String(lsn);
}

const connectorExists = async (connectUrl: string): Promise<boolean> =>
  ((await request(connectUrl, "GET", "/connectors")) as string[]).includes(CONNECTOR_NAME);

/** Stops the connector and forgets its position. Does nothing if there is no connector. */
export async function forgetPosition(connectUrl: string): Promise<void> {
  if (!(await connectorExists(connectUrl))) return;
  const path = `/connectors/${CONNECTOR_NAME}`;
  await request(connectUrl, "PUT", `${path}/stop`);
  await waitFor(`Connector ${CONNECTOR_NAME} to stop`, async () => {
    const status = (await request(connectUrl, "GET", `${path}/status`)) as ConnectorStatus;
    if (status.connector.state !== "STOPPED" || status.tasks.length > 0) {
      throw new Error(`it is ${status.connector.state} with ${status.tasks.length} tasks`);
    }
  });
  await request(connectUrl, "DELETE", `${path}/offsets`);
}

/** Every request here can safely be repeated. */
async function request(
  connectUrl: string,
  method: string,
  path: string,
  body?: unknown,
): Promise<unknown> {
  const deadline = Date.now() + 120_000;
  for (;;) {
    let response: Response;
    let text: string;
    try {
      response = await fetch(new URL(path, connectUrl), {
        method,
        headers: { "content-type": "application/json" },
        body: body === undefined ? null : JSON.stringify(body),
        signal: AbortSignal.timeout(30_000),
      });
      text = await response.text();
    } catch (error) {
      // Connect can stall for a while after Kafka was away.
      const timedOut = error instanceof Error && error.name === "TimeoutError";
      if (timedOut && Date.now() < deadline) continue;
      const hint = timedOut ? ". Kafka Connect is stuck, restart it (docs/RUNBOOK.md)" : "";
      throw new Error(`${method} ${path} failed: ${reason(error)}${hint}`, { cause: error });
    }
    if (response.ok) return text === "" ? undefined : JSON.parse(text);
    // Connect answers 409 while it rebalances, as it does just after a start or a new connector.
    if (response.status !== 409 || Date.now() > deadline) {
      throw new Error(`${method} ${path} answered ${response.status}: ${text}`);
    }
    await sleep(1_000);
  }
}
