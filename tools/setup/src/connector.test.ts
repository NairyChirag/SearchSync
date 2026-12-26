import { tableNames } from "@searchsync/contracts";
import { expect, test } from "vitest";
import { type ConnectorStatus, connectorConfig, findFailure, isRunning } from "./connector.ts";

const status = (connector: string, ...tasks: string[]): ConnectorStatus => ({
  connector: { state: connector },
  tasks: tasks.map((state) => ({ state, trace: `trace of a ${state} task` })),
});

test("runs only when the connector and its task run", () => {
  expect(isRunning(status("RUNNING", "RUNNING"))).toBe(true);
  expect(isRunning(status("RUNNING"))).toBe(false);
  expect(isRunning(status("RUNNING", "UNASSIGNED"))).toBe(false);
  expect(isRunning(status("UNASSIGNED", "RUNNING"))).toBe(false);
});

// Connect keeps calling the connector RUNNING after its task has failed.
test("finds the trace of a failed task in a running connector", () => {
  expect(findFailure(status("RUNNING", "FAILED"))).toBe("trace of a FAILED task");
  expect(findFailure(status("RUNNING", "RUNNING"))).toBeUndefined();
  expect(findFailure(status("FAILED"))).toBe("no stack trace");
});

test("captures and keys every domain table, and nothing else", () => {
  const captured = connectorConfig["table.include.list"]?.split(",");
  const keyed = connectorConfig["message.key.columns"]?.split(";").map((key) => key.split(":")[0]);

  expect(captured).toEqual(tableNames.map((table) => `public.${table}`));
  expect(keyed).toEqual(captured);
});

test("contains no password", () => {
  expect(connectorConfig["database.password"]).toBe("$" + "{env:SOURCE_DB_PASSWORD}");
});
