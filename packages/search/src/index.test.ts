/** Failures of a whole bulk request, from a stand-in server that answers what we tell it to. */
import { createServer, type RequestListener, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Client } from "@opensearch-project/opensearch";
import type { VersionedWrite } from "@searchsync/versioning";
import { afterEach, expect, test } from "vitest";
import {
  bulkWrite,
  createSearchClient,
  IndexMissingError,
  SearchUnavailableError,
} from "./index.ts";

let server: Server | undefined;

afterEach(() => {
  server?.closeAllConnections();
  server?.close();
  server = undefined;
});

async function serve(listener: RequestListener, port = 0): Promise<string> {
  const started = createServer(listener);
  server = started;
  await new Promise<void>((resolve) => started.listen(port, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(started.address() as AddressInfo).port}`;
}

/** Answers every request with `status` and counts them. */
async function answering(status: number, body: unknown, port = 0) {
  const requests = { count: 0 };
  const url = await serve((_request, response) => {
    requests.count += 1;
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify(body));
  }, port);
  return { client: createSearchClient(url), requests };
}

const write = (productId: string): VersionedWrite => ({
  productId,
  version: "1",
  document: { product_id: productId, deleted: true, deleted_at: "2026-01-01T00:00:00.000Z" },
});
const writes = [write("1"), write("2")];

const failure = (type: string, status: number) => ({
  error: { type, reason: "why", root_cause: [{ type, reason: "why" }] },
  status,
});

test.each([500, 502, 503, 504])("a request-level %i means unavailable", async (status) => {
  const { client, requests } = await answering(status, failure("some_exception", status));
  await expect(bulkWrite(client, "products_v1", writes)).rejects.toThrow(SearchUnavailableError);
  expect(requests.count, "no retries").toBe(1);
});

test("a request-level 429 throttles every item", async () => {
  const { client, requests } = await answering(429, failure("rejected_execution_exception", 429));
  const retry = {
    kind: "retry",
    throttled: true,
    reason: expect.stringContaining("rejected_execution_exception"),
  };
  expect(await bulkWrite(client, "products_v1", writes)).toEqual([retry, retry]);
  expect(requests.count, "no retries").toBe(1);
});

test("a request-level 400 is a bug, not an outage and not a bad document", async () => {
  const { client } = await answering(400, failure("illegal_argument_exception", 400));
  const error = await bulkWrite(client, "products_v1", writes).catch((e) => e);
  expect(error).toBeInstanceOf(Error);
  expect(error).not.toBeInstanceOf(SearchUnavailableError);
});

test("a refused connection means unavailable, and the same client recovers", async () => {
  const url = await serve(() => {});
  await new Promise((resolve) => server?.close(resolve));
  const client = createSearchClient(url);
  await expect(bulkWrite(client, "products_v1", writes)).rejects.toThrow(SearchUnavailableError);

  const items = writes.map(() => ({ index: { _index: "products_v1", status: 201 } }));
  await answering(200, { errors: false, items }, Number(new URL(url).port));
  expect(await bulkWrite(client, "products_v1", writes)).toEqual([
    { kind: "written" },
    { kind: "written" },
  ]);
});

test("a connection lost halfway through the answer means unavailable", async () => {
  const url = await serve((_request, response) => {
    response.writeHead(200, { "content-type": "application/json", "content-length": "1000" });
    response.write('{"items":', () => response.destroy());
  });
  await expect(bulkWrite(createSearchClient(url), "products_v1", writes)).rejects.toThrow(
    SearchUnavailableError,
  );
});

test("no answer in time means unavailable", async () => {
  const url = await serve(() => {});
  const client = new Client({ node: url, maxRetries: 0, requestTimeout: 50 });
  await expect(bulkWrite(client, "products_v1", writes)).rejects.toThrow(SearchUnavailableError);
});

test("a missing index is reported even if only some items say so", async () => {
  const { client } = await answering(200, {
    errors: true,
    items: [
      { index: { _index: "products_v1", status: 201 } },
      { index: { _index: "products_v1", ...failure("index_not_found_exception", 404) } },
    ],
  });
  await expect(bulkWrite(client, "products_v1", writes)).rejects.toThrow(IndexMissingError);
});

test("sends nothing for no writes, or to the search alias", async () => {
  const { client, requests } = await answering(200, {});
  expect(await bulkWrite(client, "products_v1", [])).toEqual([]);
  await expect(bulkWrite(client, "products", writes)).rejects.toThrow(/alias/);
  expect(requests.count).toBe(0);
});
