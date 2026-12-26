import { createServer, type RequestListener, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Client } from "@opensearch-project/opensearch";
import type { FastifyInstance } from "fastify";
import { afterEach, beforeEach, expect, test } from "vitest";
import { buildApp } from "./app.ts";
import { encodeCursor } from "./request.ts";

// Stands in for OpenSearch, with the real client in between, so real timeouts are tested.
let server: Server;
let client: Client;
let app: FastifyInstance;
let answer: RequestListener;
let requests: { url: string | undefined; body: string }[];
let time: number;

const empty = {
  hits: { total: { value: 0 }, hits: [] },
  aggregations: {
    statuses: { buckets: [] },
    sellers: { buckets: [] },
    categories: { buckets: [] },
  },
};
const respond =
  (status: number, body: object): RequestListener =>
  (_request, response) => {
    response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
  };

beforeEach(async () => {
  requests = [];
  time = 0;
  answer = respond(200, empty);
  server = createServer(async (request, response) => {
    let body = "";
    for await (const chunk of request) body += chunk;
    requests.push({ url: request.url, body });
    answer(request, response);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  client = new Client({ node: `http://127.0.0.1:${(server.address() as AddressInfo).port}` });
  app = buildApp(client, {
    timeoutMs: 100,
    breaker: { failureThreshold: 2, openMs: 5_000, now: () => time },
  });
});

afterEach(async () => {
  await client.close();
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});

test.each([
  ["status=sold", "status"],
  ["seller_id=x", "seller_id"],
  ["category_id=1&category_id=2", "category_id"],
  ["price_min=", "price_min"],
  ["price_min=0x10", "price_min"],
  ["price_max=9007199254740992", "price_max"],
  ["price_min=2&price_max=1", "price_min"],
  ["min_rating=5.1", "min_rating"],
  ["sort=title", "sort"],
  ["sort=relevance&order=asc", "order"],
  ["size=0", "size"],
  ["size=101", "size"],
  ["cursor=abc", "cursor"],
  [`cursor=${encodeCursor(["price", "asc", 1, "1"])}`, "cursor"],
  [`q=${"x".repeat(201)}`, "q"],
  ["prize_min=1", ""],
])("?%s is refused without asking OpenSearch", async (query, path) => {
  const response = await app.inject(`/search?${query}`);
  expect(response.statusCode).toBe(400);
  expect(response.json()).toMatchObject({ error: "invalid_request", issues: [{ path }] });
  expect(requests).toEqual([]);
});

test("asks the alias, refuses partial results and passes the text only as match text", async () => {
  const response = await app.inject({ url: "/search", query: { q: 'title:x* OR "' } });
  expect(response.statusCode).toBe(200);
  expect(response.json()).toEqual({
    total: 0,
    hits: [],
    next_cursor: null,
    facets: { statuses: [], sellers: [], categories: [] },
  });
  expect(requests[0]?.url).toBe("/products/_search?allow_partial_search_results=false");
  const { query } = JSON.parse(requests[0]?.body ?? "");
  expect(query.bool.must).toMatchObject({ multi_match: { query: 'title:x* OR "' } });
});

const stallsBeforeHeaders: RequestListener = () => {};
const stallsInBody: RequestListener = (_request, response) => {
  response.writeHead(200, { "content-type": "application/json" }).write('{"hits":');
};
test.each([
  ["no answer", stallsBeforeHeaders],
  ["an answer that never ends", stallsInBody],
  ["a lost connection", ((request) => request.socket.destroy()) as RequestListener],
  ["a 503", respond(503, { error: "search_phase_execution_exception" })],
  ["a 429", respond(429, { error: "rejected" })],
  ["a missing alias", respond(404, { error: "index_not_found_exception" })],
])("%s is a quick 503, tried once", async (_name, listener) => {
  answer = listener;
  const started = performance.now();
  const response = await app.inject("/search");
  expect(performance.now() - started).toBeLessThan(1_000);
  expect(response.statusCode).toBe(503);
  expect(response.headers["retry-after"]).toBe("1");
  expect(response.json().error).toBe("search_unavailable");
  expect(requests).toHaveLength(1);
});

test("the breaker stops asking, then recovers through one probe", async () => {
  answer = respond(503, {});
  await app.inject("/search");
  await app.inject("/search");
  expect((await app.inject("/healthz")).json()).toEqual({ status: "ok", breaker: "open" });

  time = 1_500;
  const refused = await app.inject("/search");
  expect(refused.statusCode).toBe(503);
  expect(refused.headers["retry-after"]).toBe("4");
  expect(requests).toHaveLength(2);

  time = 5_000;
  answer = respond(200, empty);
  const statuses = await Promise.all(
    Array.from({ length: 5 }, async () => (await app.inject("/search")).statusCode),
  );
  expect(statuses.sort()).toEqual([200, 503, 503, 503, 503]);
  expect(requests).toHaveLength(3);
  expect((await app.inject("/search")).statusCode).toBe(200);
});

test("a request OpenSearch refuses is our bug: a 500 that does not open the breaker", async () => {
  answer = respond(400, { error: "parsing_exception" });
  for (let i = 0; i < 3; i++) {
    const response = await app.inject("/search");
    expect(response.statusCode).toBe(500);
    expect(response.body).not.toContain("parsing_exception");
  }
  expect(requests).toHaveLength(3);
  const cursor = encodeCursor(["price", "asc", 1.5, "1"]);
  expect((await app.inject(`/search?sort=price&cursor=${cursor}`)).statusCode).toBe(400);
});
