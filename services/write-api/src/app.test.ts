import type { Pool } from "pg";
import { expect, test } from "vitest";
import { buildApp } from "./app.ts";

// Fails the test's request with a 500 if anything invalid gets as far as the database.
const app = buildApp({} as Pool);

const product = {
  seller_id: "1",
  title: "Lamp",
  description: "",
  price_minor: 100,
  status: "active",
};

test.each([
  ["POST", "/sellers", { name: "", rating: 4 }, "name"],
  ["POST", "/sellers", { name: "x".repeat(201), rating: 4 }, "name"],
  ["POST", "/sellers", { name: "a\0b", rating: 4 }, "name"],
  ["POST", "/sellers", { name: "A", rating: 4.55 }, "rating"],
  ["POST", "/sellers", { name: "A", rating: 5.1 }, "rating"],
  ["POST", "/sellers", { name: "A" }, "rating"],
  ["PATCH", "/sellers/1", {}, ""],
  ["PATCH", "/sellers/1", { nmae: "A" }, ""],
  ["PATCH", "/sellers/1", { id: "2" }, ""],
  ["PATCH", "/categories/1", { parent_id: 2 }, "parent_id"],
  ["POST", "/products", { ...product, seller_id: "9223372036854775808" }, "seller_id"],
  ["POST", "/products", { ...product, price_minor: -1 }, "price_minor"],
  ["POST", "/products", { ...product, price_minor: 1.5 }, "price_minor"],
  ["POST", "/products", { ...product, price_minor: 2 ** 53 }, "price_minor"],
  ["POST", "/products", { ...product, status: "sold" }, "status"],
  ["POST", "/products", { ...product, category_ids: ["1", "x"] }, "category_ids.1"],
  ["GET", "/products/abc", undefined, "id"],
  ["DELETE", "/products/-1", undefined, "id"],
  ["PATCH", "/products/01", { title: "A" }, "id"],
] as const)("%s %s with %j is refused", async (method, url, payload, path) => {
  const response = await app.inject({ method, url, payload });
  expect(response.statusCode).toBe(400);
  expect(response.json()).toMatchObject({ error: "invalid_request", issues: [{ path }] });
});

test("malformed JSON is a 400 and an unknown route a 404", async () => {
  const malformed = await app.inject({
    method: "POST",
    url: "/sellers",
    headers: { "content-type": "application/json" },
    payload: "{",
  });
  expect(malformed.statusCode).toBe(400);
  expect(malformed.json().error).toBe("invalid_request");
  expect((await app.inject("/nothing")).statusCode).toBe(404);
});

test("an unexpected error is a 500 that does not leak details", async () => {
  const response = await app.inject("/sellers/1");
  expect(response.statusCode).toBe(500);
  expect(response.json()).toEqual({ error: "internal", message: "Something went wrong" });
});

test("health reports an unreachable database", async () => {
  const query = () => Promise.reject(new Error("connection refused"));
  const response = await buildApp({ query } as unknown as Pool).inject("/healthz");
  expect(response.statusCode).toBe(503);
});
