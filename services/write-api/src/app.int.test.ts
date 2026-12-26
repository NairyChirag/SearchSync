import type { FastifyInstance } from "fastify";
import type { Pool } from "pg";
import { beforeEach, expect, test } from "vitest";
import { queryValue, usePostgres } from "../../../tests/support/postgres.ts";
import { buildApp } from "./app.ts";

const postgres = usePostgres();
let pool: Pool;
let app: FastifyInstance;

beforeEach(async () => {
  ({ pool } = await postgres.migratedDatabase());
  app = buildApp(pool);
});

type Method = "GET" | "POST" | "PATCH" | "DELETE";
async function call(method: Method, url: string, payload?: object) {
  const response = await app.inject({ method, url, payload });
  return { status: response.statusCode, body: response.body ? response.json() : undefined };
}

async function create(path: string, payload: object): Promise<string> {
  const { status, body } = await call("POST", path, payload);
  expect(status).toBe(201);
  return body.id;
}
const createSeller = () => create("/sellers", { name: "Acme", rating: 4.5 });
const createCategory = (name: string, parent_id: string | null = null) =>
  create("/categories", { name, parent_id });
const createProduct = async (category_ids?: string[]) =>
  create("/products", { ...lamp, seller_id: await createSeller(), category_ids });
const lamp = { title: "Lamp", description: "Warm", price_minor: 2_599, status: "active" };

const links = async (productId: string) =>
  (
    await pool.query(
      "SELECT category_id, row_version FROM product_category WHERE product_id = $1 ORDER BY 1",
      [productId],
    )
  ).rows;

test("sellers: create, read, update in part, delete", async () => {
  const id = await createSeller();
  expect(await call("GET", `/sellers/${id}`)).toEqual({
    status: 200,
    body: { id, name: "Acme", rating: 4.5 },
  });
  expect((await call("PATCH", `/sellers/${id}`, { rating: 3 })).body).toEqual({
    id,
    name: "Acme",
    rating: 3,
  });
  expect((await call("DELETE", `/sellers/${id}`)).status).toBe(204);
  expect((await call("GET", `/sellers/${id}`)).status).toBe(404);
});

test("categories: create, move, detach, delete", async () => {
  const root = await createCategory("Home");
  const child = await createCategory("Lighting", root);
  expect((await call("GET", `/categories/${child}`)).body).toEqual({
    id: child,
    name: "Lighting",
    parent_id: root,
  });
  expect((await call("DELETE", `/categories/${root}`)).status).toBe(409);
  expect((await call("PATCH", `/categories/${child}`, { parent_id: null })).body.parent_id).toBe(
    null,
  );
  expect((await call("DELETE", `/categories/${root}`)).status).toBe(204);
});

test("products: the seller and categories come with it", async () => {
  const seller_id = await createSeller();
  const [first, second] = [await createCategory("Lighting"), await createCategory("Sale")];
  const price_minor = Number.MAX_SAFE_INTEGER;
  const created = await call("POST", "/products", {
    ...lamp,
    price_minor,
    seller_id,
    category_ids: [second, first, second],
  });
  const expected = {
    id: created.body.id,
    ...lamp,
    price_minor,
    seller: { id: seller_id, name: "Acme", rating: 4.5 },
    categories: [
      { id: first, name: "Lighting" },
      { id: second, name: "Sale" },
    ],
  };
  expect(created).toEqual({ status: 201, body: expected });
  expect(await call("GET", `/products/${created.body.id}`)).toEqual({
    status: 200,
    body: expected,
  });

  expect((await call("DELETE", `/products/${created.body.id}`)).status).toBe(204);
  expect((await call("GET", `/products/${created.body.id}`)).status).toBe(404);
  expect(await links(created.body.id)).toEqual([]);
});

test("an id beyond the exact range of a JavaScript number survives", async () => {
  const id = "9007199254740993";
  await pool.query("INSERT INTO seller (id, name, rating) VALUES ($1, 'Big', 1)", [id]);
  const product = await call("POST", "/products", { ...lamp, seller_id: id });
  expect(product.body.seller.id).toBe(id);
});

test("an update writes only what changed", async () => {
  const [a, b, c] = [
    await createCategory("A"),
    await createCategory("B"),
    await createCategory("C"),
  ];
  const id = await createProduct([a, b]);
  const before = await links(id);
  const productVersion = () =>
    queryValue(pool, "SELECT row_version FROM product WHERE id = $1", [id]);
  const versionBefore = await productVersion();

  const linked = await call("PATCH", `/products/${id}`, { category_ids: [b, c] });
  expect(linked.body.categories.map((category: { id: string }) => category.id)).toEqual([b, c]);
  const after = await links(id);
  expect(after[0]).toEqual(before[1]);
  expect(await productVersion()).toBe(versionBefore);

  const priced = await call("PATCH", `/products/${id}`, { price_minor: 1 });
  expect(priced.body).toMatchObject({ title: "Lamp", price_minor: 1 });
  expect(await links(id)).toEqual(after);

  expect((await call("PATCH", `/products/${id}`, { category_ids: [] })).body.categories).toEqual(
    [],
  );
});

test("a product and its links change together or not at all", async () => {
  const a = await createCategory("A");
  const id = await createProduct([a]);
  const update = await call("PATCH", `/products/${id}`, { title: "New", category_ids: ["999"] });
  expect(update.status).toBe(422);
  expect(update.body).toMatchObject({
    error: "unknown_reference",
    message: expect.stringContaining("(category_id)=(999)"),
  });
  const { body } = await call("GET", `/products/${id}`);
  expect(body).toMatchObject({ title: "Lamp", categories: [{ id: a }] });

  const seller_id = await createSeller();
  const created = await call("POST", "/products", { ...lamp, seller_id, category_ids: ["999"] });
  expect(created.status).toBe(422);
  expect(await queryValue(pool, "SELECT count(*)::int FROM product")).toBe(1);
});

test("unknown references are a 422", async () => {
  const id = await createProduct();
  const category = await createCategory("A");
  const answers = await Promise.all([
    call("POST", "/products", { ...lamp, seller_id: "999" }),
    call("PATCH", `/products/${id}`, { seller_id: "999" }),
    call("POST", "/categories", { name: "B", parent_id: "999" }),
    call("PATCH", `/categories/${category}`, { parent_id: "999" }),
  ]);
  expect(answers.map(({ status }) => status)).toEqual([422, 422, 422, 422]);
});

test("missing rows are a 404", async () => {
  const statuses = [];
  for (const path of ["/sellers/999", "/categories/999", "/products/999"]) {
    statuses.push((await call("GET", path)).status, (await call("DELETE", path)).status);
  }
  statuses.push((await call("PATCH", "/sellers/999", { name: "A" })).status);
  statuses.push((await call("PATCH", "/categories/999", { parent_id: "999" })).status);
  statuses.push((await call("PATCH", "/products/999", { category_ids: [] })).status);
  expect(statuses).toEqual(Array(9).fill(404));
});

test("a seller or category in use cannot be deleted", async () => {
  const category = await createCategory("A");
  const id = await createProduct([category]);
  const seller = (await call("GET", `/products/${id}`)).body.seller.id;
  for (const path of [`/sellers/${seller}`, `/categories/${category}`]) {
    const { status, body } = await call("DELETE", path);
    expect(status).toBe(409);
    expect(body.error).toBe("in_use");
  }
  await call("DELETE", `/products/${id}`);
  expect((await call("DELETE", `/sellers/${seller}`)).status).toBe(204);
  expect((await call("DELETE", `/categories/${category}`)).status).toBe(204);
});

test("a category cannot be moved below itself", async () => {
  const a = await createCategory("A");
  const b = await createCategory("B", a);
  const c = await createCategory("C", b);
  for (const parent_id of [a, b, c]) {
    const { status, body } = await call("PATCH", `/categories/${a}`, { parent_id });
    expect(status).toBe(422);
    expect(body.error).toBe("category_cycle");
  }
  expect((await call("PATCH", `/categories/${c}`, { parent_id: a })).status).toBe(200);
});

test("moves made at the same time cannot form a cycle together", async () => {
  for (let round = 0; round < 10; round++) {
    const [a, b] = [await createCategory("A"), await createCategory("B")];
    const answers = await Promise.all([
      call("PATCH", `/categories/${a}`, { parent_id: b }),
      call("PATCH", `/categories/${b}`, { parent_id: a }),
    ]);
    expect(answers.map(({ status }) => status).sort()).toEqual([200, 422]);
  }
});

test("updates of one product's links made at the same time apply one after the other", async () => {
  const categories = [];
  for (const name of ["A", "B", "C", "D"]) categories.push(await createCategory(name));
  const id = await createProduct();
  const sets = [categories.slice(0, 2), categories.slice(2)];
  for (let round = 0; round < 10; round++) {
    const answers = await Promise.all(
      sets.map((category_ids) => call("PATCH", `/products/${id}`, { category_ids })),
    );
    expect(answers.map(({ status }) => status)).toEqual([200, 200]);
    expect(sets).toContainEqual((await links(id)).map((link) => link.category_id));
  }
});

test("losing the connection inside a transaction fails that request only", async () => {
  const id = await createProduct();
  const blocker = await pool.connect();
  await blocker.query("BEGIN");
  await blocker.query("SELECT 1 FROM product WHERE id = $1 FOR UPDATE", [id]);
  const update = call("PATCH", `/products/${id}`, { title: "New" });
  const terminateWaiting = `
    SELECT count(pg_terminate_backend(pid))::int FROM pg_stat_activity
     WHERE datname = current_database() AND wait_event_type = 'Lock'`;
  // Not through the blocker: one transaction keeps seeing the same pg_stat_activity.
  await expect.poll(() => queryValue(pool, terminateWaiting)).toBe(1);
  expect((await update).status).toBe(500);
  await blocker.query("ROLLBACK");
  blocker.release();
  expect((await call("PATCH", `/products/${id}`, { title: "New" })).body.title).toBe("New");
});

test("health", async () => {
  expect(await call("GET", "/healthz")).toEqual({ status: 200, body: { status: "ok" } });
});
