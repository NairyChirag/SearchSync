import Fastify, { type FastifyInstance, type FastifyServerOptions } from "fastify";
import type { Pool } from "pg";
import { HttpError, handleErrors } from "./errors.ts";
import {
  deleteRow,
  insertRow,
  inTransaction,
  readProduct,
  readRow,
  setCategories,
  updateRow,
  wouldMakeCycle,
} from "./rows.ts";
import {
  categoryCreate,
  categoryUpdate,
  idParams,
  productCreate,
  productUpdate,
  sellerCreate,
  sellerUpdate,
} from "./schemas.ts";

export function buildApp(pool: Pool, options: FastifyServerOptions = {}): FastifyInstance {
  const app = Fastify(options);
  handleErrors(app);

  app.get("/healthz", async (request, reply) => {
    try {
      await pool.query("SELECT 1");
      return { status: "ok" };
    } catch (error) {
      request.log.error(error);
      return reply.code(503).send({ status: "unavailable" });
    }
  });

  app.post("/sellers", async (request, reply) => {
    reply.code(201);
    return insertRow(pool, "seller", sellerCreate.parse(request.body));
  });
  app.get("/sellers/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    return found(await readRow(pool, "seller", id), "seller", id);
  });
  app.patch("/sellers/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    const values = sellerUpdate.parse(request.body);
    return found(await updateRow(pool, "seller", id, values), "seller", id);
  });

  app.post("/categories", async (request, reply) => {
    reply.code(201);
    return insertRow(pool, "category", categoryCreate.parse(request.body));
  });
  app.get("/categories/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    return found(await readRow(pool, "category", id), "category", id);
  });
  app.patch("/categories/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    const values = categoryUpdate.parse(request.body);
    return inTransaction(pool, async (client) => {
      if (values.parent_id && (await wouldMakeCycle(client, id, values.parent_id))) {
        throw new HttpError(
          422,
          "category_cycle",
          `Category ${values.parent_id} is category ${id} itself or below it`,
        );
      }
      return found(await updateRow(client, "category", id, values), "category", id);
    });
  });

  app.post("/products", async (request, reply) => {
    const { category_ids, ...values } = productCreate.parse(request.body);
    reply.code(201);
    return inTransaction(pool, async (client) => {
      const { id } = await insertRow(client, "product", values);
      if (category_ids) await setCategories(client, id, category_ids);
      return readProduct(client, id);
    });
  });
  // Lookup by id is served from Postgres, so it keeps working while search is down.
  app.get("/products/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    return found(await readProduct(pool, id), "product", id);
  });
  app.patch("/products/:id", async (request) => {
    const { id } = idParams.parse(request.params);
    const { category_ids, ...values } = productUpdate.parse(request.body);
    return inTransaction(pool, async (client) => {
      // Locked even when only links change, so that concurrent updates apply one after the other.
      const { rows } = await client.query("SELECT id FROM product WHERE id = $1 FOR UPDATE", [id]);
      found(rows[0], "product", id);
      if (Object.keys(values).length > 0) await updateRow(client, "product", id, values);
      if (category_ids) await setCategories(client, id, category_ids);
      return readProduct(client, id);
    });
  });

  for (const [path, table] of [
    ["sellers", "seller"],
    ["categories", "category"],
    ["products", "product"],
  ] as const) {
    app.delete(`/${path}/:id`, async (request, reply) => {
      const { id } = idParams.parse(request.params);
      if (!(await deleteRow(pool, table, id))) throw notFound(table, id);
      return reply.code(204).send();
    });
  }

  return app;
}

const notFound = (what: string, id: string) =>
  new HttpError(404, "not_found", `There is no ${what} ${id}`);

function found<T>(row: T | undefined, what: string, id: string): T {
  if (row === undefined) throw notFound(what, id);
  return row;
}
