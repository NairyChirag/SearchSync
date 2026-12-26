import type { Pool, PoolClient } from "pg";

type Queryable = Pool | PoolClient;

/** Column lists that turn numeric types into JSON numbers. Ids stay strings. */
export const columns = {
  seller: "id, name, rating::float8 AS rating",
  category: "id, name, parent_id",
  product: "id",
} as const;
type Table = keyof typeof columns;

export async function inTransaction<T>(
  pool: Pool,
  work: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  // A lost connection also rejects the running query. Without a listener it would end the process.
  const ignore = () => {};
  client.on("error", ignore);
  let broken = false;
  try {
    await client.query("BEGIN");
    const result = await work(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {
      broken = true;
    });
    throw error;
  } finally {
    client.off("error", ignore);
    client.release(broken);
  }
}

// `values` must have passed a strict schema: its keys are used as column names.
export async function insertRow(db: Queryable, table: Table, values: object) {
  const names = Object.keys(values);
  const { rows } = await db.query(
    `INSERT INTO ${table} (${names.join(", ")})
     VALUES (${names.map((_, i) => `$${i + 1}`).join(", ")})
     RETURNING ${columns[table]}`,
    Object.values(values),
  );
  return rows[0];
}

/** Undefined when there is no such row. The same rule for `values` applies as in insertRow. */
export async function updateRow(db: Queryable, table: Table, id: string, values: object) {
  const assignments = Object.keys(values).map((name, i) => `${name} = $${i + 2}`);
  const { rows } = await db.query(
    `UPDATE ${table} SET ${assignments.join(", ")} WHERE id = $1 RETURNING ${columns[table]}`,
    [id, ...Object.values(values)],
  );
  return rows[0];
}

export async function readRow(db: Queryable, table: Table, id: string) {
  const { rows } = await db.query(`SELECT ${columns[table]} FROM ${table} WHERE id = $1`, [id]);
  return rows[0];
}

export async function deleteRow(db: Queryable, table: Table, id: string): Promise<boolean> {
  const { rowCount } = await db.query(`DELETE FROM ${table} WHERE id = $1`, [id]);
  return rowCount === 1;
}

/** One statement, so the product, seller and categories all come from the same moment. */
export async function readProduct(db: Queryable, id: string) {
  const { rows } = await db.query(
    `SELECT p.id, p.title, p.description, p.price_minor::float8 AS price_minor, p.status,
            json_build_object('id', s.id::text, 'name', s.name, 'rating', s.rating) AS seller,
            COALESCE(
              (SELECT json_agg(json_build_object('id', c.id::text, 'name', c.name) ORDER BY c.id)
                 FROM product_category pc JOIN category c ON c.id = pc.category_id
                WHERE pc.product_id = p.id),
              '[]') AS categories
       FROM product p JOIN seller s ON s.id = p.seller_id
      WHERE p.id = $1`,
    [id],
  );
  return rows[0];
}

/** Writes only the links that differ: every written link row is a change event downstream. */
export async function setCategories(
  client: PoolClient,
  productId: string,
  categoryIds: readonly string[],
): Promise<void> {
  await client.query(
    "DELETE FROM product_category WHERE product_id = $1 AND category_id <> ALL ($2::bigint[])",
    [productId, categoryIds],
  );
  await client.query(
    `INSERT INTO product_category (product_id, category_id)
     SELECT DISTINCT $1::bigint, category_id FROM unnest($2::bigint[]) AS category_id
     ON CONFLICT DO NOTHING`,
    [productId, categoryIds],
  );
}

// Any fixed number works, as long as nothing else in this database locks the same one.
const CATEGORY_TREE_LOCK = 7_326_002;

/**
 * Whether giving `id` this parent would close a loop. Holds a lock until the transaction ends:
 * two moves that are each fine alone can form a loop together.
 */
export async function wouldMakeCycle(
  client: PoolClient,
  id: string,
  parentId: string,
): Promise<boolean> {
  await client.query("SELECT pg_advisory_xact_lock($1)", [CATEGORY_TREE_LOCK]);
  const { rows } = await client.query(
    `WITH RECURSIVE ancestor AS (
       SELECT id, parent_id FROM category WHERE id = $2
       UNION
       SELECT c.id, c.parent_id FROM category c JOIN ancestor a ON c.id = a.parent_id
     )
     SELECT 1 FROM ancestor WHERE id = $1`,
    [id, parentId],
  );
  return rows.length > 0;
}
