import type { Pool } from "pg";
import type { SharedRow } from "./change.ts";

const nextPage = {
  seller: "SELECT id FROM product WHERE seller_id = $1 AND id > $2 ORDER BY id LIMIT $3",
  category: `SELECT product_id AS id FROM product_category
             WHERE category_id = $1 AND product_id > $2 ORDER BY product_id LIMIT $3`,
};

/** The ids of all products that use a row, one page at a time. */
export async function* productsUsing(
  pool: Pool,
  { table, id }: SharedRow,
  pageSize: number,
): AsyncGenerator<string[]> {
  let after = "-1";
  while (true) {
    const { rows } = await pool.query<{ id: string }>(nextPage[table], [id, after, pageSize]);
    const last = rows.at(-1);
    if (last) yield rows.map((row) => row.id);
    if (!last || rows.length < pageSize) return;
    after = last.id;
  }
}
