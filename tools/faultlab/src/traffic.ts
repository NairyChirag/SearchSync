import { setTimeout as sleep } from "node:timers/promises";
import type { Pool } from "pg";

const pick = <T>(items: readonly T[]): T => items[Math.floor(Math.random() * items.length)] as T;
const word = () => pick(["amber", "birch", "copper", "dune", "ember", "fjord", "grove", "harbor"]);

const anyProduct = "(SELECT id FROM product WHERE id >= $1 ORDER BY id LIMIT 1)";
const anySeller = "(SELECT id FROM seller ORDER BY random() LIMIT 1)";
const anyCategory = "(SELECT id FROM category ORDER BY random() LIMIT 1)";

export async function randomProductId(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ max: string }>("SELECT max(id) AS max FROM product");
  return Math.ceil(Math.random() * Number(rows[0]?.max ?? 1));
}

/** Every kind of change that affects a document. $1 is a random product id, except in renames. */
const changes: [weight: number, sql: string, values: () => unknown[]][] = [
  [
    50,
    `UPDATE product SET price_minor = $2 WHERE id = ${anyProduct}`,
    () => [Math.floor(Math.random() * 1e6)],
  ],
  [
    15,
    `UPDATE product SET title = $2 WHERE id = ${anyProduct}`,
    () => [`${word()} ${word()} ${Date.now()}`],
  ],
  [
    8,
    `INSERT INTO product_category (product_id, category_id)
       SELECT ${anyProduct}, ${anyCategory} ON CONFLICT DO NOTHING`,
    () => [],
  ],
  [
    8,
    `DELETE FROM product_category WHERE (product_id, category_id) IN
       (SELECT product_id, category_id FROM product_category WHERE product_id = ${anyProduct} LIMIT 1)`,
    () => [],
  ],
  [
    8,
    `INSERT INTO product (seller_id, title, description, price_minor, status)
       SELECT seller_id, 'New ' || title, description, price_minor, status
       FROM product WHERE id = ${anyProduct}`,
    () => [],
  ],
  [8, `DELETE FROM product WHERE id = ${anyProduct}`, () => []],
  [
    2,
    // Not the seller of a random product: that is mostly one of the few very large ones, and
    // each rename would rewrite thousands of products. Fault 9 is about large renames.
    `UPDATE seller SET name = $1 WHERE id = ${anySeller}`,
    () => [`${word()} traders ${Date.now()}`],
  ],
  [
    1,
    `UPDATE category SET name = $1 WHERE id = ${anyCategory}`,
    () => [`${word()} goods ${Date.now()}`],
  ],
];

export interface TrafficOptions {
  /** Whether to rename sellers and categories, each of which changes many documents. */
  renames?: boolean;
}

const isRename = (sql: string): boolean => /^UPDATE (seller|category)/.test(sql);

/** Random committed changes at a steady rate, until stopped. */
export class Traffic {
  committed = 0;
  readonly #pool: Pool;
  readonly #perSecond: number;
  readonly #changes: typeof changes;
  readonly #stop = new AbortController();
  #workers: Promise<void>[] = [];

  constructor(pool: Pool, perSecond: number, { renames = true }: TrafficOptions = {}) {
    this.#changes = changes.filter(([, sql]) => renames || !isRename(sql));
    this.#pool = pool;
    this.#perSecond = perSecond;
  }

  start(): void {
    const workers = Math.min(16, this.#perSecond);
    const intervalMs = (workers * 1000) / this.#perSecond;
    this.#workers = Array.from({ length: workers }, async () => {
      while (!this.#stop.signal.aborted) {
        const next = Date.now() + intervalMs;
        await this.#change();
        await sleep(Math.max(0, next - Date.now()), undefined, { signal: this.#stop.signal }).catch(
          () => {},
        );
      }
    });
  }

  async stop(): Promise<void> {
    this.#stop.abort();
    await Promise.all(this.#workers);
  }

  async #change(): Promise<void> {
    const total = this.#changes.reduce((sum, [weight]) => sum + weight, 0);
    let roll = Math.random() * total;
    const [, sql, values] =
      this.#changes.find(([weight]) => {
        roll -= weight;
        return roll < 0;
      }) ?? pick(this.#changes);
    const parameters = isRename(sql) ? values() : [await randomProductId(this.#pool), ...values()];
    try {
      await this.#pool.query(sql, parameters);
      this.committed++;
    } catch (error) {
      // Two random changes can collide, for example on a product that was just deleted.
      const { code } = error as { code?: string };
      if (code !== "40P01" && code !== "23503" && code !== "23502") throw error;
    }
  }
}
