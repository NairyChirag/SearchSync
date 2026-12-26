import { performance } from "node:perf_hooks";
import { createPool } from "@searchsync/db";
import type { ClientBase } from "pg";
import { copyRows, hasData } from "./load.ts";
import { categoryRows, checkScale, linkRows, productRows, sellerRows } from "./rows.ts";

export interface Scale {
  sellers: number;
  categories: number;
  products: number;
  /** Exact number of products in the largest category. */
  largestCategory: number;
}

export const scales = {
  tiny: { sellers: 20, categories: 20, products: 500, largestCategory: 50 },
  small: { sellers: 200, categories: 100, products: 20_000, largestCategory: 2_000 },
  full: { sellers: 20_000, categories: 2_000, products: 2_000_000, largestCategory: 200_000 },
} as const satisfies Record<string, Scale>;
export type ScaleName = keyof typeof scales;

export interface GenerateOptions {
  scale: Scale;
  seed: number;
}

export interface GenerateResult {
  sellers: number;
  categories: number;
  products: number;
  links: number;
  elapsedMs: number;
}

/**
 * Loads a skewed marketplace into empty, migrated tables using COPY. The same scale and seed
 * always give the same rows (row_version aside). Ids run from 1, and identity sequences end up
 * past them. Rejects, changing nothing, if any domain table already has rows.
 */
export async function generate(
  databaseUrl: string,
  { scale, seed }: GenerateOptions,
): Promise<GenerateResult> {
  checkScale(scale);
  if (!Number.isSafeInteger(seed)) throw new Error(`Seed must be an integer, got ${seed}`);

  const start = performance.now();
  const pool = createPool(databaseUrl);
  try {
    const client = await pool.connect();
    // A lost connection also rejects the running query. Without a listener it would end the process.
    client.on("error", () => {});
    try {
      await client.query("BEGIN");
      const counts = await load(client, scale, seed);
      await client.query("COMMIT");
      return { ...counts, elapsedMs: Math.round(performance.now() - start) };
    } finally {
      // Closing the connection rolls back whatever was not committed.
      client.release(true);
    }
  } finally {
    await pool.end();
  }
}

async function load(
  client: ClientBase,
  scale: Scale,
  seed: number,
): Promise<Omit<GenerateResult, "elapsedMs">> {
  // Keeps other writers out, including a second generator, so the check below stays true.
  await client.query(
    "LOCK TABLE seller, category, product, product_category IN SHARE ROW EXCLUSIVE MODE",
  );
  if (await hasData(client)) throw new Error("The domain tables already have rows");

  const sellers = await copyRows(client, "seller (id, name, rating)", sellerRows(scale, seed));
  const categories = await copyRows(
    client,
    "category (id, name, parent_id)",
    categoryRows(scale, seed),
  );
  const products = await copyRows(
    client,
    "product (id, seller_id, title, description, price_minor, status)",
    productRows(scale, seed),
  );
  const links = await copyRows(
    client,
    "product_category (product_id, category_id)",
    linkRows(scale, seed),
  );

  // Unlike setval(), RESTART is undone if the transaction rolls back.
  await client.query(`
    ALTER TABLE seller ALTER COLUMN id RESTART WITH ${sellers + 1};
    ALTER TABLE category ALTER COLUMN id RESTART WITH ${categories + 1};
    ALTER TABLE product ALTER COLUMN id RESTART WITH ${products + 1};
    ANALYZE seller, category, product, product_category;
  `);
  return { sellers, categories, products, links };
}
