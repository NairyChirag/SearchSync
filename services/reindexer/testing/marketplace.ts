import { setTimeout as sleep } from "node:timers/promises";
import type { Client } from "@opensearch-project/opensearch";
import { DIRTY_BULK, DIRTY_LIVE } from "@searchsync/contracts";
import { readDocuments } from "@searchsync/versioning";
import type { Pool } from "pg";
import type { TestRedpanda } from "./redpanda.ts";

/** Changes products and then marks them dirty, as the write API and the router do together. */
export class Marketplace {
  readonly #pool: Pool;
  readonly #redpanda: TestRedpanda;

  constructor(pool: Pool, redpanda: TestRedpanda) {
    this.#pool = pool;
    this.#redpanda = redpanda;
  }

  /** The statement must return the ids of the products that it affects. */
  async change(sql: string, values: unknown[] = [], topic = DIRTY_LIVE): Promise<string[]> {
    const { rows } = await this.#pool.query<{ id: string }>(sql, values);
    const ids = rows.map((row) => row.id);
    await this.#redpanda.markDirty(topic, ids);
    return ids;
  }

  retitle = (id: string, title: string) =>
    this.change("UPDATE product SET title = $2 WHERE id = $1 RETURNING id", [id, title]);

  remove = (id: string) => this.change("DELETE FROM product WHERE id = $1 RETURNING id", [id]);

  add = (title: string) =>
    this.change(
      `INSERT INTO product (seller_id, title, description, price_minor, status)
       VALUES (1, $1, '', 100, 'active') RETURNING id`,
      [title],
    );

  renameSeller = (id: number, name: string) =>
    this.change(
      `WITH renamed AS (UPDATE seller SET name = $2 WHERE id = $1)
       SELECT id FROM product WHERE seller_id = $1`,
      [id, name],
      DIRTY_BULK,
    );

  /** One of each kind of change, on products spread over the whole id range. */
  async changeALittle(): Promise<void> {
    for (const id of ["3", "120", "499"]) await this.retitle(id, `changed ${id}`);
    for (const id of ["5", "260", "480"]) await this.remove(id);
    await this.add("added");
    await this.renameSeller(1, "renamed seller");
  }

  /** Changes random products until stopped. */
  startTraffic(): { stop(): Promise<number> } {
    const stopping = new AbortController();
    const run = async (): Promise<number> => {
      let changes = 0;
      while (!stopping.signal.aborted) {
        const id = String(1 + Math.floor(Math.random() * 500));
        const kind = Math.random();
        if (kind < 0.7) await this.retitle(id, `title ${changes}`);
        else if (kind < 0.85) await this.remove(id);
        else if (kind < 0.97) await this.add(`new ${changes}`);
        else await this.renameSeller(1 + Math.floor(Math.random() * 20), `seller ${changes}`);
        changes += 1;
        await sleep(5);
      }
      return changes;
    };
    const running = run();
    running.catch(() => {});
    return {
      stop() {
        stopping.abort();
        return running;
      },
    };
  }
}

/** Every product that is wrong in the index: product id -> [in Postgres, in the index]. */
export async function compareEverything(
  pool: Pool,
  search: Client,
  index: string,
): Promise<Record<string, unknown[]>> {
  await search.indices.refresh({ index });
  const { body } = await search.search({ index, body: { size: 10_000 } });
  const stored = new Map(body.hits.hits.map((hit) => [String(hit._id), hit._source]));
  const { rows } = await pool.query<{ id: string }>("SELECT id FROM product");
  const products = await readDocuments(
    pool,
    rows.map((row) => row.id),
  );

  const wrong: Record<string, unknown[]> = {};
  for (const id of new Set([...stored.keys(), ...products.keys()])) {
    const [product, document] = [products.get(id), stored.get(id) as Record<string, unknown>];
    const same = product
      ? document && fields(product) === fields(document)
      : document.deleted === true;
    if (!same) wrong[id] = [product, document];
  }
  return wrong;
}

const fields = (document: object): string => JSON.stringify(Object.entries(document).sort());
