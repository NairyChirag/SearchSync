import { setTimeout as sleep } from "node:timers/promises";
import type { Client } from "@opensearch-project/opensearch";
import { SEARCH_ALIAS } from "@searchsync/contracts";
import type { Pool } from "pg";

const NAME = "Search canary";

export interface CanaryOptions {
  intervalMs?: number;
  pollMs?: number;
  /** How often to check that nobody else changed the canary while we wait for it. */
  checkMs?: number;
}

/**
 * Measures freshness as a user sees it: changes a real product in Postgres, then searches until the
 * change shows up. The product is archived, so that it is not offered for sale.
 */
export class Canary {
  readonly #pool: Pool;
  readonly #search: Client;
  readonly #onSeen: (seconds: number) => void;
  #waitingSince: number | undefined;

  constructor(pool: Pool, search: Client, onSeen: (seconds: number) => void) {
    this.#pool = pool;
    this.#search = search;
    this.#onSeen = onSeen;
  }

  /** How long the current change has been invisible. During an outage only this number moves. */
  get waitingSeconds(): number {
    return this.#waitingSince === undefined ? 0 : (Date.now() - this.#waitingSince) / 1000;
  }

  /** Changes the canary once and waits until it can be found. */
  async measure(signal: AbortSignal, options: CanaryOptions = {}): Promise<void> {
    const { pollMs = 100, checkMs = 5_000 } = options;
    const stamp = Date.now();
    const id = await this.#change(stamp);
    this.#waitingSince = stamp;
    let checkAt = stamp + checkMs;
    while (!signal.aborted) {
      if (await this.#isSearchable(id, stamp)) {
        this.#onSeen((Date.now() - stamp) / 1000);
        this.#waitingSince = undefined;
        return;
      }
      if (Date.now() >= checkAt) {
        checkAt = Date.now() + checkMs;
        // Then this change may never become visible.
        if (!(await this.#isUnchanged(id, stamp))) {
          this.#waitingSince = undefined;
          return;
        }
      }
      await sleep(pollMs, undefined, { signal }).catch(() => {});
    }
  }

  async #change(stamp: number): Promise<string> {
    const updated = await this.#pool.query<{ id: string }>(
      `UPDATE product SET price_minor = $2
       WHERE id = (SELECT p.id FROM product p JOIN seller s ON s.id = p.seller_id
                   WHERE s.name = $1 ORDER BY p.id LIMIT 1)
       RETURNING id`,
      [NAME, stamp],
    );
    if (updated.rows[0]) return updated.rows[0].id;
    const created = await this.#pool.query<{ id: string }>(
      `WITH canary AS (INSERT INTO seller (name, rating) VALUES ($1, 0) RETURNING id)
       INSERT INTO product (seller_id, title, description, price_minor, status)
       SELECT id, $1, 'Changed every few seconds to measure freshness', $2, 'archived' FROM canary
       RETURNING id`,
      [NAME, stamp],
    );
    return created.rows[0]?.id as string;
  }

  async #isSearchable(id: string, stamp: number): Promise<boolean> {
    try {
      const { body } = await this.#search.search(
        {
          index: SEARCH_ALIAS,
          body: {
            size: 1,
            _source: false,
            query: {
              bool: {
                filter: [{ term: { product_id: id } }, { range: { price_minor: { gte: stamp } } }],
              },
            },
          },
        },
        { requestTimeout: 5_000 },
      );
      return body.hits.hits.length > 0;
    } catch {
      return false;
    }
  }

  async #isUnchanged(id: string, stamp: number): Promise<boolean> {
    try {
      const { rowCount } = await this.#pool.query(
        "SELECT FROM product WHERE id = $1 AND price_minor = $2",
        [id, stamp],
      );
      return rowCount === 1;
    } catch {
      // Postgres is down, so nothing is known to have changed.
      return true;
    }
  }
}
