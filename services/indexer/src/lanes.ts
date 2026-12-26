export type Lane = "live" | "bulk";

export interface LimiterOptions {
  min?: number;
  max?: number;
  /** Answers to requests sent before a slowdown must not count as more slowdowns. */
  cooldownMs?: number;
}

/**
 * Limits how many requests are in progress (spec 6.5 and 6.6).
 *
 * The limit rises slowly while OpenSearch is healthy and halves when it is overloaded. Bulk work
 * always leaves one place free, and one live request may start whatever the limit is, so live
 * changes never wait for bulk work.
 */
export class LaneLimiter {
  readonly #min: number;
  readonly #max: number;
  readonly #cooldownMs: number;
  #limit: number;
  #slowedAt = Number.NEGATIVE_INFINITY;
  readonly #active: Record<Lane, number> = { live: 0, bulk: 0 };
  readonly #waiting: Record<Lane, (() => void)[]> = { live: [], bulk: [] };

  constructor({ min = 2, max = 8, cooldownMs = 1_000 }: LimiterOptions = {}) {
    // Below 2 there would be no place left for bulk work.
    if (min < 2 || max < min) throw new RangeError("The limits must satisfy 2 <= min <= max");
    this.#min = min;
    this.#max = max;
    this.#cooldownMs = cooldownMs;
    this.#limit = min;
  }

  get limit(): number {
    return Math.floor(this.#limit);
  }

  async run<T>(lane: Lane, work: () => Promise<T>): Promise<T> {
    if (this.#mayStart(lane)) this.#active[lane]++;
    else await new Promise<void>((resolve) => this.#waiting[lane].push(resolve));
    try {
      return await work();
    } finally {
      this.#active[lane]--;
      this.#startWaiting();
    }
  }

  /** Raises the limit by about one for every full round of successful requests. */
  succeeded(): void {
    this.#limit = Math.min(this.#max, this.#limit + 1 / this.#limit);
    this.#startWaiting();
  }

  throttled(now = Date.now()): void {
    if (now - this.#slowedAt < this.#cooldownMs) return;
    this.#slowedAt = now;
    this.#limit = Math.max(this.#min, this.#limit / 2);
  }

  #mayStart(lane: Lane): boolean {
    const { live, bulk } = this.#active;
    if (lane === "live") return live === 0 || live + bulk < this.limit;
    return this.#waiting.live.length === 0 && live + bulk < this.limit && bulk < this.limit - 1;
  }

  #startWaiting(): void {
    for (const lane of ["live", "bulk"] as const) {
      while (this.#waiting[lane].length > 0 && this.#mayStart(lane)) {
        this.#active[lane]++;
        this.#waiting[lane].shift()?.();
      }
    }
  }
}
