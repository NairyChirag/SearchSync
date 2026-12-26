/** The call was not made. Try again after `retryAfterMs`. */
export class CircuitOpenError extends Error {
  readonly retryAfterMs: number;

  constructor(retryAfterMs: number) {
    super("Circuit breaker is open");
    this.retryAfterMs = retryAfterMs;
  }
}

export interface BreakerOptions {
  /** Failures in a row that open the breaker. */
  failureThreshold?: number;
  /** How long to refuse calls before letting one probe through. */
  openMs?: number;
  /** A clock in milliseconds that never goes back. */
  now?: () => number;
}

/**
 * Closed: calls go through. Open: calls are refused at once. Half-open: exactly one probe is
 * running and every other call is refused; its result closes or reopens the breaker.
 */
export class CircuitBreaker {
  readonly #isFailure: (error: unknown) => boolean;
  readonly #failureThreshold: number;
  readonly #openMs: number;
  readonly #now: () => number;
  #state: "closed" | "open" | "half-open" = "closed";
  #failures = 0;
  #openedAt = 0;
  // Counts state changes, so a call that started before one cannot affect the state after it.
  #era = 0;

  /** Errors that are not failures, such as a refused query, prove the other side is up. */
  constructor(isFailure: (error: unknown) => boolean, options: BreakerOptions = {}) {
    this.#isFailure = isFailure;
    this.#failureThreshold = options.failureThreshold ?? 5;
    this.#openMs = options.openMs ?? 5_000;
    this.#now = options.now ?? (() => performance.now());
  }

  get state() {
    return this.#state;
  }

  async run<T>(work: () => Promise<T>): Promise<T> {
    this.#admit();
    const era = this.#era;
    try {
      const result = await work();
      if (era === this.#era) this.#succeeded();
      return result;
    } catch (error) {
      if (era === this.#era) this.#isFailure(error) ? this.#failed() : this.#succeeded();
      throw error;
    }
  }

  #admit(): void {
    if (this.#state === "closed") return;
    if (this.#state === "half-open") throw new CircuitOpenError(0);
    const remaining = this.#openedAt + this.#openMs - this.#now();
    if (remaining > 0) throw new CircuitOpenError(remaining);
    this.#enter("half-open");
  }

  #succeeded(): void {
    this.#failures = 0;
    if (this.#state === "half-open") this.#enter("closed");
  }

  #failed(): void {
    this.#failures += 1;
    if (this.#state === "half-open" || this.#failures >= this.#failureThreshold) {
      this.#openedAt = this.#now();
      this.#enter("open");
    }
  }

  #enter(state: "closed" | "open" | "half-open"): void {
    this.#state = state;
    this.#era += 1;
  }
}
