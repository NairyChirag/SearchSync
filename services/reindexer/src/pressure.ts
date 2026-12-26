export interface Timing {
  startedAt: number;
  endedAt: number;
  throttled: boolean;
}

/**
 * How many batches may be in flight. Starts at one. A throttled or slow request halves it, and a
 * full round of healthy ones raises it by one.
 */
export class PressureLimit {
  readonly #max: number;
  readonly #slowMs: number;
  #limit = 1;
  #healthy = 0;
  #loweredAt = Number.NEGATIVE_INFINITY;

  constructor(max: number, slowMs: number) {
    this.#max = max;
    this.#slowMs = slowMs;
  }

  get limit(): number {
    return this.#limit;
  }

  record({ startedAt, endedAt, throttled }: Timing): void {
    if (!throttled && endedAt - startedAt <= this.#slowMs) {
      this.#healthy += 1;
      if (this.#healthy >= this.#limit) {
        this.#limit = Math.min(this.#max, this.#limit + 1);
        this.#healthy = 0;
      }
      return;
    }
    this.#healthy = 0;
    // Requests that were already in flight say nothing about the lower limit.
    if (startedAt < this.#loweredAt) return;
    this.#limit = Math.max(1, Math.floor(this.#limit / 2));
    this.#loweredAt = endedAt;
  }
}
