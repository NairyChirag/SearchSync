interface Batch {
  lastId: string;
  written: number;
  done: boolean;
}

export interface Checkpoint {
  lastProductId: string;
  productsWritten: number;
}

/**
 * Batches finish in any order, but a checkpoint may only move over an unbroken run of finished
 * ones: a crash must never leave a gap below it.
 */
export class ContiguousProgress {
  readonly #open: Batch[] = [];
  #checkpoint: Checkpoint;

  constructor(start: Checkpoint) {
    this.#checkpoint = start;
  }

  /** Call in id order. The returned function returns the new checkpoint, if it moved. */
  start(lastId: string): (written: number) => Checkpoint | undefined {
    const batch: Batch = { lastId, written: 0, done: false };
    this.#open.push(batch);
    return (written) => {
      batch.written = written;
      batch.done = true;
      return this.#advance();
    };
  }

  #advance(): Checkpoint | undefined {
    let moved = false;
    for (let first = this.#open[0]; first?.done; first = this.#open[0]) {
      this.#open.shift();
      this.#checkpoint = {
        lastProductId: first.lastId,
        productsWritten: this.#checkpoint.productsWritten + first.written,
      };
      moved = true;
    }
    return moved ? this.#checkpoint : undefined;
  }
}
