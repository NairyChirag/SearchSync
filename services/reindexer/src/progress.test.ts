import * as fc from "fast-check";
import { expect, test } from "vitest";
import { ContiguousProgress } from "./progress.ts";

const start = { lastProductId: "0", productsWritten: 0 };

test("moves only over an unbroken run of finished batches", () => {
  const progress = new ContiguousProgress({ lastProductId: "7", productsWritten: 5 });
  const [first, second, third] = ["10", "20", "30"].map((id) => progress.start(id));

  expect(second?.(3)).toBeUndefined();
  expect(first?.(2)).toEqual({ lastProductId: "20", productsWritten: 10 });
  expect(third?.(1)).toEqual({ lastProductId: "30", productsWritten: 11 });
});

test("in any order, never passes an unfinished batch and ends at the last one", () => {
  const order = fc
    .integer({ min: 1, max: 20 })
    .chain((size) =>
      fc.shuffledSubarray([...Array(size).keys()], { minLength: size, maxLength: size }),
    );
  fc.assert(
    fc.property(order, (finishOrder) => {
      const progress = new ContiguousProgress(start);
      const finishers = finishOrder.map((_, batch) => progress.start(String(batch + 1)));
      const done = new Set<number>();
      let reached = 0;
      for (const batch of finishOrder) {
        const checkpoint = finishers[batch]?.(1);
        done.add(batch);
        let unbroken = 0;
        while (done.has(unbroken)) unbroken += 1;
        expect(checkpoint).toEqual(
          unbroken > reached
            ? { lastProductId: String(unbroken), productsWritten: unbroken }
            : undefined,
        );
        reached = unbroken;
      }
      expect(reached).toBe(finishOrder.length);
    }),
  );
});
