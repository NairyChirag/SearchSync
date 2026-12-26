import type { Scale } from "./index.ts";
import { createRandom, pick, type Random, shuffle, weightedPicker } from "./random.ts";
import { categoryNames, departments, productText, sellerName } from "./words.ts";

// Rows are lines of COPY's text format: tab-separated values, \N for NULL. No generated text
// contains a tab, newline or backslash, so nothing needs escaping.

export function* sellerRows({ sellers }: Scale, seed: number): Generator<string> {
  const random = createRandom(seed, "seller");
  for (let id = 1; id <= sellers; id++) {
    // Most sellers rate between 3.5 and 5.0, with a thin tail down to 0.0.
    const tenths = Math.round(50 * (1 - random() ** 3));
    yield `${id}\t${sellerName(random)}\t${(tenths / 10).toFixed(1)}\n`;
  }
}

/** A tree of at most three levels. Parents always have lower ids than their children. */
export function* categoryRows({ categories }: Scale, seed: number): Generator<string> {
  const random = createRandom(seed, "category");
  const topLevel = Math.min(departments.length, Math.ceil(categories / 10));
  const middleLevel = topLevel + Math.floor(categories / 8);
  const names = shuffle(random, categoryNames);

  for (let id = 1; id <= categories; id++) {
    if (id <= topLevel) {
      yield `${id}\t${departments[id - 1]}\t\\N\n`;
      continue;
    }
    const index = id - topLevel - 1;
    const round = Math.floor(index / names.length);
    const name = names[index % names.length] + (round > 0 ? ` ${round + 1}` : "");
    const possibleParents = id <= middleLevel ? topLevel : middleLevel;
    yield `${id}\t${name}\t${1 + Math.floor(random() * possibleParents)}\n`;
  }
}

export function* productRows({ products, sellers }: Scale, seed: number): Generator<string> {
  const random = createRandom(seed, "product");
  const sellerIds = shuffle(random, idsUpTo(sellers));
  const pickSeller = weightedPicker(
    random,
    sellerIds.map((_, index) => (index + 1) ** -0.8),
  );
  for (let id = 1; id <= products; id++) {
    const { title, description } = productText(random);
    const sellerId = sellerIds[pickSeller()];
    yield `${id}\t${sellerId}\t${title}\t${description}\t${price(random)}\t${status(random)}\n`;
  }
}

export function* linkRows(scale: Scale, seed: number): Generator<string> {
  let productId = 1;
  for (const categoryIds of productCategories(scale, seed)) {
    for (const categoryId of categoryIds) yield `${productId}\t${categoryId}\n`;
    productId++;
  }
}

/** Mostly cheap, up to about 2,000.00, always ending in 99. */
function price(random: Random): number {
  const major = Math.floor(3 * Math.exp(random() * 6.5));
  return major * 100 + 99;
}

function status(random: Random): string {
  const value = random();
  if (value < 0.9) return "active";
  return value < 0.96 ? "draft" : "archived";
}

const idsUpTo = (count: number): number[] => Array.from({ length: count }, (_, i) => i + 1);

// 60% of products have one category, 25% two, 11% three and 4% four.
const linkCounts = [
  ...Array<number>(60).fill(1),
  ...Array<number>(25).fill(2),
  ...Array<number>(11).fill(3),
  ...Array<number>(4).fill(4),
];
const MEAN_LINKS = 1.59;

/**
 * Yields each product's distinct category ids, for product 1, 2, 3 and so on.
 *
 * Category sizes follow a power law. The largest category gets exactly `largestCategory`
 * products, spread evenly over the ids, and every other category stays below that.
 */
export function* productCategories(scale: Scale, seed: number): Generator<number[]> {
  checkScale(scale);
  const { categories, products, largestCategory } = scale;
  const random = createRandom(seed, "product_category");
  const [largest, ...others] = shuffle(random, idsUpTo(categories)) as [number, ...number[]];

  const exponent = powerLawExponent(categories, (products * MEAN_LINKS) / largestCategory);
  const pickOther = weightedPicker(
    random,
    others.map((_, index) => (index + 2) ** -exponent),
  );
  const room = others.map(() => largestCategory - 1);
  let totalRoom = others.length * (largestCategory - 1);
  let largestRoom = largestCategory;

  for (let left = products; left > 0; left--) {
    const chosen: number[] = [];
    // Selection sampling: picks exactly largestCategory of the products, all equally likely.
    if (random() * left < largestRoom) {
      chosen.push(largest);
      largestRoom--;
    }
    // Later products outside the largest category each need one place in another category.
    const reserved = left - 1 - largestRoom;
    const wanted = pick(random, linkCounts);
    while (chosen.length < wanted && (chosen.length === 0 || totalRoom > reserved)) {
      const index = pickAvailable(
        pickOther,
        others,
        (i) => (room[i] as number) > 0 && !chosen.includes(others[i] as number),
      );
      if (index === -1) break;
      chosen.push(others[index] as number);
      room[index] = (room[index] as number) - 1;
      totalRoom--;
    }
    yield chosen;
  }
}

/** Tries the weighted choice first; if nearly everything is taken, falls back to a scan. */
function pickAvailable(
  pickIndex: () => number,
  others: readonly number[],
  isAvailable: (index: number) => boolean,
): number {
  if (others.length === 0) return -1;
  for (let attempt = 0; attempt < 30; attempt++) {
    const index = pickIndex();
    if (isAvailable(index)) return index;
  }
  return others.findIndex((_, index) => isAvailable(index));
}

/** Finds s so that the sum of rank^-s over all ranks is `target` (the first rank counts as 1). */
function powerLawExponent(ranks: number, target: number): number {
  let low = 0;
  let high = 5;
  for (let i = 0; i < 40; i++) {
    const middle = (low + high) / 2;
    let sum = 0;
    for (let rank = 1; rank <= ranks; rank++) sum += rank ** -middle;
    if (sum > target) low = middle;
    else high = middle;
  }
  return low;
}

export function checkScale(scale: Scale): void {
  const { sellers, categories, products, largestCategory } = scale;
  const allPositive = [sellers, categories, products, largestCategory].every(
    (count) => Number.isSafeInteger(count) && count > 0,
  );
  const outsideLargest = products - largestCategory;
  const otherRoom = (categories - 1) * (largestCategory - 1);
  if (!allPositive || outsideLargest < 0 || outsideLargest > otherRoom) {
    throw new Error(
      `Impossible scale ${JSON.stringify(scale)}: counts must be positive, and every product ` +
        "needs a category without any other category reaching largestCategory",
    );
  }
}
