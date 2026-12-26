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
  _databaseUrl: string,
  _options: GenerateOptions,
): Promise<GenerateResult> {
  throw new Error("not implemented");
}
