import { z } from "zod";
import { bigintString } from "./ids.ts";
import { productStatus } from "./tables.ts";

/** The OpenSearch document for an existing product. `_id` is `product_id`. */
export const liveDocument = z
  .strictObject({
    product_id: bigintString,
    deleted: z.literal(false),
    title: z.string(),
    description: z.string(),
    price_minor: z.number().int().nonnegative(),
    status: productStatus,
    seller_id: bigintString,
    seller_name: z.string(),
    seller_rating: z.number(),
    /** Direct categories only, ordered by category id; `category_names` is in the same order. */
    category_ids: z.array(bigintString),
    category_names: z.array(z.string()),
  })
  .refine(
    (doc) => doc.category_ids.length === doc.category_names.length,
    "category_ids and category_names differ in length",
  );

/** What a deleted product becomes (spec 6.4). */
export const tombstoneDocument = z.strictObject({
  product_id: bigintString,
  deleted: z.literal(true),
  deleted_at: z.iso.datetime(),
});

export const productDocument = z.discriminatedUnion("deleted", [liveDocument, tombstoneDocument]);
export type LiveDocument = z.infer<typeof liveDocument>;
export type TombstoneDocument = z.infer<typeof tombstoneDocument>;
export type ProductDocument = z.infer<typeof productDocument>;
