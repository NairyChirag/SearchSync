import { bigintString, productStatus } from "@searchsync/contracts";
import { z } from "zod";

const text = (maxLength: number) =>
  z
    .string()
    .max(maxLength)
    .refine((value) => !value.includes("\0"), "must not contain a NUL character");
const name = text(200).min(1);

export const idParams = z.object({ id: bigintString });

// Unknown keys are refused, so a misspelled field in a partial update cannot pass unnoticed.
const seller = z.strictObject({
  name,
  // More decimals would be rounded silently by numeric(2,1).
  rating: z.number().min(0).max(5).multipleOf(0.1),
});

const category = z.strictObject({
  name,
  parent_id: bigintString.nullable(),
});

const product = z.strictObject({
  seller_id: bigintString,
  title: text(500).min(1),
  description: text(20_000),
  // z.int() stops at the largest safe integer, as the column does.
  price_minor: z.int().nonnegative(),
  status: productStatus,
  category_ids: z.array(bigintString).max(100),
});

const notEmpty = [
  (value: object) => Object.keys(value).length > 0,
  {
    error: "at least one field is required",
    // Once is enough: a body with only a misspelled field already has an issue.
    when: ({ issues }: { issues: unknown[] }) => issues.length === 0,
  },
] as const;

export const sellerCreate = seller;
export const sellerUpdate = seller.partial().refine(...notEmpty);
export const categoryCreate = category.partial({ parent_id: true });
export const categoryUpdate = category.partial().refine(...notEmpty);
export const productCreate = product.partial({ category_ids: true });
export const productUpdate = product.partial().refine(...notEmpty);
