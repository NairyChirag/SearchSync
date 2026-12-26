import { bigintString, productStatus } from "@searchsync/contracts";
import { z } from "zod";

const sortKey = z.enum(["relevance", "price", "rating"]);
const sortOrder = z.enum(["asc", "desc"]);

// Query-string values are matched as text first: Number("") is 0 and Number("0x10") is 16.
const price = z
  .string()
  .regex(/^\d{1,16}$/, { error: "expected a whole number of minor units", abort: true })
  .transform(Number)
  .pipe(z.int());
const rating = z
  .string()
  .regex(/^\d(\.\d)?$/, { error: "expected a rating such as 4 or 4.5", abort: true })
  .transform(Number)
  .pipe(z.number().max(5));
const size = z
  .string()
  .regex(/^\d{1,3}$/, { error: "expected a whole number", abort: true })
  .transform(Number)
  .pipe(z.number().min(1).max(100));

/** The sort values of the last hit on a page, and the sort they belong to. */
const cursorContent = z.tuple([sortKey, sortOrder, z.number(), bigintString]);
export type Cursor = z.infer<typeof cursorContent>;

export const encodeCursor = (cursor: Cursor): string =>
  Buffer.from(JSON.stringify(cursor)).toString("base64url");

const cursor = z
  .string()
  .max(200)
  .transform((value, context) => {
    try {
      return cursorContent.parse(JSON.parse(Buffer.from(value, "base64url").toString()));
    } catch {
      context.addIssue({ code: "custom", message: "not a cursor from this API" });
      return z.NEVER;
    }
  });

const defaultOrder = { relevance: "desc", price: "asc", rating: "desc" } as const;

// Unknown parameters are refused: a misspelled filter would otherwise return unfiltered results.
export const searchQuery = z
  .strictObject({
    q: z.string().trim().max(200).optional(),
    status: productStatus.optional(),
    seller_id: bigintString.optional(),
    category_id: bigintString.optional(),
    price_min: price.optional(),
    price_max: price.optional(),
    min_rating: rating.optional(),
    sort: sortKey.default("relevance"),
    order: sortOrder.optional(),
    size: size.default(20),
    cursor: cursor.optional(),
  })
  .transform((query) => ({ ...query, order: query.order ?? defaultOrder[query.sort] }))
  .superRefine((query, context) => {
    const refuse = (path: string, message: string) =>
      context.addIssue({ code: "custom", path: [path], message });
    if (query.sort === "relevance" && query.order === "asc") {
      refuse("order", "relevance is always sorted from best to worst");
    }
    if (
      query.price_min !== undefined &&
      query.price_max !== undefined &&
      query.price_min > query.price_max
    ) {
      refuse("price_min", "must not be above price_max");
    }
    if (query.cursor && (query.cursor[0] !== query.sort || query.cursor[1] !== query.order)) {
      refuse("cursor", "belongs to a different sort");
    }
  });
export type SearchQuery = z.infer<typeof searchQuery>;
