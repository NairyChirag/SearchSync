import { z } from "zod";

export const tableNames = ["seller", "category", "product", "product_category"] as const;
export const tableName = z.enum(tableNames);
export type TableName = z.infer<typeof tableName>;

export const productStatuses = ["draft", "active", "archived"] as const;
export const productStatus = z.enum(productStatuses);
export type ProductStatus = z.infer<typeof productStatus>;
