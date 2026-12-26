import { z } from "zod";

/** A Postgres bigint carried as a decimal string, so no JSON parser can round it. */
export const bigintString = z
  .string()
  .regex(/^(0|[1-9]\d{0,18})$/, "expected a decimal bigint string");
