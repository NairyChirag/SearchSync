import { z } from "zod";

const MAX_BIGINT = 2n ** 63n - 1n;

/** A Postgres bigint carried as a decimal string, so no JSON parser can round it. */
export const bigintString = z
  .string()
  .regex(/^(0|[1-9]\d{0,18})$/, { error: "expected a decimal bigint string", abort: true })
  .refine((value) => BigInt(value) <= MAX_BIGINT, "larger than a Postgres bigint");
