import { z } from "zod";

/** Names fixed by migrations or by the connector, so they are not configurable. */
export const PUBLICATION = "searchsync_pub";
export const REPLICATION_SLOT = "searchsync_cdc";
export const CONNECTOR_NAME = "searchsync-postgres";
export const SEARCH_ALIAS = "products";
export const FIRST_INDEX = "products_v1";

/**
 * Defaults are the host ports of the local Compose stack (local development credentials only).
 * Inside Compose, the environment overrides them.
 */
const configSchema = z.object({
  DATABASE_URL: z.string().default("postgres://searchsync:searchsync@127.0.0.1:15432/searchsync"),
  KAFKA_BROKERS: z.string().default("127.0.0.1:19092"),
  CONNECT_URL: z.url().default("http://127.0.0.1:18083"),
  /** One address, or several of the same cluster with commas in between. */
  OPENSEARCH_URL: z
    .string()
    .refine((list) => list.split(",").every((url) => URL.canParse(url)), "must be a list of URLs")
    .default("http://127.0.0.1:19200"),
  WRITE_API_PORT: z.coerce.number().int().default(13001),
  /** Where a service offers its metrics. Without it, most services offer none. */
  METRICS_PORT: z.coerce.number().int().optional(),
  SEARCH_API_PORT: z.coerce.number().int().default(13002),
});
export type Config = z.infer<typeof configSchema>;

export const loadConfig = (env: Record<string, string | undefined> = process.env): Config =>
  configSchema.parse(env);
