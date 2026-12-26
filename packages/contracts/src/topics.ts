import type { TableName } from "./tables.ts";

const HOUR_MS = 3_600_000;

export interface TopicSpec {
  name: string;
  partitions: number;
  retentionMs: number;
}

/** Debezium names topics `<prefix>.<schema>.<table>`. */
export const CDC_PREFIX = "cdc";
export const cdcTopic = (table: TableName): string => `${CDC_PREFIX}.public.${table}`;

export const DIRTY_LIVE = "dirty.live";
export const DIRTY_BULK = "dirty.bulk";

/** Every topic the pipeline uses. Broker auto-creation is off, so setup creates these. */
export const topics: readonly TopicSpec[] = [
  { name: cdcTopic("seller"), partitions: 3, retentionMs: 24 * HOUR_MS },
  { name: cdcTopic("category"), partitions: 3, retentionMs: 24 * HOUR_MS },
  { name: cdcTopic("product"), partitions: 6, retentionMs: 24 * HOUR_MS },
  { name: cdcTopic("product_category"), partitions: 6, retentionMs: 24 * HOUR_MS },
  { name: `__debezium-heartbeat.${CDC_PREFIX}`, partitions: 1, retentionMs: 24 * HOUR_MS },
  // Retention must exceed backfill plus catch-up time (spec 6.8).
  { name: DIRTY_LIVE, partitions: 12, retentionMs: 48 * HOUR_MS },
  { name: DIRTY_BULK, partitions: 12, retentionMs: 48 * HOUR_MS },
];

/** Each index version consumes both dirty topics with its own group (spec 6.8). */
export const indexerGroup = (index: string): string => `indexer.${index}`;
export const ROUTER_GROUP = "router";
