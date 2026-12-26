import { Counter, Gauge, Histogram } from "@searchsync/metrics";
import type { WriteOutcome } from "@searchsync/search";

export const bulkSeconds = new Histogram({
  name: "searchsync_bulk_seconds",
  help: "Duration of bulk requests to OpenSearch, failed ones included",
  labelNames: ["index", "lane"],
  buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
});
export const bulkDocuments = new Histogram({
  name: "searchsync_bulk_documents",
  help: "Documents in one bulk request",
  labelNames: ["index", "lane"],
  buckets: [1, 5, 10, 25, 50, 100, 250],
});
export const documentsTotal = new Counter({
  name: "searchsync_documents_total",
  help: "Results of single documents: written, superseded, rejected or retry",
  labelNames: ["index", "lane", "result"],
});
export const throttledTotal = new Counter({
  name: "searchsync_throttled_requests_total",
  help: "Bulk requests that OpenSearch answered with 429, in whole or in part",
  labelNames: ["index", "lane"],
});
export const failedTotal = new Counter({
  name: "searchsync_failed_requests_total",
  help: "Bulk requests without a usable answer",
  labelNames: ["index", "lane"],
});
export const concurrencyLimit = new Gauge({
  name: "searchsync_concurrency_limit",
  help: "How many bulk requests may run at once",
  labelNames: ["index"],
});

export function countOutcomes(
  labels: { index: string; lane: string },
  outcomes: readonly WriteOutcome[],
): void {
  for (const { kind } of outcomes) documentsTotal.inc({ ...labels, result: kind });
}
