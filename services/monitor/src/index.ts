import { Gauge } from "@searchsync/metrics";
import type { Source } from "./sources.ts";

export { Canary } from "./canary.ts";
export { createSources, type Source } from "./sources.ts";

/** Without a limit, a Postgres that hangs would leave the last values on display for ever. */
export const QUERY_TIMEOUT_MS = 10_000;

const up = new Gauge({
  name: "searchsync_source_up",
  help: "1 if the monitor could read this part of the system",
  labelNames: ["source"],
});

/**
 * Reads every source once. A source that fails loses its values, so that no graph shows old
 * numbers as if they were current, and does not affect the others.
 */
export async function refresh(
  sources: Record<string, Source>,
  onError: (source: string, error: unknown) => void,
): Promise<void> {
  await Promise.all(
    Object.entries(sources).map(async ([source, { gauges, read }]) => {
      try {
        await read();
        up.set({ source }, 1);
      } catch (error) {
        // reset() would leave 0, which looks healthy.
        for (const gauge of gauges) {
          gauge.reset();
          gauge.remove({});
        }
        up.set({ source }, 0);
        onError(source, error);
      }
    }),
  );
}
