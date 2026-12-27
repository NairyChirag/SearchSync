import type { Client } from "@opensearch-project/opensearch";
import {
  CONNECTOR_NAME,
  cdcTopic,
  DIRTY_BULK,
  DIRTY_LIVE,
  indexerGroup,
  REPLICATION_SLOT,
  ROUTER_GROUP,
  tableNames,
} from "@searchsync/contracts";
import type { LagReader } from "@searchsync/kafka";
import { Gauge } from "@searchsync/metrics";
import type { Pool } from "pg";

const gauge = (name: string, help: string, labelNames: string[] = []) =>
  new Gauge({ name: `searchsync_${name}`, help, labelNames });

const slotHealthy = gauge("slot_healthy", "1 if the replication slot exists and has all its WAL");
const slotActive = gauge("slot_active", "1 while Debezium reads from the replication slot");
const slotLag = gauge("slot_lag_bytes", "WAL that Postgres keeps for the replication slot");
const parked = gauge("parked_documents", "Documents that an index refuses", ["index"]);
const driftFound = gauge("drift_found", "Differences the reconciler ever found");
const driftOpen = gauge("drift_open", "Differences not repaired yet");
const fanoutJobs = gauge("fanout_open_jobs", "Large changes still being expanded");
const fanoutWaiting = gauge(
  "fanout_waiting_seconds",
  "Age of the oldest large change that is not fully passed on to its products",
);
const reconciledAgo = gauge(
  "reconciled_seconds_ago",
  "Time since the reconciler last finished checking the index",
  ["index"],
);
const reindexProgress = gauge("reindex_progress", "Part of the products copied, 0 to 1", ["index"]);
const reindexSeconds = gauge("reindex_remaining_seconds", "Estimated rest of the copy", ["index"]);
const tombstones = gauge("tombstones", "Deleted products still kept in the index", ["index"]);
const connectorRunning = gauge("connector_running", "1 if the connector and its task run");
const lag = gauge("consumer_lag_messages", "Messages not processed yet", ["group", "topic"]);

/** Reads one part of the system and updates its gauges. */
export interface Source {
  gauges: Gauge[];
  read(): Promise<void>;
}

export function createSources(deps: {
  pool: Pool;
  search: Client;
  connectUrl: string;
  lag: LagReader;
}): Record<string, Source> {
  const { pool, search } = deps;
  const activeIndexes = async (): Promise<string[]> => {
    const { rows } = await pool.query<{ index_name: string }>(
      "SELECT index_name FROM pipeline.index_build WHERE state IN ('catching_up', 'live', 'standby')",
    );
    return rows.map((row) => row.index_name);
  };

  return {
    postgres: {
      gauges: [
        slotHealthy,
        slotActive,
        slotLag,
        parked,
        driftFound,
        driftOpen,
        fanoutJobs,
        fanoutWaiting,
        reconciledAgo,
        reindexProgress,
        reindexSeconds,
      ],
      async read() {
        const [slot, counts, parkedRows, builds, checks] = await Promise.all([
          pool.query<{ active: boolean; status: string; lag: string }>(
            `SELECT active, wal_status AS status,
                    coalesce(pg_current_wal_lsn() - restart_lsn, 0) AS lag
             FROM pg_replication_slots WHERE slot_name = $1`,
            [REPLICATION_SLOT],
          ),
          pool.query<Record<"found" | "open" | "jobs" | "waiting", string>>(
            // Nobody repairs a retired index any more.
            `SELECT (SELECT count(*) FROM pipeline.drift) AS found,
                    (SELECT count(*) FROM pipeline.drift d
                     WHERE repaired_at IS NULL AND NOT EXISTS (
                       SELECT FROM pipeline.index_build b
                       WHERE b.index_name = d.index_name AND b.state = 'retired')) AS open,
                    count(*) AS jobs,
                    coalesce(extract(epoch FROM now() - min(created_at)), 0) AS waiting
             FROM pipeline.fanout_job WHERE finished_at IS NULL`,
          ),
          pool.query<{ index: string; n: string }>(
            `SELECT index_name AS index, count(p.product_id) AS n
             FROM pipeline.index_build b LEFT JOIN pipeline.parked_document p USING (index_name)
             WHERE b.state IN ('catching_up', 'live', 'standby') GROUP BY index_name`,
          ),
          pool.query<{ index: string; done: number; elapsed: number }>(
            `SELECT index_name AS index,
                    least(1, last_product_id::float8 / greatest(1, (SELECT max(id) FROM product))) AS done,
                    extract(epoch FROM now() - started_at)::float8 AS elapsed
             FROM pipeline.index_build WHERE state = 'backfilling'`,
          ),
          pool.query<{ index: string; ago: number }>(
            // A new index counts from its switch: nothing could check it before.
            `SELECT index_name AS index,
                    extract(epoch FROM now() - coalesce(reconciled_at, switched_at))::float8 AS ago
             FROM pipeline.index_build
             WHERE state IN ('live', 'standby') AND coalesce(reconciled_at, switched_at) IS NOT NULL`,
          ),
        ]);
        const row = slot.rows[0];
        slotHealthy.set(row && row.status !== "lost" ? 1 : 0);
        slotActive.set(row?.active ? 1 : 0);
        slotLag.set(Number(row?.lag ?? 0));
        driftFound.set(Number(counts.rows[0]?.found));
        driftOpen.set(Number(counts.rows[0]?.open));
        fanoutJobs.set(Number(counts.rows[0]?.jobs));
        fanoutWaiting.set(Number(counts.rows[0]?.waiting));
        reconciledAgo.reset();
        for (const { index, ago } of checks.rows) reconciledAgo.set({ index }, ago);
        parked.reset();
        for (const { index, n } of parkedRows.rows) parked.set({ index }, Number(n));
        reindexProgress.reset();
        reindexSeconds.reset();
        for (const { index, done, elapsed } of builds.rows) {
          reindexProgress.set({ index }, done);
          if (done > 0) reindexSeconds.set({ index }, (elapsed * (1 - done)) / done);
        }
      },
    },
    kafka: {
      gauges: [lag],
      async read() {
        const groups: [string, string[]][] = [
          [ROUTER_GROUP, tableNames.map(cdcTopic)],
          ...(await activeIndexes()).map((index): [string, string[]] => [
            indexerGroup(index),
            [DIRTY_LIVE, DIRTY_BULK],
          ]),
        ];
        const read = await Promise.all(
          groups.map(async ([group, topics]) => ({
            group,
            lags: await deps.lag.read(group, topics),
          })),
        );
        lag.reset();
        for (const { group, lags } of read) {
          for (const [topic, messages] of lags) lag.set({ group, topic }, messages);
        }
      },
    },
    opensearch: {
      gauges: [tombstones],
      async read() {
        const counts = await Promise.all(
          (await activeIndexes()).map(async (index) => {
            const query = { term: { deleted: true } };
            const { body } = await search.count(
              { index, body: { query } },
              { requestTimeout: 5_000 },
            );
            return { index, n: body.count };
          }),
        );
        tombstones.reset();
        for (const { index, n } of counts) tombstones.set({ index }, n);
      },
    },
    connect: {
      gauges: [connectorRunning],
      async read() {
        const url = new URL(`/connectors/${CONNECTOR_NAME}/status`, deps.connectUrl);
        const response = await fetch(url, { signal: AbortSignal.timeout(5_000) });
        if (!response.ok) throw new Error(`Kafka Connect answered ${response.status}`);
        // A failed task leaves the connector itself RUNNING, so both count.
        const status = (await response.json()) as {
          connector: { state: string };
          tasks: { state: string }[];
        };
        const states = [status.connector, ...status.tasks].map(({ state }) => state);
        const running = states.length > 1 && states.every((state) => state === "RUNNING");
        connectorRunning.set(running ? 1 : 0);
      },
    },
  };
}
