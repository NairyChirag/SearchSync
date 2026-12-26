import type { Client } from "@opensearch-project/opensearch";
import { REPLICATION_SLOT } from "@searchsync/contracts";
import { generate } from "@searchsync/generator";
import { createSearchClient } from "@searchsync/search";
import type { Pool } from "pg";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, afterEach, beforeAll } from "vitest";
import { usePostgres } from "../../../tests/support/postgres.ts";
import type { ReindexDeps } from "../src/deps.ts";
import { connectTopics, type DirtyTopics } from "../src/topics.ts";
import { startIndexer, type TestIndexer } from "./indexer.ts";
import { compareEverything, Marketplace } from "./marketplace.ts";
import { startRedpanda, type TestRedpanda } from "./redpanda.ts";

export interface Scenario {
  deps: ReindexDeps;
  pool: Pool;
  search: Client;
  market: Marketplace;
  /** What a process started with these talks to the same services. */
  environment: Record<string, string>;
  logged: string[];
  /** Stopped automatically after the test. */
  startIndexer(): TestIndexer;
  wrongDocuments(index: string): Promise<Record<string, unknown[]>>;
}

/** One set of containers for the calling test file. Every scenario starts without indexes. */
export function useEnvironment(): { scenario(): Promise<Scenario>; redpanda(): TestRedpanda } {
  const postgres = usePostgres();
  let redpanda: TestRedpanda;
  let opensearch: StartedTestContainer;
  let searchUrl: string;
  let search: Client;
  let topics: DirtyTopics;
  let indexers: TestIndexer[] = [];

  beforeAll(async () => {
    [redpanda, opensearch] = await Promise.all([
      startRedpanda(),
      new GenericContainer("opensearchproject/opensearch:3.10.1")
        .withEnvironment({
          "discovery.type": "single-node",
          DISABLE_SECURITY_PLUGIN: "true",
          DISABLE_INSTALL_DEMO_CONFIG: "true",
          OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
          "action.auto_create_index": "false",
        })
        .withExposedPorts(9200)
        .withWaitStrategy(Wait.forHttp("/_cluster/health?wait_for_status=yellow", 9200))
        .withStartupTimeout(170_000)
        .start(),
    ]);
    searchUrl = `http://${opensearch.getHost()}:${opensearch.getMappedPort(9200)}`;
    search = createSearchClient(searchUrl);
    await redpanda.createDirtyTopics();
    topics = await connectTopics(redpanda.brokers, () => {});
  });

  // Hooks run in reverse order, so this is before the pools are closed.
  afterEach(async () => {
    const stopped = await Promise.allSettled(indexers.map((indexer) => indexer.stop()));
    indexers = [];
    await search.indices.delete({ index: "products_v*" });
    const failed = stopped.find((result) => result.status === "rejected");
    if (failed) throw failed.reason;
  });

  afterAll(async () => {
    await topics?.close();
    await search?.close();
    await Promise.all([redpanda?.stop(), opensearch?.stop()]);
  });

  return {
    redpanda: () => redpanda,
    async scenario() {
      const { pool, url } = await postgres.migratedDatabase();
      await generate(url, {
        scale: { sellers: 20, categories: 20, products: 500, largestCategory: 50 },
        seed: 1,
      });
      // Slots belong to the server, so the first scenario creates it for all.
      await pool.query(
        `SELECT pg_create_logical_replication_slot($1::text, 'pgoutput')
         WHERE NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name = $1::text)`,
        [REPLICATION_SLOT],
      );
      const logged: string[] = [];
      const deps: ReindexDeps = {
        pool,
        search,
        topics,
        log: (level, message, fields) =>
          logged.push(`${level} ${message} ${JSON.stringify(fields ?? {})}`),
        signal: new AbortController().signal,
      };
      return {
        deps,
        pool,
        search,
        market: new Marketplace(pool, redpanda),
        environment: {
          DATABASE_URL: url,
          KAFKA_BROKERS: redpanda.brokers,
          OPENSEARCH_URL: searchUrl,
        },
        logged,
        startIndexer() {
          const indexer = startIndexer(pool, search, redpanda.kafka);
          indexers.push(indexer);
          return indexer;
        },
        wrongDocuments: (index) => compareEverything(pool, search, index),
      };
    },
  };
}
