import { execFile } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import kafkaClient, { type KafkaJS } from "@confluentinc/kafka-javascript";
import type { Client } from "@opensearch-project/opensearch";
import { compare } from "@searchsync/compare";
import {
  type Config,
  cdcTopic,
  DIRTY_BULK,
  DIRTY_LIVE,
  indexerGroup,
  REPLICATION_SLOT,
  ROUTER_GROUP,
  SEARCH_ALIAS,
  tableNames,
} from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createDirtyPublisher, createLog, type DirtyPublisher } from "@searchsync/kafka";
import { createSearchClient } from "@searchsync/search";
import type { Pool } from "pg";
import { Traffic } from "./traffic.ts";

const run = promisify(execFile);
const repositoryRoot = new URL("../../../", import.meta.url);

/** The running Compose stack, and what the scenarios need to break and check it. */
export class Lab {
  readonly pool: Pool;
  readonly search: Client;
  readonly #kafka: KafkaJS.Kafka;
  readonly #admin: KafkaJS.Admin;
  readonly publisher: DirtyPublisher;
  readonly #startedAt = Date.now();

  private constructor(
    config: Config,
    publisher: DirtyPublisher,
    kafka: KafkaJS.Kafka,
    admin: KafkaJS.Admin,
  ) {
    this.pool = createPool(config.DATABASE_URL);
    this.search = createSearchClient(config.OPENSEARCH_URL);
    this.publisher = publisher;
    this.#kafka = kafka;
    this.#admin = admin;
  }

  static async connect(config: Config): Promise<Lab> {
    const kafka = new kafkaClient.KafkaJS.Kafka({
      kafkaJS: { brokers: [config.KAFKA_BROKERS], logLevel: kafkaClient.KafkaJS.logLevel.NOTHING },
    });
    const admin = kafka.admin();
    await admin.connect();
    const publisher = await createDirtyPublisher(config.KAFKA_BROKERS, createLog("faultlab"));
    return new Lab(config, publisher, kafka, admin);
  }

  async close(): Promise<void> {
    await Promise.all([
      this.pool.end(),
      this.search.close(),
      this.publisher.close(),
      this.#admin.disconnect(),
    ]);
  }

  note(message: string): void {
    const seconds = String(Math.round((Date.now() - this.#startedAt) / 1000)).padStart(4);
    console.log(`${seconds} s  ${message}`);
  }

  async compose(...args: string[]): Promise<string> {
    const { stdout } = await run("docker", ["compose", ...args], {
      cwd: repositoryRoot,
      maxBuffer: 64 * 1024 * 1024,
    });
    return stdout;
  }

  async docker(...args: string[]): Promise<void> {
    await run("docker", args);
  }

  /** Starts a command line tool of this repository. Rejects if it exits with an error. */
  async tool(script: string, args: string[] = [], signal?: AbortSignal): Promise<string> {
    const { stdout } = await run(process.execPath, [script, ...args], {
      cwd: repositoryRoot,
      maxBuffer: 64 * 1024 * 1024,
      killSignal: "SIGKILL",
      ...(signal && { signal }),
    });
    return stdout;
  }

  /** Runs random writes while `during` runs, and returns how many transactions committed. */
  async withTraffic(perSecond: number, during: () => Promise<void>): Promise<number> {
    const traffic = new Traffic(this.pool, perSecond);
    traffic.start();
    try {
      await during();
    } finally {
      await traffic.stop();
    }
    this.note(`${traffic.committed} transactions committed`);
    return traffic.committed;
  }

  async liveIndex(): Promise<string> {
    const { body } = await this.search.indices.getAlias({ name: SEARCH_ALIAS });
    const [index, ...others] = Object.keys(body);
    if (!index || others.length > 0) throw new Error("The alias must point at one index");
    return index;
  }

  async count(sql: string, values: unknown[] = []): Promise<number> {
    const { rows } = await this.pool.query<{ n: string }>(
      `SELECT count(*) AS n FROM ${sql}`,
      values,
    );
    return Number(rows[0]?.n);
  }

  /** Waits until every stage is empty, first to last. Writes must have stopped. */
  async drain(timeoutMs = 900_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    const { rows } = await this.pool.query<{ lsn: string }>("SELECT pg_current_wal_lsn() AS lsn");
    const index = await this.liveIndex();
    const cdc = tableNames.map(cdcTopic);
    const stages: [string, () => Promise<number>][] = [
      [
        "Debezium",
        async () => {
          const slots =
            "pg_replication_slots WHERE slot_name = $1 AND confirmed_flush_lsn >= $2::pg_lsn";
          return 1 - (await this.count(slots, [REPLICATION_SLOT, rows[0]?.lsn]));
        },
      ],
      ["router", () => this.lag(ROUTER_GROUP, cdc)],
      ["fan-out", () => this.count("pipeline.fanout_job WHERE finished_at IS NULL")],
      ["indexer", () => this.lag(indexerGroup(index), [DIRTY_LIVE, DIRTY_BULK])],
    ];
    for (const [name, remaining] of stages) {
      let left = await remaining().catch(() => Number.NaN);
      while (left !== 0) {
        if (Date.now() > deadline) throw new Error(`${name} still has ${left} to do`);
        await sleep(500);
        left = await remaining().catch(() => Number.NaN);
      }
    }
  }

  async lag(group: string, topics: string[]): Promise<number> {
    let lag = 0;
    const committed = await this.#admin.fetchOffsets({ groupId: group, topics });
    for (const { topic, partitions } of committed) {
      const ends = await this.#admin.fetchTopicOffsets(topic);
      for (const { partition, high, low } of ends) {
        const offset = partitions.find((p) => p.partition === partition)?.offset;
        const position = offset === undefined || Number(offset) < 0 ? Number(low) : Number(offset);
        lag += Math.max(0, Number(high) - position);
      }
    }
    return lag;
  }

  /** The end of every scenario: nothing may differ, except documents that must be parked. */
  async expectConverged(expectedParked = 0): Promise<void> {
    await this.drain();
    const index = await this.liveIndex();
    const parked = await this.count("pipeline.parked_document WHERE index_name = $1", [index]);
    if (parked !== expectedParked) throw new Error(`${parked} parked, expected ${expectedParked}`);
    const result = await compare(this.pool, this.search, index);
    this.note(`${result.products} products compared, ${result.differenceCount} differences`);
    if (result.differenceCount !== expectedParked) {
      throw new Error(`Diverged: ${JSON.stringify(result.examples.slice(0, 5))}`);
    }
  }

  /** Reads all messages of a topic that exist now. */
  async readAll(topic: string): Promise<{ key: string; value: string }[]> {
    const ends = await this.#admin.fetchTopicOffsets(topic);
    const expected = ends.reduce((sum, { high, low }) => sum + Number(high) - Number(low), 0);
    const messages: { key: string; value: string }[] = [];
    if (expected === 0) return messages;
    const consumer = this.#kafka.consumer({
      kafkaJS: { groupId: `faultlab-${Date.now()}`, fromBeginning: true, autoCommit: false },
    });
    await consumer.connect();
    await consumer.subscribe({ topic });
    await consumer.run({
      eachMessage: async ({ message }) => {
        messages.push({ key: String(message.key), value: String(message.value) });
      },
    });
    const deadline = Date.now() + 60_000;
    while (messages.length < expected && Date.now() < deadline) await sleep(100);
    await consumer.disconnect();
    return messages;
  }
}
