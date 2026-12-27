import { execFile } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import kafkaClient from "@confluentinc/kafka-javascript";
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
import {
  createDirtyPublisher,
  createLagReader,
  createLog,
  type DirtyPublisher,
  type LagReader,
} from "@searchsync/kafka";
import { createSearchClient } from "@searchsync/search";
import type { Pool } from "pg";
import { randomProductId, Traffic, type TrafficOptions } from "./traffic.ts";

const run = promisify(execFile);
const repositoryRoot = new URL("../../../", import.meta.url);

/** The running Compose stack, and what the scenarios need to break and check it. */
export class Lab {
  readonly pool: Pool;
  readonly search: Client;
  readonly #config: Config;
  readonly publisher: DirtyPublisher;
  readonly #lagReader: LagReader;
  readonly #startedAt = Date.now();

  private constructor(config: Config, publisher: DirtyPublisher, lagReader: LagReader) {
    this.pool = createPool(config.DATABASE_URL);
    this.search = createSearchClient(config.OPENSEARCH_URL);
    this.publisher = publisher;
    this.#config = config;
    this.#lagReader = lagReader;
  }

  static async connect(config: Config): Promise<Lab> {
    const log = createLog("faultlab");
    const publisher = await createDirtyPublisher(config.KAFKA_BROKERS, log);
    const lagReader = createLagReader(config.KAFKA_BROKERS);
    return new Lab(config, publisher, lagReader);
  }

  async close(): Promise<void> {
    await Promise.all([
      this.pool.end(),
      this.search.close(),
      this.publisher.close(),
      this.#lagReader.close(),
    ]);
  }

  note(message: string): void {
    const seconds = String(Math.round((Date.now() - this.#startedAt) / 1000)).padStart(4);
    console.log(`${seconds} s  ${message}`);
  }

  async compose(...args: string[]): Promise<string> {
    return this.composeWith({}, ...args);
  }

  /** With extra variables for compose.yaml. */
  async composeWith(variables: Record<string, string>, ...args: string[]): Promise<string> {
    const { stdout } = await run("docker", ["compose", ...args], {
      cwd: repositoryRoot,
      env: { ...process.env, ...variables },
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
    }).catch((error: { stdout?: string; stderr?: string }) => {
      const lines = `${error.stdout ?? ""}\n${error.stderr ?? ""}`.trim().split("\n");
      throw new Error(`${script} ${args.join(" ")} failed: ${lines.slice(-3).join("\n")}`, {
        cause: error,
      });
    });
    return stdout;
  }

  /** Runs random writes while `during` runs, and returns how many transactions committed. */
  async withTraffic(
    perSecond: number,
    during: () => Promise<void>,
    options?: TrafficOptions,
  ): Promise<number> {
    const traffic = new Traffic(this.pool, perSecond, options);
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
    const lags = await this.#lagReader.read(group, topics);
    return [...lags.values()].reduce((sum, messages) => sum + messages, 0);
  }

  /** Changes one product and returns how many milliseconds later a search finds the change. */
  async timeToSearch(timeoutMs = 120_000): Promise<number> {
    const startedAt = Date.now();
    const title = `Probe ${startedAt}`;
    const { rows } = await this.pool.query<{ id: string }>(
      `UPDATE product SET title = $1 WHERE id =
         (SELECT id FROM product WHERE id >= $2 ORDER BY id LIMIT 1) RETURNING id`,
      [title, await randomProductId(this.pool)],
    );
    const id = rows[0]?.id;
    if (!id) return this.timeToSearch(timeoutMs);
    const filter = [{ term: { product_id: id } }];
    for (let tries = 1; Date.now() - startedAt < timeoutMs; tries++) {
      const { body } = await this.search.search({
        index: SEARCH_ALIAS,
        body: { size: 1, _source: ["title"], query: { bool: { filter } } },
      });
      if ((body.hits.hits[0]?._source as { title?: string } | undefined)?.title === title) {
        return Date.now() - startedAt;
      }
      // The random writes may change or delete this product first. Then nobody will ever find our
      // title, and the measurement says nothing.
      if (tries % 10 === 0) {
        const mine = await this.count("product WHERE id = $1 AND title = $2", [id, title]);
        if (mine === 0) return this.timeToSearch(timeoutMs);
      }
      await sleep(100);
    }
    throw new Error(`A change was not searchable after ${timeoutMs / 1000} s`);
  }

  /** Waits until Prometheus fires an alert. */
  async waitForAlert(name: string, timeoutMs = 120_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const response = await fetch("http://127.0.0.1:19090/api/v1/alerts");
      const { data } = (await response.json()) as {
        data: { alerts: { state: string; labels: { alertname: string } }[] };
      };
      if (data.alerts.some((a) => a.labels.alertname === name && a.state === "firing")) {
        this.note(`Alert ${name} fires`);
        return;
      }
      await sleep(1_000);
    }
    throw new Error(`Alert ${name} did not fire`);
  }

  /** The end of every scenario: nothing may differ, except documents that must be parked. */
  async expectConverged(expectedParked = 0): Promise<void> {
    // The canary never stops writing, and only a quiet system can be compared exactly.
    await this.compose("stop", "monitor");
    try {
      await this.#compareAll(expectedParked);
    } finally {
      await this.compose("up", "-d", "--no-deps", "monitor");
    }
  }

  async #compareAll(expectedParked: number): Promise<void> {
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

  /** Reads the newest messages of a topic, about `atMost` in all. */
  async readNewest(topic: string, atMost: number): Promise<string[]> {
    const partitions = await this.#lagReader.progress("faultlab", [topic]);
    const share = BigInt(Math.ceil(atMost / partitions.length));
    const from = partitions.map(({ partition, low, high }) => ({
      topic,
      partition: Number(partition),
      offset: Number(high - low > share ? high - share : low),
    }));
    const expected = partitions.reduce(
      (sum, p, i) => sum + Number(p.high) - (from[i]?.offset ?? 0),
      0,
    );
    const consumer = new kafkaClient.KafkaConsumer(
      {
        "bootstrap.servers": this.#config.KAFKA_BROKERS,
        "group.id": "faultlab",
        "enable.auto.commit": false,
      },
      {},
    );
    consumer.on("event.error", () => {});
    await new Promise<void>((resolve, reject) =>
      consumer.connect({ timeout: 10_000 }, (error) => (error ? reject(error) : resolve())),
    );
    try {
      consumer.assign(from);
      const values: string[] = [];
      const deadline = Date.now() + 60_000;
      while (values.length < expected) {
        if (Date.now() > deadline) throw new Error(`Read ${values.length} of ${expected} messages`);
        const messages = await new Promise<{ value: Buffer | null }[]>((resolve, reject) =>
          consumer.consume(10_000, (error, found) => (error ? reject(error) : resolve(found))),
        );
        values.push(...messages.map(({ value }) => String(value)));
      }
      return values;
    } finally {
      await new Promise<void>((resolve) => consumer.disconnect(() => resolve()));
    }
  }

  /**
   * Removes every index except the live one. Each index costs as much writing as the live one, so
   * those that earlier scenarios left behind would slow this one down.
   */
  async removeOtherIndexes(): Promise<void> {
    const { rows } = await this.pool.query<{ index_name: string; state: string }>(
      "SELECT index_name, state FROM pipeline.index_build WHERE state NOT IN ('live', 'retired')",
    );
    for (const { index_name: index, state } of rows) {
      const args = state === "standby" ? ["retire", "--force"] : ["abandon"];
      await this.tool("services/reindexer/src/cli.ts", [...args, `--index=${index}`]);
      this.note(`Removed ${index}, which was ${state}`);
    }
  }
}
