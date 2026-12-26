import { setTimeout as sleep } from "node:timers/promises";
import kafkaClient, {
  type ConsumerGlobalConfig,
  type KafkaConsumer,
  type LibrdKafkaError,
  type Message,
} from "@confluentinc/kafka-javascript";
import { errorText, type Log } from "./log.ts";

const IDLE_POLL_MS = 50;
const KEEP_ALIVE_MS = 1_000;

/** librdkafka's code for "you have been given these partitions"; the other one takes them away. */
const ASSIGN_PARTITIONS = -175;

export interface ConsumeOptions {
  brokers: string;
  groupId: string;
  topics: readonly string[];
  log: Log;
  /** Finishes the batch in progress, commits it and leaves the group. */
  signal: AbortSignal;
  tuning?: ConsumerTuning | undefined;
}

export interface ConsumerTuning {
  maxMessages?: number;
  /** How long to wait for more messages after the first one. */
  lingerMs?: number;
  /** A batch that takes longer than this pauses fetching. */
  pauseAfterMs?: number;
  /** Extra librdkafka settings. */
  client?: ConsumerGlobalConfig;
}

/**
 * Calls `handle` with one batch at a time, taken from all assigned partitions together, and
 * commits the batch when `handle` resolves. A group without offsets starts at the earliest
 * message. Rejects when `handle` rejects, without committing.
 *
 * `handle` may take any amount of time. librdkafka sends heartbeats from its own thread, but
 * expels a consumer that stops polling (max.poll.interval.ms). So while a batch is slow, this
 * pauses the partitions and keeps polling, which returns nothing but keeps the membership.
 *
 * This uses the client's callback API, because the KafkaJS-like one polls only between batches
 * and never mixes partitions in one batch.
 *
 * A rebalance during a batch needs no special care: whoever gets the partition starts at the last
 * commit and repeats some messages, which is harmless here.
 */
export async function consumeBatches(
  options: ConsumeOptions,
  handle: (messages: Message[]) => Promise<void>,
): Promise<void> {
  const { topics, log, signal, tuning = {} } = options;
  const { maxMessages = 500, lingerMs = 50, pauseAfterMs = 2_000 } = tuning;
  const consumer = await connect(options);
  // Messages of partitions that were assigned while a batch was being handled.
  let early: Message[] = [];
  let mayBePaused = false;
  // A partition that is taken away while paused is still paused when it comes back.
  consumer.on("rebalance", () => {
    mayBePaused = true;
  });

  const poll = (limit: number): Promise<Message[]> =>
    new Promise((resolve, reject) => {
      consumer.consume(limit, (error: LibrdKafkaError | null, messages) => {
        if (!error) return resolve(messages);
        if (error.isFatal) return reject(error);
        log("warn", "Kafka poll failed", { error: errorText(error) });
        resolve([]);
      });
    });

  const nextBatch = async (): Promise<Message[]> => {
    const batch = early;
    early = [];
    let deadline = batch.length > 0 ? Date.now() + lingerMs : Number.POSITIVE_INFINITY;
    while (!signal.aborted && batch.length < maxMessages && Date.now() < deadline) {
      if (mayBePaused) {
        mayBePaused = false;
        consumer.resume(consumer.assignments());
      }
      const messages = await poll(maxMessages - batch.length);
      if (messages.length === 0) {
        await sleep(Math.min(IDLE_POLL_MS, lingerMs));
        continue;
      }
      if (batch.length === 0) deadline = Date.now() + lingerMs;
      batch.push(...messages);
    }
    return batch;
  };

  const keepPollingDuring = async (work: Promise<void>): Promise<void> => {
    let running = true;
    const finished = work
      .catch(() => {})
      .then(() => {
        running = false;
      });
    const finishedWithin = (ms: number) =>
      Promise.race([finished, sleep(ms, undefined, { ref: false })]);

    await finishedWithin(pauseAfterMs);
    while (running) {
      // Every time, because a rebalance can add partitions that are not paused.
      consumer.pause(consumer.assignments());
      mayBePaused = true;
      early.push(...(await poll(maxMessages)));
      await finishedWithin(KEEP_ALIVE_MS);
    }
    await work;
  };

  try {
    consumer.subscribe([...topics]);
    while (!signal.aborted) {
      const batch = await nextBatch();
      if (signal.aborted) break;
      await keepPollingDuring(handle(batch));
      commit(consumer, batch, log);
    }
  } catch (error) {
    if (!signal.aborted) throw error;
    log("info", "Stopped during a batch, which will be repeated", { error: errorText(error) });
  } finally {
    await new Promise((resolve) => consumer.disconnect(resolve));
  }
}

async function connect(options: ConsumeOptions): Promise<KafkaConsumer> {
  const { brokers, groupId, log, tuning } = options;
  const consumer = new kafkaClient.KafkaConsumer(
    {
      "bootstrap.servers": brokers,
      "group.id": groupId,
      "enable.auto.commit": false,
      rebalance_cb: true,
      offset_commit_cb: true,
      ...tuning?.client,
    },
    { "auto.offset.reset": "earliest" },
  );
  // The loop above does its own waiting, so that no thread of Node's small pool is blocked.
  consumer.setDefaultConsumeTimeout(0);
  consumer.on("event.error", (error) => {
    log("warn", "Kafka client error", { error: errorText(error) });
  });
  consumer.on("rebalance", (event, partitions) => {
    const change = event.code === ASSIGN_PARTITIONS ? "assigned" : "revoked";
    log("info", `Partitions ${change}`, { groupId, partitions: partitions.length });
  });
  consumer.on("offset.commit", (error) => {
    if (error) log("warn", "Commit failed, messages may repeat", { error: errorText(error) });
  });
  await new Promise<void>((resolve, reject) => {
    consumer.connect({ timeout: 10_000 }, (error) => (error ? reject(error) : resolve()));
  });
  return consumer;
}

/** Does not wait for the broker: a lost commit only means repeated messages. */
function commit(consumer: KafkaConsumer, batch: readonly Message[], log: Log): void {
  // A partition that was taken away has a new owner, whose later commit this would undo.
  const assigned = new Set(consumer.assignments().map(partitionKey));
  const next = new Map<string, { topic: string; partition: number; offset: number }>();
  for (const { topic, partition, offset } of batch) {
    const key = partitionKey({ topic, partition });
    if (assigned.has(key) && offset >= (next.get(key)?.offset ?? 0)) {
      next.set(key, { topic, partition, offset: offset + 1 });
    }
  }
  if (next.size === 0) return;
  try {
    consumer.commit([...next.values()]);
  } catch (error) {
    log("warn", "Commit failed, messages may repeat", { error: errorText(error) });
  }
}

const partitionKey = ({ topic, partition }: { topic: string; partition: number }): string =>
  `${topic}/${partition}`;
