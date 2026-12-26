import kafkaClient, { type TopicPartitionOffset } from "@confluentinc/kafka-javascript";

export interface PartitionProgress {
  topic: string;
  partition: string;
  /** The oldest message that still exists. */
  low: bigint;
  /** The offset of the next message. */
  high: bigint;
  /** The next message for the group, or null if it has not committed anything. */
  committed: bigint | null;
}

export interface LagReader {
  progress(group: string, topics: readonly string[]): Promise<PartitionProgress[]>;
  /** Messages in each topic that the group has not finished. Everything, if it never committed. */
  read(group: string, topics: readonly string[]): Promise<Map<string, number>>;
  close(): Promise<void>;
}

const TIMEOUT_MS = 10_000;

type Callback<T> = (error: { message: string } | null | undefined, value: T) => void;
const promise = <T>(call: (done: Callback<T>) => void): Promise<T> =>
  new Promise((resolve, reject) => {
    call((error, value) =>
      error ? reject(new Error(error.message, { cause: error })) : resolve(value),
    );
  });

/**
 * Reads positions through consumers that never subscribe, and so never join the group. The admin
 * client could do this in one call, but version 1.11.1 of the library aborts the whole process if
 * the broker goes away during an admin request.
 */
export function createLagReader(brokers: string): LagReader {
  const consumers = new Map<string, Promise<kafkaClient.KafkaConsumer>>();

  const consumerOf = (group: string): Promise<kafkaClient.KafkaConsumer> => {
    const existing = consumers.get(group);
    if (existing) return existing;
    const consumer = new kafkaClient.KafkaConsumer(
      { "bootstrap.servers": brokers, "group.id": group, "enable.auto.commit": false },
      {},
    );
    // Without a listener, a lost connection would end the process. The calls below fail anyway.
    consumer.on("event.error", () => {});
    const connected = promise((done) => consumer.connect({ timeout: TIMEOUT_MS }, done)).then(
      () => consumer,
      (error) => {
        consumers.delete(group);
        throw error;
      },
    );
    consumers.set(group, connected);
    return connected;
  };

  const reader: LagReader = {
    async progress(group, topics) {
      const consumer = await consumerOf(group);
      const partitions: { topic: string; partition: number }[] = [];
      for (const topic of topics) {
        const metadata = await promise<kafkaClient.Metadata>((done) =>
          consumer.getMetadata({ topic, timeout: TIMEOUT_MS }, done),
        );
        const found = metadata.topics.find(({ name }) => name === topic)?.partitions ?? [];
        if (found.length === 0) throw new Error(`Topic ${topic} does not exist`);
        partitions.push(...found.map(({ id }) => ({ topic, partition: id })));
      }
      const committed = await promise<TopicPartitionOffset[]>((done) =>
        consumer.committed(partitions, TIMEOUT_MS, done),
      );
      const progress: PartitionProgress[] = [];
      for (const { topic, partition } of partitions) {
        const { lowOffset, highOffset } = await promise<kafkaClient.WatermarkOffsets>((done) =>
          consumer.queryWatermarkOffsets(topic, partition, TIMEOUT_MS, done),
        );
        const offset = committed.find(
          (c) => c.topic === topic && c.partition === partition,
        )?.offset;
        progress.push({
          topic,
          partition: String(partition),
          low: BigInt(lowOffset),
          high: BigInt(highOffset),
          // Without a commit it is undefined or a negative number.
          committed: typeof offset === "number" && offset >= 0 ? BigInt(offset) : null,
        });
      }
      return progress;
    },

    async read(group, topics) {
      const lag = new Map(topics.map((topic) => [topic, 0]));
      for (const { topic, low, high, committed } of await reader.progress(group, topics)) {
        const position = committed === null || committed < low ? low : committed;
        const left = high > position ? Number(high - position) : 0;
        lag.set(topic, (lag.get(topic) ?? 0) + left);
      }
      return lag;
    },

    async close() {
      for (const connected of consumers.values()) {
        const consumer = await connected.catch(() => undefined);
        if (consumer) await promise((done) => consumer.disconnect(done)).catch(() => {});
      }
    },
  };
  return reader;
}
