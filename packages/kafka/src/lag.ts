import kafkaClient from "@confluentinc/kafka-javascript";
import type { Log } from "./log.ts";
import { clientLogger } from "./publisher.ts";

export interface LagReader {
  /** Messages in each topic that the group has not finished. Everything, if it never committed. */
  read(group: string, topics: readonly string[]): Promise<Map<string, number>>;
  close(): Promise<void>;
}

export async function createLagReader(brokers: string, log: Log): Promise<LagReader> {
  const admin = new kafkaClient.KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(","), logger: clientLogger(log) },
  }).admin();
  await admin.connect();
  return {
    async read(group, topics) {
      const lag = new Map<string, number>();
      const fetched = await admin.fetchOffsets({ groupId: group, topics: [...topics] });
      for (const topic of topics) {
        const partitions = fetched.find((entry) => entry.topic === topic)?.partitions ?? [];
        const committed = new Map(partitions.map((p) => [p.partition, Number(p.offset)]));
        let total = 0;
        for (const { partition, low, high } of await admin.fetchTopicOffsets(topic)) {
          const position = Math.max(committed.get(partition) ?? -1, Number(low));
          total += Math.max(0, Number(high) - position);
        }
        lag.set(topic, total);
      }
      return lag;
    },
    close: () => admin.disconnect(),
  };
}
