import kafkaClient, { type KafkaJS } from "@confluentinc/kafka-javascript";
import { DIRTY_BULK, DIRTY_LIVE, type DirtyMessage } from "@searchsync/contracts";
import { startRedpandaContainer } from "../../../packages/kafka/testing/redpanda.ts";

export interface TestRedpanda {
  brokers: string;
  kafka: KafkaJS.Kafka;
  admin: KafkaJS.Admin;
  createDirtyTopics(): Promise<void>;
  /** What the router does once a change is visible. */
  markDirty(topic: string, productIds: readonly string[]): Promise<void>;
  stop(): Promise<void>;
}

const PARTITIONS = 3;

export async function startRedpanda(): Promise<TestRedpanda> {
  const { container, brokers } = await startRedpandaContainer();
  const { Kafka, logLevel } = kafkaClient.KafkaJS;
  const kafka = new Kafka({ kafkaJS: { brokers: [brokers], logLevel: logLevel.NOTHING } });
  const admin = kafka.admin();
  const producer = kafka.producer({ kafkaJS: { acks: -1 } });
  await Promise.all([admin.connect(), producer.connect()]);
  return {
    brokers,
    kafka,
    admin,
    async createDirtyTopics() {
      await admin.createTopics({
        topics: [DIRTY_LIVE, DIRTY_BULK].map((topic) => ({ topic, numPartitions: PARTITIONS })),
      });
    },
    async markDirty(topic, productIds) {
      if (productIds.length === 0) return;
      await producer.send({
        topic,
        messages: productIds.map((productId) => ({
          key: productId,
          value: JSON.stringify({
            v: 1,
            productId,
            cause: { kind: "repair", source: "reconciler" },
            emittedAtMs: Date.now(),
          } satisfies DirtyMessage),
        })),
      });
    },
    async stop() {
      await Promise.all([admin.disconnect(), producer.disconnect()]);
      await container.stop();
    },
  };
}
