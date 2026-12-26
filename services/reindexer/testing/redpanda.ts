import { createServer } from "node:net";
import kafkaClient, { type KafkaJS } from "@confluentinc/kafka-javascript";
import { DIRTY_BULK, DIRTY_LIVE, type DirtyMessage } from "@searchsync/contracts";
import { GenericContainer, Wait } from "testcontainers";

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
  // Clients connect to the address that the broker advertises, so the port must be known first.
  const port = await freePort();
  const brokers = `127.0.0.1:${port}`;
  const container = await new GenericContainer("redpandadata/redpanda:v26.3.2")
    .withExposedPorts({ container: port, host: port })
    .withCommand([
      "redpanda",
      "start",
      "--mode=dev-container",
      "--smp=1",
      "--memory=512M",
      `--kafka-addr=PLAINTEXT://0.0.0.0:${port}`,
      `--advertise-kafka-addr=PLAINTEXT://${brokers}`,
      "--set",
      "redpanda.auto_create_topics_enabled=false",
    ])
    .withWaitStrategy(Wait.forLogMessage(/Successfully started Redpanda!/))
    .start();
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

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  await new Promise((resolve) => server.close(resolve));
  if (address === null || typeof address === "string") throw new Error("No port");
  return address.port;
}
