import { createServer } from "node:net";
import kafkaClient from "@confluentinc/kafka-javascript";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, beforeAll } from "vitest";
import { createLagReader, type LagReader } from "../src/lag.ts";

export interface TestMessage {
  key: string;
  value: string | null;
}

export interface TestRedpanda {
  readonly brokers: string;
  createTopic(topic: string, partitions: number): Promise<void>;
  send(topic: string, messages: TestMessage[]): Promise<void>;
  /** How many messages in the topics the group has not committed. */
  lag(group: string, topics: readonly string[]): Promise<number>;
}

const { Kafka, logLevel } = kafkaClient.KafkaJS;

/** One Redpanda container for the calling test file. */
export function useRedpanda(): TestRedpanda {
  let reader: LagReader;
  let brokers: string;
  let container: StartedTestContainer;
  let admin: ReturnType<InstanceType<typeof Kafka>["admin"]>;
  let producer: ReturnType<InstanceType<typeof Kafka>["producer"]>;

  beforeAll(async () => {
    // Clients connect to the address that the broker advertises, so the port must be known first.
    const port = await freePort();
    brokers = `127.0.0.1:${port}`;
    container = await new GenericContainer("redpandadata/redpanda:v26.3.2")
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
    const kafka = new Kafka({ kafkaJS: { brokers: [brokers], logLevel: logLevel.ERROR } });
    admin = kafka.admin();
    reader = createLagReader(brokers);
    producer = kafka.producer();
    await Promise.all([admin.connect(), producer.connect()]);
  });

  afterAll(async () => {
    await Promise.all([admin?.disconnect(), producer?.disconnect(), reader?.close()]);
    await container?.stop();
  });

  return {
    get brokers() {
      return brokers;
    },
    async createTopic(topic, numPartitions) {
      await admin.createTopics({ topics: [{ topic, numPartitions, replicationFactor: 1 }] });
    },
    async send(topic, messages) {
      await producer.send({ topic, messages });
    },
    async lag(group, topics) {
      const lags = await reader.read(group, topics);
      return [...lags.values()].reduce((sum, messages) => sum + messages, 0);
    },
  };
}

export async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  await new Promise((resolve) => server.close(resolve));
  if (address === null || typeof address === "string") throw new Error("No port");
  return address.port;
}
