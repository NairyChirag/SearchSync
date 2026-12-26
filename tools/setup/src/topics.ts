import { KafkaJS } from "@confluentinc/kafka-javascript";
import type { TopicSpec } from "@searchsync/contracts";
import { fetchRetentionMs } from "./describe-configs.ts";

export const createKafka = (brokers: string): KafkaJS.Kafka =>
  new KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(","), logLevel: KafkaJS.logLevel.ERROR },
  });

export interface ActualTopic {
  partitions: number;
  retentionMs: number;
}

/** What is wrong with a topic that already exists. Empty if it matches. */
export function topicDifferences(expected: TopicSpec, actual: ActualTopic): string[] {
  const differences: string[] = [];
  if (actual.partitions !== expected.partitions) {
    differences.push(
      `${expected.name} has ${actual.partitions} partitions, expected ${expected.partitions}`,
    );
  }
  if (actual.retentionMs !== expected.retentionMs) {
    differences.push(
      `${expected.name} keeps messages for ${actual.retentionMs} ms, expected ${expected.retentionMs} ms`,
    );
  }
  return differences;
}

/** The names of the topics that do not exist. */
export async function missingTopics(
  brokers: string,
  specs: readonly TopicSpec[],
): Promise<string[]> {
  const admin = createKafka(brokers).admin();
  await admin.connect();
  try {
    const names = new Set(await admin.listTopics());
    return specs.map(({ name }) => name).filter((name) => !names.has(name));
  } finally {
    await admin.disconnect();
  }
}

/**
 * Creates the missing topics and returns their names. An existing topic that does not match is an
 * error, never changed here: more partitions would move keys to other partitions, and shorter
 * retention could delete messages that are still needed.
 */
export async function ensureTopics(
  brokers: string,
  specs: readonly TopicSpec[],
): Promise<string[]> {
  const admin = createKafka(brokers).admin();
  await admin.connect();
  try {
    const names = new Set(await admin.listTopics());
    const existing = specs.filter(({ name }) => names.has(name));
    const missing = specs.filter(({ name }) => !names.has(name));

    if (existing.length > 0) {
      const topics = existing.map(({ name }) => name);
      const metadata = await admin.fetchTopicMetadata({ topics });
      const partitions = new Map(metadata.map((topic) => [topic.name, topic.partitions.length]));
      const retention = await fetchRetentionMs(brokers, topics);
      const differences = existing.flatMap((spec) =>
        topicDifferences(spec, {
          partitions: partitions.get(spec.name) ?? 0,
          retentionMs: retention.get(spec.name) ?? Number.NaN,
        }),
      );
      if (differences.length > 0) {
        throw new Error(
          `Existing topics do not match the contracts:\n  ${differences.join("\n  ")}`,
        );
      }
    }

    if (missing.length > 0) {
      await admin.createTopics({
        topics: missing.map(({ name, partitions, retentionMs }) => ({
          topic: name,
          numPartitions: partitions,
          // The local broker is a single node.
          replicationFactor: 1,
          configEntries: [{ name: "retention.ms", value: String(retentionMs) }],
        })),
      });
    }
    return missing.map(({ name }) => name);
  } finally {
    await admin.disconnect();
  }
}
