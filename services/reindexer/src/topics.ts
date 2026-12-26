import kafkaClient, { type KafkaJS } from "@confluentinc/kafka-javascript";
import { DIRTY_BULK, DIRTY_LIVE } from "@searchsync/contracts";
import { createLagReader, type PartitionProgress } from "@searchsync/kafka";
import type { Log } from "./deps.ts";

export const dirtyTopics = [DIRTY_LIVE, DIRTY_BULK] as const;

/** topic -> partition -> offset, as stored in index_build.start_offsets. */
export type Offsets = Record<string, Record<string, string>>;

/** The dirty topics and the consumer groups that read them. */
export interface DirtyTopics {
  /** The current end of every partition. Rejects if a topic does not exist. */
  endOffsets(): Promise<Offsets>;
  progress(group: string): Promise<PartitionProgress[]>;
  /** Sets the position of a group without members. */
  commit(group: string, offsets: Offsets): Promise<void>;
  /** Whether anything consumes with this group. */
  isInUse(group: string): Promise<boolean>;
  /** Does nothing if the group does not exist. */
  deleteGroup(group: string): Promise<void>;
  close(): Promise<void>;
}

const TIMEOUT_MS = 30_000;
const GROUP_ID_NOT_FOUND = 69;

export async function connectTopics(brokers: string, log: Log): Promise<DirtyTopics> {
  const kafka = new kafkaClient.KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(","), logger: clientLogger(log) },
  });
  const reader = createLagReader(brokers);
  const admin = kafka.admin();
  await admin.connect();

  // Not describeGroups: in version 1.11.1 it crashes the process when the broker answers late.
  const isInUse = async (group: string): Promise<boolean> => {
    const { groups, errors } = await admin.listGroups({ timeout: TIMEOUT_MS });
    // The list can be incomplete, and a missing group would look unused.
    if (errors.length > 0) throw new Error(`Cannot list the groups: ${errors[0]?.message}`);
    const state = groups.find(({ groupId }) => groupId === group)?.state;
    const { EMPTY, DEAD } = kafkaClient.KafkaJS.ConsumerGroupStates;
    return state !== undefined && state !== EMPTY && state !== DEAD;
  };

  const watermarks = async (topic: string) => {
    try {
      return await admin.fetchTopicOffsets(topic, {
        timeout: TIMEOUT_MS,
        isolationLevel: kafkaClient.KafkaJS.IsolationLevel.READ_UNCOMMITTED,
      });
    } catch (cause) {
      throw new Error(`Cannot read the offsets of topic ${topic}. Does it exist?`, { cause });
    }
  };

  return {
    isInUse,

    async endOffsets() {
      const offsets: Offsets = {};
      for (const topic of dirtyTopics) {
        const partitions = await watermarks(topic);
        offsets[topic] = Object.fromEntries(partitions.map((p) => [p.partition, p.high]));
      }
      return offsets;
    },

    progress: (group) => reader.progress(group, dirtyTopics),

    async commit(group, offsets) {
      // Redpanda lets an outsider overwrite the offsets of a group that is in use.
      if (await isInUse(group)) {
        throw new Error(`Refusing to set the offsets of ${group}: something is consuming with it`);
      }
      // The admin client cannot set offsets. A consumer that never subscribes can, and it does
      // not become a member of the group.
      const consumer = kafka.consumer({ kafkaJS: { groupId: group, autoCommit: false } });
      await consumer.connect();
      try {
        await consumer.commitOffsets(
          Object.entries(offsets).flatMap(([topic, partitions]) =>
            Object.entries(partitions).map(([partition, offset]) => ({
              topic,
              partition: Number(partition),
              offset,
            })),
          ),
        );
      } finally {
        await consumer.disconnect();
      }
    },

    async deleteGroup(group) {
      try {
        await admin.deleteGroups([group], { timeout: TIMEOUT_MS });
      } catch (error) {
        const { groups = [] } = error as { groups?: { errorCode?: number }[] };
        if (groups[0]?.errorCode !== GROUP_ID_NOT_FOUND) throw error;
      }
    },

    async close() {
      await Promise.all([admin.disconnect(), reader.close()]);
    },
  };
}

/** How many messages the group still has to read. */
export const lagOf = (progress: readonly PartitionProgress[]): number =>
  progress.reduce((lag, { low, high, committed }) => lag + Number(high - (committed ?? low)), 0);

function clientLogger(log: Log): KafkaJS.Logger {
  const logger: KafkaJS.Logger = {
    debug: () => {},
    info: () => {},
    warn: (message) => log("warn", message),
    error: (message) => log("error", message),
    namespace: () => logger,
    setLogLevel: () => {},
  };
  return logger;
}
