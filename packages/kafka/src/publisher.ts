import kafkaClient, { type KafkaJS } from "@confluentinc/kafka-javascript";
import { type DirtyMessage, dirtyMessageKey } from "@searchsync/contracts";
import type { Log } from "./log.ts";

export interface DirtyPublisher {
  /** Resolves once every in-sync replica has every message. */
  publish(topic: string, messages: readonly DirtyMessage[]): Promise<void>;
  close(): Promise<void>;
}

export async function createDirtyPublisher(brokers: string, log: Log): Promise<DirtyPublisher> {
  const kafka = new kafkaClient.KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(","), logger: clientLogger(log) },
  });
  const producer = kafka.producer({ kafkaJS: { acks: -1, allowAutoTopicCreation: false } });
  await producer.connect();
  return {
    async publish(topic, messages) {
      if (messages.length === 0) return;
      await producer.send({
        topic,
        messages: messages.map((message) => ({
          key: dirtyMessageKey(message),
          value: JSON.stringify(message),
        })),
      });
    },
    close: () => producer.disconnect(),
  };
}

export function clientLogger(log: Log): KafkaJS.Logger {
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
