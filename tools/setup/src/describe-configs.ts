import { connect } from "node:net";

// @confluentinc/kafka-javascript can set a topic's config but not read it back (as of 1.11.1), so
// this sends the one Kafka request we need by hand: DescribeConfigs, version 1.
// https://kafka.apache.org/protocol.html#The_Messages_DescribeConfigs
const DESCRIBE_CONFIGS = 32;
const VERSION = 1;
const TOPIC = 2;
const RETENTION = "retention.ms";

/** Each topic's retention.ms, as the broker applies it. */
export async function fetchRetentionMs(
  brokers: string,
  topics: string[],
): Promise<Map<string, number>> {
  // Any broker can answer for any topic.
  const [broker = ""] = brokers.split(",");
  return decodeResponse(await exchange(broker, encodeRequest(topics)));
}

export function encodeRequest(topics: string[]): Buffer {
  const body = Buffer.concat([
    int16(DESCRIBE_CONFIGS),
    int16(VERSION),
    int32(0), // correlation id: there is only one request per connection
    string("searchsync-setup"),
    int32(topics.length),
    ...topics.flatMap((topic) => [int8(TOPIC), string(topic), int32(1), string(RETENTION)]),
    int8(0), // no synonyms
  ]);
  return Buffer.concat([int32(body.length), body]);
}

/** Takes the response without its leading size. */
export function decodeResponse(response: Buffer): Map<string, number> {
  const read = reader(response);
  read.int32(); // correlation id
  read.int32(); // throttle time
  const retention = new Map<string, number>();
  for (let topics = read.int32(); topics > 0; topics--) {
    const error = read.int16();
    const message = read.string();
    read.int8(); // resource type
    const topic = read.string() ?? "";
    if (error !== 0) {
      throw new Error(`Cannot read the config of topic ${topic}: ${message ?? `error ${error}`}`);
    }
    for (let configs = read.int32(); configs > 0; configs--) {
      const name = read.string();
      const value = read.string();
      read.int8(); // read-only
      read.int8(); // source
      read.int8(); // sensitive
      for (let synonyms = read.int32(); synonyms > 0; synonyms--) {
        read.string();
        read.string();
        read.int8();
      }
      if (name === RETENTION) retention.set(topic, Number(value));
    }
  }
  return retention;
}

/** Sends one request and returns the response without its leading size. */
function exchange(broker: string, request: Buffer): Promise<Buffer> {
  const [, host, port] = /^(.+):(\d+)$/.exec(broker) ?? [];
  if (!host || !port) throw new Error(`Expected a broker as host:port, got "${broker}"`);
  return new Promise((resolve, reject) => {
    const socket = connect({ host, port: Number(port), timeout: 10_000 });
    const fail = (error: Error): void => {
      socket.destroy();
      reject(error);
    };
    let received: Buffer = Buffer.alloc(0);
    socket.on("connect", () => socket.write(request));
    socket.on("data", (chunk) => {
      received = Buffer.concat([received, chunk]);
      if (received.length < 4) return;
      const end = 4 + received.readInt32BE(0);
      if (received.length < end) return;
      socket.destroy();
      resolve(received.subarray(4, end));
    });
    socket.on("error", fail);
    socket.on("timeout", () => fail(new Error(`${broker} did not answer in 10 s`)));
    socket.on("end", () => fail(new Error(`${broker} closed the connection without answering`)));
  });
}

function int8(value: number): Buffer {
  const buffer = Buffer.alloc(1);
  buffer.writeInt8(value);
  return buffer;
}

function int16(value: number): Buffer {
  const buffer = Buffer.alloc(2);
  buffer.writeInt16BE(value);
  return buffer;
}

function int32(value: number): Buffer {
  const buffer = Buffer.alloc(4);
  buffer.writeInt32BE(value);
  return buffer;
}

const string = (value: string): Buffer =>
  Buffer.concat([int16(Buffer.byteLength(value)), Buffer.from(value)]);

function reader(buffer: Buffer) {
  let position = 0;
  const advance = (size: number): number => {
    position += size;
    return position - size;
  };
  return {
    int8: () => buffer.readInt8(advance(1)),
    int16: () => buffer.readInt16BE(advance(2)),
    int32: () => buffer.readInt32BE(advance(4)),
    string(): string | null {
      const length = this.int16();
      if (length < 0) return null;
      const start = advance(length);
      return buffer.toString("utf8", start, start + length);
    },
  };
}
