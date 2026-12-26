import { createServer, request as forward } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";

// Stands between the indexer and OpenSearch, and can make it slow and overloaded.
// GET /_chaos returns what happened since the last call, POST /_chaos changes the behaviour.
const target = new URL(process.env.CHAOS_TARGET ?? "http://opensearch:9200");
const chaos = { delayMs: 0, rejectRate: 0 };
const none = { bulkRequests: 0, rejected: 0, mostAtOnce: 0 };
let stats = { ...none };
let running = 0;

createServer(async (incoming, outgoing) => {
  if (incoming.url === "/_chaos") {
    if (incoming.method === "POST") {
      let body = "";
      for await (const chunk of incoming) body += chunk;
      Object.assign(chaos, JSON.parse(body));
    }
    outgoing.end(JSON.stringify(stats));
    stats = { ...none };
    return;
  }
  const bulk = incoming.url?.includes("_bulk") === true;
  if (bulk) {
    running++;
    stats.bulkRequests++;
    stats.mostAtOnce = Math.max(stats.mostAtOnce, running);
    outgoing.once("close", () => running--);
  }
  await sleep(chaos.delayMs);
  if (bulk && Math.random() < chaos.rejectRate) {
    stats.rejected++;
    incoming.resume();
    outgoing.writeHead(429, { "content-type": "application/json" });
    outgoing.end(
      JSON.stringify({
        error: { type: "rejected_execution_exception", reason: "chaos" },
        status: 429,
      }),
    );
    return;
  }
  const { method, url: path, headers } = incoming;
  const upstream = forward(
    { host: target.hostname, port: target.port, method, path, headers },
    (answer) => {
      outgoing.writeHead(answer.statusCode ?? 502, answer.headers);
      answer.pipe(outgoing);
    },
  );
  upstream.on("error", () => outgoing.destroy());
  incoming.pipe(upstream);
}).listen(9299);
