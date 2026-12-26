import { loadConfig } from "@searchsync/contracts";
import { createSearchClient } from "@searchsync/search";
import { buildApp } from "./app.ts";

const config = loadConfig();
const client = createSearchClient(config.OPENSEARCH_URL, { retries: 1 });
const app = buildApp(client, { logger: true });

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    await app.close();
    await client.close();
  });
}

await app.listen({ host: process.env.HOST || "127.0.0.1", port: config.SEARCH_API_PORT });
