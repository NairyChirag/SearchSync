import { loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { buildApp } from "./app.ts";

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const app = buildApp(pool, { logger: true });

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    // Waits for requests in progress, so the pool must close after it.
    await app.close();
    await pool.end();
  });
}

await app.listen({ host: process.env.HOST || "127.0.0.1", port: config.WRITE_API_PORT });
