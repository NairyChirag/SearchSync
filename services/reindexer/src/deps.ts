import type { Client } from "@opensearch-project/opensearch";
import type { Pool } from "pg";
import type { DirtyTopics } from "./topics.ts";

export type LogLevel = "info" | "warn" | "error";
export type Log = (level: LogLevel, message: string, fields?: Record<string, unknown>) => void;

/** What every command needs. Aborting the signal stops it; running it again continues. */
export interface ReindexDeps {
  pool: Pool;
  search: Client;
  topics: DirtyTopics;
  log: Log;
  signal: AbortSignal;
}

export const errorText = (error: unknown): string =>
  error instanceof Error ? `${error.name}: ${error.message}` : String(error);
