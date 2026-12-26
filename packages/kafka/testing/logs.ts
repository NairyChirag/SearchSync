import type { Log, LogLevel } from "../src/log.ts";

export interface LogEntry {
  level: LogLevel;
  message: string;
  fields: Record<string, unknown>;
}

export function collectLogs(): { entries: LogEntry[]; log: Log } {
  const entries: LogEntry[] = [];
  return {
    entries,
    log: (level, message, fields = {}) => {
      entries.push({ level, message, fields });
    },
  };
}
