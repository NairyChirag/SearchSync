import type { TableName } from "@searchsync/contracts";

type Row = Record<string, unknown>;

export interface EventParts {
  table: TableName;
  op: "c" | "u" | "d" | "r" | "t";
  before?: Row | null;
  after?: Row | null;
  txId?: number;
}

/** A change event as Debezium writes it, without schemas. */
export const changeEvent = ({ table, op, before = null, after = null, txId = 1_000 }: EventParts) =>
  JSON.stringify({
    before,
    after,
    source: { ts_ms: 1_798_318_765_870, schema: "public", table, txId, lsn: 397_948_104 },
    op,
    ts_ms: 1_798_318_766_068,
  });
