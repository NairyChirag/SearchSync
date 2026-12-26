import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import type { ClientBase } from "pg";
import { from as copyFrom } from "pg-copy-streams";

const CHUNK_LENGTH = 64 * 1024;

/** True if any domain table has at least one row. */
export async function hasData(client: Pick<ClientBase, "query">): Promise<boolean> {
  const { rows } = await client.query<{ found: boolean }>(`
    SELECT EXISTS (SELECT FROM seller) OR EXISTS (SELECT FROM category)
        OR EXISTS (SELECT FROM product) OR EXISTS (SELECT FROM product_category) AS found`);
  return rows[0]?.found === true;
}

/** Streams rows of COPY text into `target`, such as "seller (id, name)". Returns the row count. */
export async function copyRows(
  client: ClientBase,
  target: string,
  rows: Iterable<string>,
): Promise<number> {
  const copy = client.query(copyFrom(`COPY ${target} FROM STDIN`));
  // pipeline() waits whenever the socket is full, so only a few chunks are in memory at once.
  await pipeline(Readable.from(inChunks(rows), { highWaterMark: 2 }), copy);
  return copy.rowCount;
}

function* inChunks(rows: Iterable<string>): Generator<Buffer> {
  let chunk = "";
  for (const row of rows) {
    chunk += row;
    if (chunk.length >= CHUNK_LENGTH) {
      yield Buffer.from(chunk);
      chunk = "";
    }
  }
  if (chunk) yield Buffer.from(chunk);
}
