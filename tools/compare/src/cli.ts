import { parseArgs } from "node:util";
import { loadConfig, SEARCH_ALIAS } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createSearchClient } from "@searchsync/search";
import { compare } from "./index.ts";

const { values } = parseArgs({ options: { index: { type: "string" } } });
const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const client = createSearchClient(config.OPENSEARCH_URL);

try {
  const index = values.index ?? (await liveIndex());
  const started = performance.now();
  const result = await compare(pool, client, index);
  const seconds = ((performance.now() - started) / 1000).toFixed(1);
  console.log(
    `${index}: ${result.products} products and ${result.documents} documents checked in ${seconds} s`,
  );
  const { rows } = await pool.query(
    "SELECT count(*)::int AS parked FROM pipeline.parked_document WHERE index_name = $1",
    [index],
  );
  if (rows[0].parked > 0) console.log(`${rows[0].parked} parked documents (expected to differ)`);
  if (result.differenceCount === 0) console.log("No differences");
  else {
    console.log(`${result.differenceCount} differences, for example:`);
    for (const difference of result.examples) console.log(" ", JSON.stringify(difference));
    process.exitCode = 1;
  }
} finally {
  await Promise.all([pool.end(), client.close()]);
}

/** Reads by id ignore an alias's filter, so the comparison needs the index behind it. */
async function liveIndex(): Promise<string> {
  const { body } = await client.indices.getAlias({ name: SEARCH_ALIAS });
  const [index, ...others] = Object.keys(body);
  if (!index || others.length > 0) throw new Error(`Alias ${SEARCH_ALIAS} must have one index`);
  return index;
}
