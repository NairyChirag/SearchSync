import { parseArgs } from "node:util";
import { bigintString, FIRST_INDEX, loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { createDirtyPublisher, createLog } from "@searchsync/kafka";
import { requeueParked } from "./requeue.ts";

const { values } = parseArgs({
  options: {
    index: { type: "string", default: FIRST_INDEX },
    product: { type: "string" },
    all: { type: "boolean", default: false },
  },
});

const { index, product, all } = values;
const validProduct = product === undefined || bigintString.safeParse(product).success;
if (all === (product !== undefined) || !validProduct) {
  console.error("Usage: npm run unpark -- [--index=products_v1] (--product=<id> | --all)");
  process.exit(2);
}

const config = loadConfig();
const pool = createPool(config.DATABASE_URL);
const publisher = await createDirtyPublisher(config.KAFKA_BROKERS, createLog("unpark"));
try {
  const requeued = await requeueParked(pool, publisher, index, product);
  if (product !== undefined && requeued === 0) {
    console.error(`Product ${product} is not parked for ${index}`);
    process.exitCode = 1;
  } else {
    console.log(`Asked for ${requeued} parked products of ${index} to be indexed again`);
  }
} finally {
  await publisher.close();
  await pool.end();
}
