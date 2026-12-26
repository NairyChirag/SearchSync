import { parseArgs } from "node:util";
import { loadConfig } from "@searchsync/contracts";
import { createPool } from "@searchsync/db";
import { generate, type ScaleName, scales } from "./index.ts";
import { hasData } from "./load.ts";

const { values } = parseArgs({
  options: {
    scale: { type: "string" },
    seed: { type: "string", default: "1" },
    "if-empty": { type: "boolean", default: false },
  },
});

const isScaleName = (name: string | undefined): name is ScaleName =>
  name !== undefined && Object.hasOwn(scales, name);

if (!isScaleName(values.scale) || !/^\d+$/.test(values.seed)) {
  console.error("Usage: npm run seed -- --scale=tiny|small|full [--seed=1] [--if-empty]");
  process.exit(2);
}

const databaseUrl = loadConfig().DATABASE_URL;
if (values["if-empty"] && (await alreadySeeded())) {
  console.log("The domain tables already have rows, nothing to do");
} else {
  const result = await generate(databaseUrl, {
    scale: scales[values.scale],
    seed: Number(values.seed),
  });
  console.log(
    `Loaded ${result.sellers} sellers, ${result.categories} categories, ${result.products} ` +
      `products and ${result.links} links in ${(result.elapsedMs / 1000).toFixed(1)} s`,
  );
}

async function alreadySeeded(): Promise<boolean> {
  const pool = createPool(databaseUrl);
  try {
    return await hasData(pool);
  } finally {
    await pool.end();
  }
}
