import { parseArgs } from "node:util";
import { loadConfig } from "@searchsync/contracts";
import { Lab } from "./lab.ts";
import { scenarios } from "./scenarios.ts";

// npm run fault -- 1 3 [--full]   Without numbers it runs all of them.
const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { full: { type: "boolean", default: false } },
});
const chosen = scenarios.filter(
  ({ id }) => positionals.length === 0 || positionals.includes(`${id}`),
);
if (chosen.length === 0 || (positionals.length > 0 && chosen.length < positionals.length)) {
  console.error("Usage: npm run fault -- [number ...] [--full]");
  for (const { id, name } of scenarios) console.error(`  ${id}  ${name}`);
  process.exit(2);
}

const results: { fault: number; name: string; result: string; seconds: number }[] = [];
for (const { id, name, seconds, run } of chosen) {
  console.log(`\nFault ${id}: ${name}`);
  const startedAt = Date.now();
  const lab = await Lab.connect(loadConfig());
  let result = "passed";
  try {
    await lab.compose("up", "-d", "--wait");
    await lab.expectConverged();
    lab.note("Healthy before the fault");
    await run(lab, values.full ? seconds.full : seconds.quick);
  } catch (error) {
    result = `FAILED: ${error instanceof Error ? error.message : error}`;
    process.exitCode = 1;
  } finally {
    await lab.close();
  }
  console.log(result);
  results.push({ fault: id, name, result, seconds: Math.round((Date.now() - startedAt) / 1000) });
}
console.table(results);
process.exit();
