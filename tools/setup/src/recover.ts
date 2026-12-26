import { loadConfig } from "@searchsync/contracts";
import { forgetPosition, waitForConnect } from "./connector.ts";
import { setupPipeline } from "./index.ts";
import { forgetSlot } from "./slot.ts";
import { reason } from "./wait.ts";

// For when the slot, Kafka's data or Postgres itself was lost or replaced (docs/RUNBOOK.md).
// Starts the change stream again from now. Whatever changed in between is still missing from the
// indexes, and only a full reindex brings it back.
try {
  const config = loadConfig();
  await waitForConnect(config.CONNECT_URL);
  await forgetPosition(config.CONNECT_URL);
  await forgetSlot(config.DATABASE_URL);
  await setupPipeline(config);
  console.log("The change stream runs again. Now build a new index and switch to it:");
  console.log("  npm run reindex -- build --index=products_v<next>");
  console.log("  npm run reindex -- switch --index=products_v<next>");
} catch (error) {
  console.error(`Recovery failed. It is safe to run again. ${reason(error)}`);
  process.exitCode = 1;
}
