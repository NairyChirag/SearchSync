import { CONNECTOR_NAME, loadConfig, REPLICATION_SLOT } from "@searchsync/contracts";
import { setupPipeline } from "./index.ts";
import { reason } from "./wait.ts";

const slotMessages = {
  create: "created",
  record: "existed without a record, now recorded",
  none: "already set up",
};

try {
  const { createdTopics, slot } = await setupPipeline(loadConfig());
  console.log(`Topics created: ${createdTopics.join(", ") || "none, all exist"}`);
  console.log(`Replication slot ${REPLICATION_SLOT}: ${slotMessages[slot]}`);
  console.log(`Connector ${CONNECTOR_NAME}: running`);
} catch (error) {
  console.error(`Pipeline setup failed. ${reason(error)}`);
  process.exitCode = 1;
}
