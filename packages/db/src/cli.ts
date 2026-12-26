import { loadConfig } from "@searchsync/contracts";
import { migrate } from "./index.ts";

const applied = await migrate(loadConfig().DATABASE_URL);
console.log(applied.length > 0 ? `Applied ${applied.join(", ")}` : "Nothing to apply");
