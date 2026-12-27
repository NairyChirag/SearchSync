import { setTimeout as sleep } from "node:timers/promises";
import { type Client, errors } from "@opensearch-project/opensearch";
import { SEARCH_ALIAS } from "@searchsync/contracts";
import productsV1 from "../../../packages/contracts/opensearch/products_v1.json" with {
  type: "json",
};
import type { ReindexDeps } from "./deps.ts";

/** The body of a create-index request: only settings and mappings. */
export type IndexDefinition = Record<string, unknown>;

// Changes to indices go through the cluster manager, which has its own 30 s limits.
const ADMIN_REQUEST = { requestTimeout: 90_000 };
const POLL_MS = 1_000;

// Where the index itself remembers the settings it should have after the backfill.
const META_KEY = "searchsync_settings";

interface LiveSettings {
  refresh_interval: string | null;
  number_of_replicas: string | null;
  auto_expand_replicas: string | null;
}

export function checkDefinition(definition: IndexDefinition): void {
  const surplus = Object.keys(definition).filter((key) => key !== "settings" && key !== "mappings");
  // An alias in the file would let searches reach an unfinished index.
  if (surplus.length > 0) throw new Error(`The mapping file must not contain ${surplus}`);
  if (!definition.mappings) throw new Error("The mapping file has no mappings");
}

/** Creates an index with cheap settings for the backfill: no refreshes and no replicas. */
export async function createTargetIndex(
  search: Client,
  index: string,
  definition: IndexDefinition = productsV1,
): Promise<void> {
  await search.indices.create({ index, body: definition }, ADMIN_REQUEST);

  const { body: settings } = await search.indices.getSettings({ index });
  const intended = settings[index]?.settings?.index;
  const live: LiveSettings = {
    refresh_interval: asText(intended?.refresh_interval),
    number_of_replicas: asText(intended?.number_of_replicas),
    auto_expand_replicas: asText(intended?.auto_expand_replicas),
  };
  const { body: mapping } = await search.indices.getMapping({ index });
  const meta = { ...mapping[index]?.mappings._meta, [META_KEY]: live };
  await search.indices.putMapping({ index, body: { _meta: meta } }, ADMIN_REQUEST);
  const cheap = { refresh_interval: "-1", number_of_replicas: 0, auto_expand_replicas: "false" };
  await search.indices.putSettings({ index, body: { index: cheap } }, ADMIN_REQUEST);
}

const asText = (value: unknown): string | null =>
  value === undefined || value === null ? null : String(value);

/** Restores what createTargetIndex changed, and makes everything searchable. */
export async function restoreLiveSettings(search: Client, index: string): Promise<void> {
  const { body: mapping } = await search.indices.getMapping({ index });
  const live = mapping[index]?.mappings._meta?.[META_KEY] as LiveSettings | undefined;
  if (!live) throw new Error(`Index ${index} does not know its own settings`);
  // null means the default.
  await search.indices.putSettings({ index, body: { index: { ...live } } } as never, ADMIN_REQUEST);
  await search.indices.refresh({ index }, ADMIN_REQUEST);
}

export async function waitForGreen(
  { search, signal }: ReindexDeps,
  index: string,
  timeoutMs: number,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const { body } = await search.cluster.health({ index, level: "indices" });
    // Without the index, the cluster still reports a status of its own.
    if (!body.indices?.[index]) throw new Error(`Index ${index} does not exist`);
    if (body.status === "green") return;
    if (Date.now() >= deadline) {
      throw new Error(
        `Index ${index} is ${body.status}, with ${body.unassigned_shards} unassigned shards. ` +
          "Does it want more replicas than there are other nodes?",
      );
    }
    await sleep(POLL_MS, undefined, { signal });
  }
}

export const indexExists = async (search: Client, index: string): Promise<boolean> =>
  (await search.indices.exists({ index })).body;

/** The indexes that the search alias points at. There should be one, or none before the first load. */
export async function aliasTargets(search: Client): Promise<string[]> {
  try {
    const { body } = await search.indices.getAlias({ name: SEARCH_ALIAS });
    return Object.keys(body);
  } catch (error) {
    if (isNotFound(error)) return [];
    throw error;
  }
}

/**
 * Removes the index of a build that was interrupted before it was recorded. No product had been
 * read by then, so anything that is not empty is not ours to remove.
 */
export async function removeUnrecorded({ search, log }: ReindexDeps, index: string): Promise<void> {
  if (!(await indexExists(search, index))) return;
  await search.indices.refresh({ index }, ADMIN_REQUEST);
  const { body } = await search.count({ index });
  if (body.count > 0 || (await aliasTargets(search)).includes(index)) {
    throw new Error(`Index ${index} already exists, but was not built by this command`);
  }
  log("warn", "Removing the empty index of an interrupted build", { index });
  await deleteIndex(search, index);
}

/** Does nothing if the index does not exist. */
export async function deleteIndex(search: Client, index: string): Promise<void> {
  try {
    await search.indices.delete({ index }, ADMIN_REQUEST);
  } catch (error) {
    if (!isNotFound(error)) throw error;
  }
}

const isNotFound = (error: unknown): boolean =>
  error instanceof errors.ResponseError && error.statusCode === 404;
