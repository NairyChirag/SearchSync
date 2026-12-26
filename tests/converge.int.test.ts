import type { Client } from "@opensearch-project/opensearch";
import { bulkWrite, createProductIndex, createSearchClient } from "@searchsync/search";
import { prepareWrites, readDocuments, type VersionedWrite } from "@searchsync/versioning";
import * as fc from "fast-check";
import type { Pool } from "pg";
import { GenericContainer, type StartedTestContainer, Wait } from "testcontainers";
import { afterAll, beforeAll, expect, test } from "vitest";
import { usePostgres } from "./support/postgres.ts";

const INDEX = "products_property";
const postgres = usePostgres();
let container: StartedTestContainer;
let search: Client;
let pool: Pool;

beforeAll(async () => {
  container = await new GenericContainer("opensearchproject/opensearch:3.10.1")
    .withEnvironment({
      "discovery.type": "single-node",
      DISABLE_SECURITY_PLUGIN: "true",
      DISABLE_INSTALL_DEMO_CONFIG: "true",
      OPENSEARCH_JAVA_OPTS: "-Xms512m -Xmx512m",
      "action.auto_create_index": "false",
    })
    .withExposedPorts(9200)
    .withWaitStrategy(Wait.forHttp("/_cluster/health?wait_for_status=yellow", 9200))
    .withStartupTimeout(170_000)
    .start();
  search = createSearchClient(`http://${container.getHost()}:${container.getMappedPort(9200)}`);
  await createProductIndex(search, INDEX);
  ({ pool } = await postgres.migratedDatabase());
  await pool.query(
    "INSERT INTO seller (id, name, rating) OVERRIDING SYSTEM VALUE VALUES (1, 'A', 1)",
  );
});

afterAll(async () => {
  await search?.close();
  await container?.stop();
});

const PRODUCTS = 3;
const which = fc.nat(1_000);
const step = fc.oneof(
  // The message of a change can arrive more than once.
  {
    weight: 4,
    arbitrary: fc.record({
      kind: fc.constant("save" as const),
      at: fc.nat(PRODUCTS - 1),
      copies: fc.integer({ min: 1, max: 3 }),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("remove" as const),
      at: fc.nat(PRODUCTS - 1),
      copies: fc.integer({ min: 1, max: 3 }),
    }),
  },
  // A worker takes any waiting message, so the order is arbitrary, and reads the product.
  { weight: 5, arbitrary: fc.record({ kind: fc.constant("read" as const), at: which }) },
  // Any worker that has read may write now, however long ago it read.
  { weight: 4, arbitrary: fc.record({ kind: fc.constant("write" as const), at: which }) },
  // It dies instead, and its message is delivered again.
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("crash" as const), at: which }) },
  // It dies after writing, but before saving that it did.
  {
    weight: 1,
    arbitrary: fc.record({ kind: fc.constant("crash after writing" as const), at: which }),
  },
);

let nextId = 1;

test("random writes with duplicates, reordering, delays and crashes always converge", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.array(step, { minLength: 5, maxLength: 60 }),
      fc.array(which, { minLength: 50, maxLength: 50 }),
      async (steps, choices) => {
        const ids = Array.from({ length: PRODUCTS }, () => `${nextId++}`);
        const waiting: string[] = [];
        const working: { id: string; writes: VersionedWrite[] }[] = [];
        let change = 0;
        const take = <T>(items: T[], at: number): T | undefined =>
          items.length === 0 ? undefined : items.splice(at % items.length, 1)[0];

        const read = async (at: number) => {
          const id = take(waiting, at);
          if (id !== undefined) working.push({ id, writes: await prepareWrites(pool, [id]) });
        };
        const write = async (at: number, crash = false) => {
          const work = take(working, at);
          if (!work) return;
          const [outcome] = await bulkWrite(search, INDEX, work.writes);
          expect(["written", "superseded"]).toContain(outcome?.kind);
          if (crash) waiting.push(work.id);
        };

        for (const action of steps) {
          if (action.kind === "save" || action.kind === "remove") {
            const id = ids[action.at] as string;
            await pool.query(
              action.kind === "remove"
                ? "DELETE FROM product WHERE id = $1 AND $2::text IS NOT NULL"
                : `INSERT INTO product (id, seller_id, title, description, price_minor, status)
                 OVERRIDING SYSTEM VALUE VALUES ($1, 1, $2, '', 1, 'active')
                 ON CONFLICT (id) DO UPDATE SET title = excluded.title`,
              [id, `Change ${++change}`],
            );
            for (let i = 0; i < action.copies; i++) waiting.push(id);
          } else if (action.kind === "read") await read(action.at);
          else if (action.kind === "crash") {
            const work = take(working, action.at);
            if (work) waiting.push(work.id);
          } else await write(action.at, action.kind === "crash after writing");
        }
        // Writing stops and everything still waiting is processed, in any order.
        let used = 0;
        const next = () => choices[used++ % choices.length] as number;
        while (waiting.length + working.length > 0) {
          if (next() % 2 === 0) await read(next());
          else await write(next());
        }

        const expected = await readDocuments(pool, ids);
        const { body } = await search.mget({ index: INDEX, body: { ids } });
        const stored = body.docs.map((doc) => {
          const source = ("_source" in doc ? doc._source : undefined) as
            | { deleted: boolean }
            | undefined;
          return source?.deleted === false ? source : undefined;
        });
        expect(stored).toEqual(ids.map((id) => expected.get(id)));
      },
    ),
    { numRuns: 150 },
  );
}, 300_000);
