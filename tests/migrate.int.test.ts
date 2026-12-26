import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { migrate } from "@searchsync/db";
import type { Pool } from "pg";
import { expect, onTestFinished, test } from "vitest";
import { migrationFileNames, queryValue, repositoryRoot, usePostgres } from "./support/postgres.ts";

const postgres = usePostgres();

async function directoryWith(files: Record<string, string>): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), "searchsync-migrations-"));
  onTestFinished(() => rm(directory, { recursive: true }));
  await writeFiles(directory, files);
  return directory;
}

async function writeFiles(directory: string, files: Record<string, string>): Promise<void> {
  for (const [name, sql] of Object.entries(files)) {
    await writeFile(join(directory, name), sql);
  }
}

const tableExists = (pool: Pool, table: string): Promise<boolean> =>
  queryValue(pool, "SELECT to_regclass($1) IS NOT NULL", [table]);

test("applies the project's own migrations by default", async () => {
  const { url, pool } = await postgres.emptyDatabase();

  expect(await migrate(url)).toEqual(await migrationFileNames());

  expect(await tableExists(pool, "public.product_category")).toBe(true);
  expect(await tableExists(pool, "pipeline.replication_slot")).toBe(true);
});

test("applies the .sql files in name order and returns their names", async () => {
  const { url, pool } = await postgres.emptyDatabase();
  // Written in the wrong order; each file needs the one before it.
  const directory = await directoryWith({
    "0010_third.sql": "INSERT INTO steps VALUES ('third');",
    "0002_second.sql": "INSERT INTO steps VALUES ('second');",
    "0001_first.sql": `
      CREATE TABLE steps (name text, position int GENERATED ALWAYS AS IDENTITY);
      INSERT INTO steps VALUES ('first');
    `,
    "README.md": "This is not SQL.",
  });

  expect(await migrate(url, directory)).toEqual([
    "0001_first.sql",
    "0002_second.sql",
    "0010_third.sql",
  ]);

  const { rows } = await pool.query("SELECT name FROM steps ORDER BY position");
  expect(rows.map(({ name }) => name)).toEqual(["first", "second", "third"]);
});

test("a second run applies nothing and returns []", async () => {
  const { url } = await postgres.emptyDatabase();
  const directory = await directoryWith({ "0001_a.sql": "CREATE TABLE a (id int);" });
  await migrate(url, directory);

  expect(await migrate(url, directory)).toEqual([]);
});

test("a later run applies only the files added since", async () => {
  const { url, pool } = await postgres.emptyDatabase();
  const directory = await directoryWith({ "0001_a.sql": "CREATE TABLE a (id int);" });
  await migrate(url, directory);
  await writeFiles(directory, { "0002_b.sql": "CREATE TABLE b (id int);" });

  expect(await migrate(url, directory)).toEqual(["0002_b.sql"]);

  expect(await tableExists(pool, "b")).toBe(true);
});

test("several processes migrating at the same time apply each file once", async () => {
  const { url, pool } = await postgres.emptyDatabase();
  const directory = await directoryWith({
    // Slow enough that all the processes are running before the first file is finished.
    "0001_log.sql": "SELECT pg_sleep(0.5); CREATE TABLE applied (file text);",
    "0002_a.sql": "INSERT INTO applied VALUES ('0002_a.sql');",
    "0003_b.sql": "INSERT INTO applied VALUES ('0003_b.sql');",
  });
  const script = `
    import { migrate } from "@searchsync/db";
    const [, url, directory] = process.argv;
    console.log(JSON.stringify(await migrate(url, directory)));
  `;
  const migrateInNewProcess = async (): Promise<string[]> => {
    const { stdout } = await promisify(execFile)(
      process.execPath,
      ["--input-type=module", "--eval", script, url, directory],
      { cwd: repositoryRoot, timeout: 30_000 },
    );
    return JSON.parse(stdout);
  };

  const results = await Promise.all(Array.from({ length: 4 }, migrateInNewProcess));

  expect(results.flat().sort()).toEqual(["0001_log.sql", "0002_a.sql", "0003_b.sql"]);
  const { rows } = await pool.query("SELECT file FROM applied ORDER BY file");
  expect(rows.map(({ file }) => file)).toEqual(["0002_a.sql", "0003_b.sql"]);
});

test("rejects when an already applied file has changed", async () => {
  const { url, pool } = await postgres.emptyDatabase();
  const directory = await directoryWith({ "0001_a.sql": "CREATE TABLE a (id int);" });
  await migrate(url, directory);
  await writeFiles(directory, { "0001_a.sql": "CREATE TABLE a_changed (id int);" });

  await expect(migrate(url, directory)).rejects.toThrow();

  expect(await tableExists(pool, "a_changed")).toBe(false);
});

test("a failing file leaves nothing behind, and the files before it stay applied", async () => {
  const { url, pool } = await postgres.emptyDatabase();
  const directory = await directoryWith({
    "0001_good.sql": "CREATE TABLE good (id int);",
    "0002_bad.sql": "CREATE TABLE half_done (id int); SELECT 1 / 0;",
    "0003_later.sql": "CREATE TABLE later (id int);",
  });

  await expect(migrate(url, directory)).rejects.toThrow();

  expect(await tableExists(pool, "good")).toBe(true);
  expect(await tableExists(pool, "half_done")).toBe(false);
  expect(await tableExists(pool, "later")).toBe(false);

  // The failed file was never applied, so it can be corrected and run again.
  await writeFiles(directory, { "0002_bad.sql": "CREATE TABLE fixed (id int);" });
  expect(await migrate(url, directory)).toEqual(["0002_bad.sql", "0003_later.sql"]);
});
