import { copyFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import type { Pool } from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from "vitest";
import { createPool, migrate } from "./index.ts";

const migrations = fileURLToPath(new URL("../../../db/migrations", import.meta.url));
let container: StartedPostgreSqlContainer;
let admin: Pool;
let pool: Pool;
let url: string;
let directory: string;
let databases = 0;

beforeAll(async () => {
  container = await new PostgreSqlContainer("postgres:18.7")
    .withCommand(["postgres", "-c", "wal_level=logical"])
    .start();
  admin = createPool(container.getConnectionUri());
});

afterAll(async () => {
  await admin?.end();
  await container?.stop();
});

beforeEach(async () => {
  const name = `db_${++databases}`;
  await admin.query(`CREATE DATABASE ${name}`);
  const address = new URL(container.getConnectionUri());
  address.pathname = `/${name}`;
  url = address.href;
  pool = createPool(url);
  directory = await mkdtemp(join(tmpdir(), "searchsync-migrations-"));
});

afterEach(async () => {
  await pool.end();
  await rm(directory, { recursive: true });
});

test("applies the project's migrations once, from any working directory", async () => {
  const cwd = process.cwd();
  process.chdir(tmpdir());
  try {
    expect(await migrate(url)).toEqual(["0001_domain.sql", "0002_replication.sql"]);
    expect(await migrate(url)).toEqual([]);
  } finally {
    process.chdir(cwd);
  }
});

test("concurrent runners apply each file once between them", async () => {
  const results = await Promise.all(Array.from({ length: 5 }, () => migrate(url)));
  expect(results.flat().sort()).toEqual(["0001_domain.sql", "0002_replication.sql"]);
});

test("rejects a changed file without applying anything new", async () => {
  const file = join(directory, "0001_domain.sql");
  await copyFile(join(migrations, "0001_domain.sql"), file);
  await migrate(url, directory);
  await writeFile(file, "SELECT 1;");
  await writeFile(join(directory, "0002_new.sql"), "CREATE TABLE added (id int);");

  await expect(migrate(url, directory)).rejects.toThrow(/0001_domain\.sql has changed/);
  const { rows } = await pool.query("SELECT to_regclass('added') AS added");
  expect(rows).toEqual([{ added: null }]);
});

test("a failing file rolls back alone and can be fixed and retried", async () => {
  await writeFile(join(directory, "1.sql"), "CREATE TABLE first (id int);");
  await writeFile(join(directory, "2.sql"), "CREATE TABLE second (id int); SELECT 1/0;");
  await expect(migrate(url, directory)).rejects.toThrow(/2\.sql failed: division by zero/);
  const { rows } = await pool.query(
    "SELECT to_regclass('first') IS NOT NULL AS first, to_regclass('second') IS NOT NULL AS second",
  );
  expect(rows).toEqual([{ first: true, second: false }]);

  await writeFile(join(directory, "2.sql"), "CREATE TABLE second (id int);");
  expect(await migrate(url, directory)).toEqual(["2.sql"]);
});

test("bigint values stay exact strings", async () => {
  const { rows } = await pool.query(
    "SELECT 9223372036854775807::bigint AS one, ARRAY[9007199254740993::bigint] AS many",
  );
  expect(rows).toEqual([{ one: "9223372036854775807", many: ["9007199254740993"] }]);
});
