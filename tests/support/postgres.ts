import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import pg from "pg";
import { afterAll, afterEach, beforeAll } from "vitest";

export const repositoryRoot = join(import.meta.dirname, "../..");
export const migrationsDirectory = join(repositoryRoot, "db/migrations");

export interface TestDatabase {
  url: string;
  /** Closed automatically after the test. */
  pool: pg.Pool;
}

export interface TestPostgres {
  /** A new database with nothing in it. */
  emptyDatabase(): Promise<TestDatabase>;
  /** A new database with the SQL files applied directly, without packages/db. */
  migratedDatabase(): Promise<TestDatabase>;
}

const TEMPLATE = "migrated_template";

/**
 * One Postgres container for the calling test file. Each database is cheap: a migrated one is
 * a copy of a template that is built once.
 */
export function usePostgres(): TestPostgres {
  let container: StartedPostgreSqlContainer;
  let admin: pg.Pool;
  let templateReady: Promise<void> | undefined;
  let databasesCreated = 0;
  let openPools: pg.Pool[] = [];

  beforeAll(async () => {
    container = await new PostgreSqlContainer("postgres:18.7")
      // Losing data in a crash is fine here, so skip fsync for speed.
      .withCommand(["postgres", "-c", "wal_level=logical", "-c", "fsync=off"])
      .start();
    admin = new pg.Pool({ connectionString: container.getConnectionUri(), max: 1 });
  });

  afterEach(async () => {
    await Promise.all(openPools.map((pool) => pool.end()));
    openPools = [];
  });

  afterAll(async () => {
    await admin?.end();
    await container?.stop();
  });

  const urlOf = (database: string): string => {
    const url = new URL(container.getConnectionUri());
    url.pathname = `/${database}`;
    return url.href;
  };

  const buildTemplate = async (): Promise<void> => {
    await admin.query(`CREATE DATABASE ${TEMPLATE}`);
    await applyMigrationFiles(urlOf(TEMPLATE));
  };

  const createDatabase = async (options = ""): Promise<TestDatabase> => {
    databasesCreated += 1;
    const name = `test_${databasesCreated}`;
    await admin.query(`CREATE DATABASE ${name} ${options}`);
    const url = urlOf(name);
    const pool = new pg.Pool({ connectionString: url, max: 20 });
    openPools.push(pool);
    return { url, pool };
  };

  return {
    emptyDatabase: () => createDatabase(),
    migratedDatabase: async () => {
      templateReady ??= buildTemplate();
      await templateReady;
      return createDatabase(`TEMPLATE ${TEMPLATE}`);
    },
  };
}

export async function migrationFileNames(): Promise<string[]> {
  const names = await readdir(migrationsDirectory);
  return names.filter((name) => name.endsWith(".sql")).sort();
}

async function applyMigrationFiles(databaseUrl: string): Promise<void> {
  const client = new pg.Client({ connectionString: databaseUrl });
  await client.connect();
  try {
    for (const name of await migrationFileNames()) {
      await client.query(await readFile(join(migrationsDirectory, name), "utf8"));
    }
  } finally {
    await client.end();
  }
}

/** Runs one statement and returns the only value of its only row. */
export async function queryValue<T>(
  db: pg.Pool | pg.PoolClient,
  sql: string,
  values: unknown[] = [],
): Promise<T> {
  const { rows } = await db.query<unknown[]>({ text: sql, values, rowMode: "array" });
  if (rows.length !== 1 || rows[0]?.length !== 1) {
    throw new Error(`expected one value from: ${sql}`);
  }
  return rows[0][0] as T;
}
