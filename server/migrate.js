/**
 * WEAVER — Explicit PostgreSQL Schema Migration & Verification Tool
 *
 * Applies SQL migrations in `server/migrations/` idempotently using checksum
 * verification and an advisory lock, failing explicitly on incompatible schemas.
 * Separate from normal `PostgresRoomStore` initialization.
 */

import fs from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { loadServerEnvFiles } from "./env.js";

const { Pool } = pg;

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DEFAULT_MIGRATIONS_DIR = path.resolve(__dirname, "migrations");

const MIGRATION_ADVISORY_LOCK_KEY = 872341091;

const EXPECTED_WEAVER_ROOMS_COLUMNS = Object.freeze({
  room_id: new Set(["text"]),
  schema_version: new Set(["integer", "int4"]),
  revision: new Set(["bigint", "int8"]),
  snapshot: new Set(["bytea"]),
  node_count: new Set(["integer", "int4"]),
  snapshot_bytes: new Set(["integer", "int4"]),
  created_at: new Set(["timestamp with time zone", "timestamptz"]),
  updated_at: new Set(["timestamp with time zone", "timestamptz"])
});

function makeMigrationError(message, code, cause) {
  const err = new Error(message);
  err.code = code;
  if (cause !== undefined) {
    err.cause = cause;
  }
  return err;
}

/**
 * Lists and loads numbered `.sql` migrations (`001_*.sql`, etc.) in version order.
 * @param {string} [migrationsDir]
 */
export async function loadMigrations(migrationsDir = DEFAULT_MIGRATIONS_DIR) {
  const entries = await fs.readdir(migrationsDir, { withFileTypes: true });
  const parsed = [];

  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith(".sql")) continue;
    const match = /^(\d+)_[a-zA-Z0-9_-]+\.sql$/.exec(entry.name);
    if (!match) {
      throw makeMigrationError(
        `Invalid migration filename "${entry.name}": expected "<digits>_<name>.sql"`,
        "INVALID_MIGRATION"
      );
    }
    const version = Number.parseInt(match[1], 10);
    if (!Number.isSafeInteger(version) || version <= 0) {
      throw makeMigrationError(`Invalid migration version in "${entry.name}"`, "INVALID_MIGRATION");
    }
    const fullPath = path.join(migrationsDir, entry.name);
    const sql = await fs.readFile(fullPath, "utf8");
    const checksum = crypto.createHash("sha256").update(sql, "utf8").digest("hex");
    parsed.push({ version, filename: entry.name, sql, checksum });
  }

  parsed.sort((a, b) => a.version - b.version);

  for (let i = 1; i < parsed.length; i += 1) {
    if (parsed[i].version === parsed[i - 1].version) {
      throw makeMigrationError(
        `Duplicate migration version ${parsed[i].version}: "${parsed[i - 1].filename}" and "${parsed[i].filename}"`,
        "INVALID_MIGRATION"
      );
    }
  }

  return parsed;
}

/**
 * Verifies that `weaver_rooms` exists in the connected PostgreSQL database with
 * compatible column names and PostgreSQL column types.
 *
 * @param {{ query: Function }} queryable
 */
export async function verifyRoomSchema(queryable) {
  if (!queryable || typeof queryable.query !== "function") {
    throw new TypeError("verifyRoomSchema requires a queryable object");
  }

  const res = await queryable.query(
    `SELECT column_name, data_type
       FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = 'weaver_rooms'`
  );

  const rows = Array.isArray(res?.rows) ? res.rows : [];
  if (rows.length === 0) {
    throw makeMigrationError("Table weaver_rooms does not exist in target schema", "SCHEMA_INCOMPATIBLE");
  }

  const found = new Map();
  for (const row of rows) {
    found.set(String(row.column_name), String(row.data_type).toLowerCase());
  }

  for (const [col, allowedTypes] of Object.entries(EXPECTED_WEAVER_ROOMS_COLUMNS)) {
    const actualType = found.get(col);
    if (!actualType) {
      throw makeMigrationError(`Missing expected column weaver_rooms.${col}`, "SCHEMA_INCOMPATIBLE");
    }
    if (!allowedTypes.has(actualType)) {
      throw makeMigrationError(
        `Incompatible column type for weaver_rooms.${col}: found "${actualType}"`,
        "SCHEMA_INCOMPATIBLE"
      );
    }
  }

  return true;
}

/**
 * Applies pending migrations safely and idempotently, failing on checksum drift
 * or incompatible database schemas.
 *
 * @param {{
 *   pool?: { query: Function, connect?: Function, end?: Function },
 *   connectionString?: string,
 *   ssl?: any,
 *   migrationsDir?: string
 * }} options
 */
export async function runMigrations(options = {}) {
  if (!options || typeof options !== "object") {
    throw new TypeError("runMigrations requires an options object");
  }
  if (options.ssl && typeof options.ssl === "object" && options.ssl.rejectUnauthorized === false) {
    throw new TypeError("Disabling TLS certificate verification (ssl.rejectUnauthorized: false) is forbidden");
  }

  const migrations = await loadMigrations(options.migrationsDir ?? DEFAULT_MIGRATIONS_DIR);
  const ownsPool = !(
    options.pool &&
    (typeof options.pool.query === "function" || typeof options.pool.connect === "function")
  );
  if (ownsPool && (typeof options.connectionString !== "string" || options.connectionString.trim().length === 0)) {
    throw new TypeError("runMigrations requires options.connectionString or options.pool");
  }

  const pool = ownsPool
    ? new Pool({
        connectionString: options.connectionString,
        max: 2,
        connectionTimeoutMillis: 5000,
        query_timeout: 15000,
        statement_timeout: 15000,
        ...(options.ssl !== undefined ? { ssl: options.ssl } : {})
      })
    : options.pool;

  const client = typeof pool.connect === "function" ? await pool.connect() : pool;
  let acquiredAdvisoryLock = false;

  try {
    if (typeof pool.connect === "function") {
      await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_ADVISORY_LOCK_KEY]);
      acquiredAdvisoryLock = true;
    }

    await client.query(`
      CREATE TABLE IF NOT EXISTS weaver_schema_migrations (
        version INTEGER PRIMARY KEY,
        filename TEXT NOT NULL,
        checksum TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const appliedRes = await client.query(
      "SELECT version, filename, checksum FROM weaver_schema_migrations ORDER BY version ASC"
    );
    const appliedByVersion = new Map();
    const localVersions = new Set(migrations.map((m) => m.version));

    for (const row of appliedRes?.rows ?? []) {
      const version = Number(row.version);
      if (!localVersions.has(version)) {
        throw makeMigrationError(
          `Database contains unknown migration version ${version} ("${row.filename}")`,
          "SCHEMA_INCOMPATIBLE"
        );
      }
      appliedByVersion.set(version, {
        filename: String(row.filename),
        checksum: String(row.checksum)
      });
    }

    const applied = [];
    const skipped = [];

    for (const migration of migrations) {
      const existing = appliedByVersion.get(migration.version);
      if (existing) {
        if (existing.checksum !== migration.checksum) {
          throw makeMigrationError(
            `Checksum mismatch for applied migration ${migration.filename} (version ${migration.version})`,
            "SCHEMA_MISMATCH"
          );
        }
        skipped.push(migration.filename);
        continue;
      }

      await client.query("BEGIN");
      try {
        await client.query(migration.sql);
        await client.query(
          "INSERT INTO weaver_schema_migrations (version, filename, checksum) VALUES ($1, $2, $3)",
          [migration.version, migration.filename, migration.checksum]
        );
        await client.query("COMMIT");
      } catch (err) {
        await client.query("ROLLBACK").catch(() => {});
        throw err;
      }
      applied.push(migration.filename);
    }

    await verifyRoomSchema(client);
    return { applied, skipped };
  } finally {
    if (acquiredAdvisoryLock) {
      await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_ADVISORY_LOCK_KEY]).catch(() => {});
    }
    if (typeof pool.connect === "function" && typeof client.release === "function") {
      client.release();
    }
    if (ownsPool && typeof pool.end === "function") {
      await pool.end();
    }
  }
}

const isDirectExecution =
  process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));

if (isDirectExecution) {
  loadServerEnvFiles();
  const useTestDb = process.argv.includes("--test-db");
  const connectionString = useTestDb
    ? process.env.TEST_DATABASE_URL
    : process.env.DATABASE_URL_UNPOOLED || process.env.DATABASE_URL;
  if (!connectionString || connectionString.trim().length === 0) {
    console.error(
      useTestDb
        ? "Missing TEST_DATABASE_URL environment variable."
        : "Missing DATABASE_URL_UNPOOLED or DATABASE_URL environment variable."
    );
    process.exit(1);
  }
  try {
    const result = await runMigrations({ connectionString });
    console.log(
      `Migrations complete (applied: ${result.applied.length}, skipped: ${result.skipped.length}).`
    );
  } catch (err) {
    console.error(`Migration failed (${err?.code || "ERROR"}): ${err?.message || err}`);
    process.exit(1);
  }
}
