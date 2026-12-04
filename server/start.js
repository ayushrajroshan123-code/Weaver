/**
 * WEAVER — Durable WebSocket Collaboration Server Entrypoint
 *
 * Starts the WebSocket collaboration server backed by durable room snapshot
 * persistence (PostgreSQL when configured, or local disk FileRoomStore).
 * Configurable via HOST, PORT, SYNC_STORAGE, DATABASE_URL, SYNC_DATA_DIR,
 * ALLOWED_ORIGINS, REQUIRE_ORIGIN_ALLOWLIST, ALLOW_MISSING_ORIGIN, and
 * resource-limit environment variables.
 */

import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { loadServerEnvFiles } from "./env.js";
import { verifyRoomSchema } from "./migrate.js";
import { createSyncWebSocketServer, parseServerEnvConfig } from "./ws-server.js";

const { Pool } = pg;
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(__dirname, "..");
const defaultDataDir = path.resolve(projectRoot, "data", "rooms");

loadServerEnvFiles({ cwd: projectRoot });

let server;
let config;
try {
  config = parseServerEnvConfig(process.env, { defaultDataDir });

  if (config.storageType === "postgres") {
    const preflightPool = new Pool({
      connectionString: config.databaseUrl,
      max: 1,
      connectionTimeoutMillis: 5000,
      query_timeout: 10000,
      statement_timeout: 10000
    });
    try {
      await verifyRoomSchema(preflightPool);
    } finally {
      await preflightPool.end().catch(() => {});
    }
  }

  server = createSyncWebSocketServer(config);
  await server.checkStorageHealth();
  const info = await server.start();
  const storageSummary =
    server.getStorageType() === "file" ? `file (${config.storageDir})` : server.getStorageType();
  console.log(
    `Weaver durable WebSocket server listening on ${info.url} (storage: ${storageSummary}, requireOriginAllowlist: ${config.requireOriginAllowlist})`
  );
} catch (err) {
  if (server) {
    await server.close().catch(() => {});
  }
  if (err && err.code === "EADDRINUSE") {
    console.error(
      `Failed to start Weaver WebSocket server: port ${config?.port} on ${config?.host} is already in use.`
    );
  } else {
    console.error(`Failed to start Weaver WebSocket server: ${err?.message || err}`);
  }
  process.exit(1);
}

async function shutdown() {
  console.log("\nShutting down Weaver WebSocket server...");
  await server.close();
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
