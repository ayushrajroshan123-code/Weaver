/**
 * WEAVER — Durable WebSocket Collaboration Server Entrypoint
 *
 * Starts the WebSocket collaboration server backed by durable room snapshot
 * persistence on disk. Configurable via HOST, PORT, SYNC_DATA_DIR,
 * ALLOWED_ORIGINS, REQUIRE_ORIGIN_ALLOWLIST, ALLOW_MISSING_ORIGIN, and
 * resource-limit environment variables.
 */

import path from "node:path";
import { fileURLToPath } from "node:url";
import { createSyncWebSocketServer, parseServerEnvConfig } from "./ws-server.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const defaultDataDir = path.resolve(__dirname, "..", "data", "rooms");

let server;
let config;
try {
  config = parseServerEnvConfig(process.env, { defaultDataDir });
  server = createSyncWebSocketServer(config);
  const info = await server.start();
  console.log(
    `Weaver durable WebSocket server listening on ${info.url} (storage: ${config.storageDir}, requireOriginAllowlist: ${config.requireOriginAllowlist})`
  );
} catch (err) {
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
