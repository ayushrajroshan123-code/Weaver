/**
 * WEAVER — Room-Based WebSocket Collaboration Server (with Optional Durable Room Persistence)
 *
 * Manages room membership, relays CRDT operations, coordinates late-join
 * synchronization, and—when configured with a durable room store—persists
 * per-room CRDT snapshots atomically so rooms survive participant disconnects
 * and server restarts without falsifying durability acknowledgements.
 */

import http from "node:http";
import net from "node:net";
import { WebSocketServer, WebSocket } from "ws";
import { RGADocument, parseKey, isValidSiteId as isValidRgaSiteId } from "../core/rga.js";
import { createFileRoomStore } from "./room-store.js";
import { createPostgresRoomStore, DEFAULT_PG_MAX_PERSISTED_ROOMS } from "./pg-room-store.js";

const DEFAULT_MAX_MESSAGE_BYTES = 65536;
const DEFAULT_MAX_SNAPSHOT_BYTES = 1048576;
export const DEFAULT_MAX_BATCH_OPS = 128;
export const DEFAULT_MAX_BATCH_BYTES = 49152;
const DEFAULT_MAX_ROOMS = 500;
const DEFAULT_MAX_CONNECTIONS = 1000;
const DEFAULT_MAX_CLIENTS_PER_ROOM = 64;
const DEFAULT_MAX_ROOM_NODES = 50000;
const DEFAULT_RATE_LIMIT_WINDOW_MS = 1000;
const DEFAULT_RATE_LIMIT_MAX_MESSAGES = 2000;
const DEFAULT_RATE_LIMIT_STRIKES = 5;
const DEFAULT_MAX_CONNECTIONS_PER_IP = 25;
const DEFAULT_CONN_RATE_WINDOW_MS = 60000;
const DEFAULT_CONN_RATE_MAX = 60;
const DEFAULT_HEARTBEAT_INTERVAL_MS = 25000;
const DEFAULT_HEALTH_CHECK_TIMEOUT_MS = 5000;
const MAX_ID_LENGTH = 128;
const MAX_OP_ID_LENGTH = 256;
const SERVER_SNAPSHOT_SITE_ID = "__server__";

function normalizeIpString(rawIp) {
  if (typeof rawIp !== "string") return "";
  let trimmed = rawIp.trim();
  if (!trimmed) return "";
  if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
    trimmed = trimmed.slice(1, -1);
  }
  const normalized = trimmed.startsWith("::ffff:") ? trimmed.slice(7) : trimmed;
  return net.isIP(normalized) !== 0 ? normalized : "";
}

/**
 * Extracts client IP safely behind reverse proxies (such as Render) without
 * trusting arbitrary leftmost client-injected `X-Forwarded-For` values or
 * malformed header tokens.
 * When `trustProxyHops === 0`, forwarded headers are ignored completely.
 *
 * @param {any} req
 * @param {{ trustProxyHops?: number }} [opts]
 * @returns {string}
 */
export function resolveClientIp(req, { trustProxyHops = 0 } = {}) {
  const remoteIp = normalizeIpString(req?.socket?.remoteAddress || req?.connection?.remoteAddress || "");
  if (!Number.isInteger(trustProxyHops) || trustProxyHops <= 0) {
    return remoteIp || "unknown";
  }

  const rawXff = req?.headers?.["x-forwarded-for"];
  const rawJoined =
    typeof rawXff === "string"
      ? rawXff
      : Array.isArray(rawXff)
        ? rawXff.map((entry) => String(entry)).join(",")
        : "";

  if (!rawJoined || rawJoined.length > 2048) {
    return remoteIp || "unknown";
  }

  const xffSlots = rawJoined.split(",").map((part) => normalizeIpString(part));
  const chain = remoteIp ? [...xffSlots, remoteIp] : xffSlots;
  if (chain.length === 0) {
    return remoteIp || "unknown";
  }
  const index = Math.max(0, chain.length - 1 - trustProxyHops);
  const candidate = chain[index];
  return candidate && net.isIP(candidate) !== 0 ? candidate : remoteIp || "unknown";
}

export const DEFAULT_DEV_ALLOWED_ORIGINS = Object.freeze([
  "http://127.0.0.1:5173",
  "http://localhost:5173",
  "http://127.0.0.1:4173",
  "http://localhost:4173"
]);

/**
 * Parses and strictly normalizes an HTTP/HTTPS Origin header or configured URL origin.
 * Rejects wildcards, non-http(s) protocols, opaque `"null"` origins, credentials,
 * paths, query strings, fragments, and malformed values.
 *
 * @param {any} rawOrigin
 * @returns {string | null}
 */
export function normalizeOrigin(rawOrigin) {
  if (typeof rawOrigin !== "string") {
    return null;
  }
  const trimmed = rawOrigin.trim();
  if (trimmed.length === 0 || trimmed === "null" || trimmed.includes("*") || /\s/.test(trimmed)) {
    return null;
  }
  let parsed;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return null;
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    return null;
  }
  if (parsed.pathname !== "/" && parsed.pathname !== "") {
    return null;
  }
  if (!parsed.origin || parsed.origin === "null") {
    return null;
  }
  return parsed.origin;
}

function resolveAllowedOriginSet({ allowedOrigins, requireOriginAllowlist }) {
  if (allowedOrigins === undefined) {
    if (requireOriginAllowlist) {
      throw new Error(
        "allowedOrigins (ALLOWED_ORIGINS) must be explicitly configured when requireOriginAllowlist is enabled"
      );
    }
    return new Set(DEFAULT_DEV_ALLOWED_ORIGINS);
  }

  if (!Array.isArray(allowedOrigins)) {
    throw new TypeError("allowedOrigins must be an array of valid HTTP/HTTPS origin strings");
  }

  const normalizedSet = new Set();
  for (const raw of allowedOrigins) {
    const normalized = normalizeOrigin(raw);
    if (!normalized) {
      throw new Error(`Invalid allowed origin "${String(raw)}": must be an exact http/https origin without path or wildcard`);
    }
    normalizedSet.add(normalized);
  }

  if (normalizedSet.size === 0) {
    throw new Error("allowedOrigins cannot be empty");
  }
  return normalizedSet;
}

function parsePositiveLimit(value, fallback, name) {
  if (value === undefined) return fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`${name} must be a positive safe integer`);
  }
  return value;
}

function parseNonNegativeInt(value, fallback, name) {
  if (value === undefined) return fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be a non-negative safe integer`);
  }
  return value;
}

function parseOptionalEnvNonNegativeInt(raw, name, max = Number.MAX_SAFE_INTEGER) {
  if (raw === undefined || String(raw).trim() === "") return undefined;
  const num = Number(raw);
  if (!Number.isSafeInteger(num) || num < 0 || num > max) {
    throw new Error(`Invalid integer for ${name}: "${raw}"`);
  }
  return num;
}

function parseOptionalEnvBoolean(raw, name) {
  if (raw === undefined || String(raw).trim() === "") return undefined;
  const cleaned = String(raw).trim().toLowerCase();
  if (cleaned === "true") return true;
  if (cleaned === "false") return false;
  throw new Error(`Invalid boolean value for ${name}: "${raw}" (expected "true" or "false")`);
}

function parseOptionalEnvInt(raw, name) {
  if (raw === undefined || String(raw).trim() === "") return undefined;
  const num = Number(raw);
  if (!Number.isSafeInteger(num) || num <= 0) {
    throw new Error(`Invalid positive integer for ${name}: "${raw}"`);
  }
  return num;
}

/**
 * Resolves WebSocket server configuration safely from environment variables.
 * Fails loudly on malformed limits/booleans or missing allowlist in production/non-loopback mode.
 *
 * @param {Record<string, string | undefined>} [env]
 * @param {{ defaultDataDir?: string }} [defaults]
 */
export function parseServerEnvConfig(env = process.env, { defaultDataDir } = {}) {
  const host = (env.HOST && env.HOST.trim()) || "127.0.0.1";
  const port = env.PORT !== undefined && env.PORT.trim() !== "" ? Number(env.PORT) : 8080;
  if (!Number.isSafeInteger(port) || port < 0 || port > 65535) {
    throw new Error(`Invalid PORT: "${String(env.PORT)}"`);
  }

  const storageDir = (env.SYNC_DATA_DIR && env.SYNC_DATA_DIR.trim()) || defaultDataDir;
  const databaseUrl =
    env.DATABASE_URL !== undefined && env.DATABASE_URL.trim() !== "" ? env.DATABASE_URL.trim() : undefined;

  let storageType;
  if (env.SYNC_STORAGE !== undefined && env.SYNC_STORAGE.trim() !== "") {
    const cleanedStorage = env.SYNC_STORAGE.trim().toLowerCase();
    if (cleanedStorage !== "file" && cleanedStorage !== "postgres" && cleanedStorage !== "memory") {
      throw new Error(
        `Invalid SYNC_STORAGE: "${String(env.SYNC_STORAGE)}" (expected "file", "postgres", or "memory")`
      );
    }
    storageType = cleanedStorage;
  } else if (databaseUrl) {
    storageType = "postgres";
  } else if (storageDir) {
    storageType = "file";
  } else {
    storageType = "memory";
  }

  if (storageType === "postgres" && !databaseUrl) {
    throw new Error("DATABASE_URL must be configured when SYNC_STORAGE=postgres");
  }

  const isLoopbackHost = host === "127.0.0.1" || host === "localhost" || host === "::1";
  const isProduction = env.NODE_ENV === "production";

  const explicitRequireAllowlist = parseOptionalEnvBoolean(
    env.REQUIRE_ORIGIN_ALLOWLIST,
    "REQUIRE_ORIGIN_ALLOWLIST"
  );
  const requireOriginAllowlist =
    explicitRequireAllowlist !== undefined ? explicitRequireAllowlist : isProduction || !isLoopbackHost;

  const allowMissingOrigin = parseOptionalEnvBoolean(env.ALLOW_MISSING_ORIGIN, "ALLOW_MISSING_ORIGIN");

  let allowedOrigins;
  if (env.ALLOWED_ORIGINS !== undefined && env.ALLOWED_ORIGINS.trim() !== "") {
    const parts = env.ALLOWED_ORIGINS.split(",").map((item) => item.trim());
    if (parts.some((item) => item.length === 0)) {
      throw new Error("ALLOWED_ORIGINS contains an empty entry");
    }
    allowedOrigins = parts;
  }

  if (requireOriginAllowlist && (!allowedOrigins || allowedOrigins.length === 0)) {
    throw new Error(
      "ALLOWED_ORIGINS must be configured when NODE_ENV=production, non-loopback HOST, or REQUIRE_ORIGIN_ALLOWLIST=true"
    );
  }

  return {
    host,
    port,
    storageType,
    storageDir,
    ...(databaseUrl !== undefined ? { databaseUrl } : {}),
    allowedOrigins,
    requireOriginAllowlist,
    ...(allowMissingOrigin !== undefined ? { allowMissingOrigin } : {}),
    maxRooms: parseOptionalEnvInt(env.SYNC_MAX_ROOMS, "SYNC_MAX_ROOMS"),
    maxConnections: parseOptionalEnvInt(env.SYNC_MAX_CONNECTIONS, "SYNC_MAX_CONNECTIONS"),
    maxClientsPerRoom: parseOptionalEnvInt(env.SYNC_MAX_CLIENTS_PER_ROOM, "SYNC_MAX_CLIENTS_PER_ROOM"),
    maxRoomNodes: parseOptionalEnvInt(env.SYNC_MAX_ROOM_NODES, "SYNC_MAX_ROOM_NODES"),
    rateLimitWindowMs: parseOptionalEnvInt(env.SYNC_RATE_LIMIT_WINDOW_MS, "SYNC_RATE_LIMIT_WINDOW_MS"),
    rateLimitMaxMessages: parseOptionalEnvInt(env.SYNC_RATE_LIMIT_MAX, "SYNC_RATE_LIMIT_MAX"),
    rateLimitStrikes: parseOptionalEnvInt(env.SYNC_RATE_LIMIT_STRIKES, "SYNC_RATE_LIMIT_STRIKES"),
    maxConnectionsPerIp: parseOptionalEnvInt(env.SYNC_MAX_CONNECTIONS_PER_IP, "SYNC_MAX_CONNECTIONS_PER_IP"),
    connectionRateWindowMs: parseOptionalEnvInt(env.SYNC_CONN_RATE_WINDOW_MS, "SYNC_CONN_RATE_WINDOW_MS"),
    connectionRateMax: parseOptionalEnvInt(env.SYNC_CONN_RATE_MAX, "SYNC_CONN_RATE_MAX"),
    trustProxyHops: parseOptionalEnvNonNegativeInt(env.SYNC_TRUST_PROXY_HOPS, "SYNC_TRUST_PROXY_HOPS", 10),
    heartbeatIntervalMs: parseOptionalEnvInt(env.SYNC_HEARTBEAT_INTERVAL_MS, "SYNC_HEARTBEAT_INTERVAL_MS"),
    healthCheckTimeoutMs: parseOptionalEnvInt(env.SYNC_HEALTH_TIMEOUT_MS, "SYNC_HEALTH_TIMEOUT_MS"),
    maxPersistedRooms: parseOptionalEnvInt(env.SYNC_MAX_PERSISTED_ROOMS, "SYNC_MAX_PERSISTED_ROOMS"),
    maxTotalPersistedBytes: parseOptionalEnvInt(env.SYNC_MAX_PERSISTED_BYTES, "SYNC_MAX_PERSISTED_BYTES")
  };
}

function isValidCanonicalKey(key) {
  try {
    const parsed = parseKey(key);
    return isValidRgaSiteId(parsed.siteId);
  } catch {
    return false;
  }
}

function indexSnapshot(snapshot) {
  const nodesByKey = new Map();
  for (const node of Array.isArray(snapshot?.nodes) ? snapshot.nodes : []) {
    nodesByKey.set(`${node.id.counter}:${node.id.siteId}`, node);
  }
  const pendingOpsByKey = new Map();
  for (const op of Array.isArray(snapshot?.pendingOperations) ? snapshot.pendingOperations : []) {
    pendingOpsByKey.set(`${op.id.counter}:${op.id.siteId}`, op);
  }
  const pendingDelSet = new Set(Array.isArray(snapshot?.pendingDeletions) ? snapshot.pendingDeletions : []);
  const counter = typeof snapshot?.counter === "number" ? snapshot.counter : 0;
  return { nodesByKey, pendingOpsByKey, pendingDelSet, counter };
}

/**
 * Validates that a peer-provided snapshot lies cleanly within the authoritative
 * causal interval `[lowerSnapshot (at sync start), upperSnapshot (current server state)]`.
 *
 * Prevents a faulty or malicious peer from:
 * - Omitting authoritative nodes or tombstones committed before sync began
 * - Fabricating unknown nodes, tombstones, pending ops, or pending deletions
 * - Altering existing node values, origins, or Lamport counters
 *
 * @param {any} peerSnapshot
 * @param {any} lowerSnapshot
 * @param {any} upperSnapshot
 * @returns {{ valid: boolean, reason?: string }}
 */
function validatePeerSnapshotAgainstAuthoritative(peerSnapshot, lowerSnapshot, upperSnapshot) {
  const peer = indexSnapshot(peerSnapshot);
  const lower = indexSnapshot(lowerSnapshot);
  const upper = indexSnapshot(upperSnapshot);

  if (peer.counter < lower.counter || peer.counter > upper.counter) {
    return { valid: false, reason: "Peer snapshot Lamport counter is outside authoritative bounds" };
  }

  // Lower bound: peer must not omit any node, tombstone, pending op, or pending delete committed at join time
  for (const [key, lowNode] of lower.nodesByKey.entries()) {
    const peerNode = peer.nodesByKey.get(key);
    if (!peerNode) {
      return { valid: false, reason: `Peer snapshot omitted authoritative node ${key}` };
    }
    if (peerNode.originId !== lowNode.originId || peerNode.value !== lowNode.value) {
      return { valid: false, reason: `Peer snapshot altered node ${key}` };
    }
    if (lowNode.deleted && !peerNode.deleted) {
      return { valid: false, reason: `Peer snapshot omitted authoritative tombstone for ${key}` };
    }
  }

  for (const [key, lowOp] of lower.pendingOpsByKey.entries()) {
    const target = peer.pendingOpsByKey.get(key) || peer.nodesByKey.get(key);
    if (!target || target.originId !== lowOp.originId || target.value !== lowOp.value) {
      return { valid: false, reason: `Peer snapshot omitted authoritative pending operation ${key}` };
    }
  }

  for (const targetId of lower.pendingDelSet) {
    const peerNode = peer.nodesByKey.get(targetId);
    const deletedInPeer = (peerNode && peerNode.deleted === true) || peer.pendingDelSet.has(targetId);
    if (!deletedInPeer) {
      return { valid: false, reason: `Peer snapshot omitted authoritative pending deletion ${targetId}` };
    }
  }

  // Upper bound: peer must not fabricate unknown nodes, tombstones, pending ops, or pending deletions
  for (const [key, peerNode] of peer.nodesByKey.entries()) {
    const upperNode = upper.nodesByKey.get(key);
    if (!upperNode) {
      return { valid: false, reason: `Peer snapshot introduced unknown node ${key}` };
    }
    if (peerNode.originId !== upperNode.originId || peerNode.value !== upperNode.value) {
      return { valid: false, reason: `Peer snapshot altered node ${key}` };
    }
    if (peerNode.deleted && !upperNode.deleted) {
      return { valid: false, reason: `Peer snapshot introduced unpersisted tombstone for ${key}` };
    }
  }

  for (const [key, peerOp] of peer.pendingOpsByKey.entries()) {
    const upperTarget = upper.pendingOpsByKey.get(key) || upper.nodesByKey.get(key);
    if (!upperTarget || upperTarget.originId !== peerOp.originId || upperTarget.value !== peerOp.value) {
      return { valid: false, reason: `Peer snapshot introduced unknown pending operation ${key}` };
    }
  }

  for (const targetId of peer.pendingDelSet) {
    const upperNode = upper.nodesByKey.get(targetId);
    const deletedInUpper = (upperNode && upperNode.deleted === true) || upper.pendingDelSet.has(targetId);
    if (!deletedInUpper) {
      return { valid: false, reason: `Peer snapshot introduced unknown pending deletion ${targetId}` };
    }
  }

  return { valid: true };
}

function sendJson(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sendError(ws, code, message, extra = {}) {
  sendJson(ws, { type: "error", code, message, ...extra });
}

function createEmptySnapshot() {
  return {
    version: 1,
    counter: 0,
    nodes: [],
    pendingDeletions: [],
    pendingOperations: []
  };
}

function isSnapshotNonEmpty(snapshot) {
  if (!snapshot || typeof snapshot !== "object") return false;
  if (typeof snapshot.counter === "number" && snapshot.counter > 0) return true;
  if (Array.isArray(snapshot.nodes) && snapshot.nodes.length > 0) return true;
  if (Array.isArray(snapshot.pendingOperations) && snapshot.pendingOperations.length > 0) return true;
  if (Array.isArray(snapshot.pendingDeletions) && snapshot.pendingDeletions.length > 0) return true;
  return false;
}

function isValidRoomId(roomId) {
  return (
    typeof roomId === "string" &&
    roomId.trim().length > 0 &&
    roomId.length <= MAX_ID_LENGTH &&
    !/[\r\n]/.test(roomId)
  );
}

function isValidSiteId(siteId) {
  return (
    typeof siteId === "string" &&
    siteId.length > 0 &&
    siteId.length <= MAX_ID_LENGTH &&
    !siteId.includes(":")
  );
}

function isValidOperationPayload(op) {
  if (!op || typeof op !== "object" || Array.isArray(op)) {
    return false;
  }
  if (op.type === "insert") {
    if (!op.id || typeof op.id !== "object" || Array.isArray(op.id)) return false;
    if (typeof op.id.counter !== "number" || !Number.isSafeInteger(op.id.counter) || op.id.counter <= 0) {
      return false;
    }
    if (!isValidSiteId(op.id.siteId)) return false;
    if (
      typeof op.originId !== "string" ||
      op.originId.length === 0 ||
      op.originId.length > MAX_OP_ID_LENGTH ||
      (op.originId !== "ROOT" && !isValidCanonicalKey(op.originId))
    ) {
      return false;
    }
    if (typeof op.value !== "string" || Array.from(op.value).length !== 1) {
      return false;
    }
    return true;
  }
  if (op.type === "delete") {
    return (
      typeof op.targetId === "string" &&
      op.targetId.length > 0 &&
      op.targetId.length <= MAX_OP_ID_LENGTH &&
      op.targetId !== "ROOT" &&
      isValidCanonicalKey(op.targetId)
    );
  }
  return false;
}

function extractCandidateOpIds(msg) {
  if (!msg || typeof msg !== "object") {
    return [];
  }
  if (msg.type === "operation_batch" && Array.isArray(msg.envelopes)) {
    return msg.envelopes
      .map((item) => (item && typeof item === "object" && typeof item.opId === "string" && item.opId.length > 0 ? item.opId : null))
      .filter(Boolean);
  }
  if (
    msg.type === "operation" &&
    msg.envelope &&
    typeof msg.envelope === "object" &&
    typeof msg.envelope.opId === "string" &&
    msg.envelope.opId.length > 0
  ) {
    return [msg.envelope.opId];
  }
  return [];
}

function createOperationIdentityRecord(envelope) {
  const { op } = envelope;
  if (op.type === "insert") {
    return JSON.stringify([
      envelope.opId,
      envelope.fromSiteId,
      envelope.seq,
      "insert",
      op.id.counter,
      op.id.siteId,
      op.originId,
      op.value
    ]);
  }
  return JSON.stringify([
    envelope.opId,
    envelope.fromSiteId,
    envelope.seq,
    "delete",
    op.targetId
  ]);
}

function validateEnvelope(envelope, boundSiteId) {
  if (!envelope || typeof envelope !== "object" || Array.isArray(envelope)) {
    return { code: "INVALID_ENVELOPE", message: "Envelope must be a plain object" };
  }
  if (typeof envelope.opId !== "string" || envelope.opId.length === 0 || envelope.opId.length > MAX_OP_ID_LENGTH) {
    return { code: "INVALID_ENVELOPE", message: "Envelope opId must be a non-empty string" };
  }
  if (typeof envelope.fromSiteId !== "string" || envelope.fromSiteId !== boundSiteId) {
    return {
      code: "SENDER_MISMATCH",
      message: "Envelope fromSiteId does not match connection's joined siteId"
    };
  }
  if (typeof envelope.seq !== "number" || !Number.isSafeInteger(envelope.seq) || envelope.seq <= 0) {
    return { code: "INVALID_ENVELOPE", message: "Envelope seq must be a positive safe integer" };
  }
  if (!isValidOperationPayload(envelope.op)) {
    return { code: "INVALID_ENVELOPE", message: "Envelope op is malformed" };
  }
  return null;
}

function isValidSnapshotPayload(snapshot) {
  if (!snapshot || typeof snapshot !== "object" || Array.isArray(snapshot)) {
    return false;
  }
  if (snapshot.version !== 1) {
    return false;
  }
  if (typeof snapshot.counter !== "number" || !Number.isSafeInteger(snapshot.counter) || snapshot.counter < 0) {
    return false;
  }
  if (!Array.isArray(snapshot.nodes)) {
    return false;
  }
  for (const node of snapshot.nodes) {
    if (!node || typeof node !== "object" || Array.isArray(node)) return false;
    if (!node.id || typeof node.id !== "object" || Array.isArray(node.id)) return false;
    if (typeof node.id.counter !== "number" || !Number.isSafeInteger(node.id.counter) || node.id.counter <= 0) {
      return false;
    }
    if (!isValidSiteId(node.id.siteId)) return false;
    if (typeof node.originId !== "string" || node.originId.length === 0 || node.originId.length > MAX_OP_ID_LENGTH) {
      return false;
    }
    if (typeof node.value !== "string" || Array.from(node.value).length !== 1) return false;
    if (typeof node.deleted !== "boolean") return false;
  }
  if (snapshot.pendingDeletions !== undefined && !Array.isArray(snapshot.pendingDeletions)) {
    return false;
  }
  if (snapshot.pendingOperations !== undefined) {
    if (!Array.isArray(snapshot.pendingOperations)) return false;
    for (const op of snapshot.pendingOperations) {
      if (!isValidOperationPayload(op) || op.type !== "insert") return false;
    }
  }
  return true;
}

/**
 * Creates a room-based WebSocket server with optional durable room storage.
 * @param {{
 *   port?: number,
 *   host?: string,
 *   maxMessageBytes?: number,
 *   maxSnapshotBytes?: number,
 *   storageDir?: string,
 *   roomStore?: { loadRoom: Function, saveRoom: Function } | null
 * }} [options]
 */
export function createSyncWebSocketServer(options = {}) {
  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? 0;
  const maxMessageBytes = parsePositiveLimit(options.maxMessageBytes, DEFAULT_MAX_MESSAGE_BYTES, "maxMessageBytes");
  const maxBatchOps = parsePositiveLimit(options.maxBatchOps, DEFAULT_MAX_BATCH_OPS, "maxBatchOps");
  const configuredMaxBatchBytes = parsePositiveLimit(
    options.maxBatchBytes,
    DEFAULT_MAX_BATCH_BYTES,
    "maxBatchBytes"
  );
  const maxBatchBytes = Math.min(configuredMaxBatchBytes, maxMessageBytes);
  const maxSnapshotBytes =
    options.maxSnapshotBytes !== undefined
      ? parsePositiveLimit(options.maxSnapshotBytes, DEFAULT_MAX_SNAPSHOT_BYTES, "maxSnapshotBytes")
      : options.maxMessageBytes !== undefined
        ? maxMessageBytes
        : DEFAULT_MAX_SNAPSHOT_BYTES;

  const requireOriginAllowlist = options.requireOriginAllowlist === true;
  const allowMissingOrigin =
    options.allowMissingOrigin !== undefined ? Boolean(options.allowMissingOrigin) : !requireOriginAllowlist;
  const allowedOriginSet = resolveAllowedOriginSet({
    allowedOrigins: options.allowedOrigins,
    requireOriginAllowlist
  });

  const maxRooms = parsePositiveLimit(options.maxRooms, DEFAULT_MAX_ROOMS, "maxRooms");
  const maxConnections = parsePositiveLimit(options.maxConnections, DEFAULT_MAX_CONNECTIONS, "maxConnections");
  const maxClientsPerRoom = parsePositiveLimit(
    options.maxClientsPerRoom,
    DEFAULT_MAX_CLIENTS_PER_ROOM,
    "maxClientsPerRoom"
  );
  const maxRoomNodes = parsePositiveLimit(options.maxRoomNodes, DEFAULT_MAX_ROOM_NODES, "maxRoomNodes");
  const rateLimitWindowMs = parsePositiveLimit(
    options.rateLimitWindowMs,
    DEFAULT_RATE_LIMIT_WINDOW_MS,
    "rateLimitWindowMs"
  );
  const rateLimitMaxMessages = parsePositiveLimit(
    options.rateLimitMaxMessages,
    DEFAULT_RATE_LIMIT_MAX_MESSAGES,
    "rateLimitMaxMessages"
  );
  const rateLimitStrikes = parsePositiveLimit(
    options.rateLimitStrikes,
    DEFAULT_RATE_LIMIT_STRIKES,
    "rateLimitStrikes"
  );
  const maxConnectionsPerIp = parsePositiveLimit(
    options.maxConnectionsPerIp,
    DEFAULT_MAX_CONNECTIONS_PER_IP,
    "maxConnectionsPerIp"
  );
  const connectionRateWindowMs = parsePositiveLimit(
    options.connectionRateWindowMs,
    DEFAULT_CONN_RATE_WINDOW_MS,
    "connectionRateWindowMs"
  );
  const connectionRateMax = parsePositiveLimit(
    options.connectionRateMax,
    DEFAULT_CONN_RATE_MAX,
    "connectionRateMax"
  );
  const trustProxyHops = parseNonNegativeInt(options.trustProxyHops, 0, "trustProxyHops");
  const heartbeatIntervalMs = parsePositiveLimit(
    options.heartbeatIntervalMs,
    DEFAULT_HEARTBEAT_INTERVAL_MS,
    "heartbeatIntervalMs"
  );
  const healthCheckTimeoutMs = parsePositiveLimit(
    options.healthCheckTimeoutMs,
    DEFAULT_HEALTH_CHECK_TIMEOUT_MS,
    "healthCheckTimeoutMs"
  );
  const maxPersistedRooms =
    options.maxPersistedRooms === null
      ? null
      : parsePositiveLimit(
          options.maxPersistedRooms,
          DEFAULT_PG_MAX_PERSISTED_ROOMS,
          "maxPersistedRooms"
        );
  const maxTotalPersistedBytes =
    options.maxTotalPersistedBytes === null
      ? null
      : options.maxTotalPersistedBytes !== undefined
        ? parsePositiveLimit(options.maxTotalPersistedBytes, 0, "maxTotalPersistedBytes")
        : maxPersistedRooms !== null
          ? maxPersistedRooms * maxSnapshotBytes
          : null;

  let roomStore = null;
  let resolvedStorageType = "memory";
  if (options.roomStore !== undefined) {
    roomStore = options.roomStore;
    resolvedStorageType = roomStore ? "custom" : "memory";
  } else {
    const requestedStorageType =
      typeof options.storageType === "string" ? options.storageType.trim().toLowerCase() : undefined;
    if (requestedStorageType === "postgres") {
      if (typeof options.databaseUrl !== "string" || options.databaseUrl.trim().length === 0) {
        throw new TypeError("databaseUrl (DATABASE_URL) is required when storageType is \"postgres\"");
      }
      roomStore = createPostgresRoomStore({
        connectionString: options.databaseUrl.trim(),
        maxPersistedRooms,
        maxTotalPersistedBytes,
        healthCheckTimeoutMillis: healthCheckTimeoutMs
      });
      resolvedStorageType = "postgres";
    } else if (requestedStorageType === "file") {
      if (typeof options.storageDir !== "string" || options.storageDir.trim().length === 0) {
        throw new TypeError("storageDir is required when storageType is \"file\"");
      }
      roomStore = createFileRoomStore({ dir: options.storageDir });
      resolvedStorageType = "file";
    } else if (requestedStorageType === "memory") {
      roomStore = null;
      resolvedStorageType = "memory";
    } else if (requestedStorageType !== undefined && requestedStorageType !== "") {
      throw new TypeError(`Invalid storageType: "${String(options.storageType)}"`);
    } else if (typeof options.databaseUrl === "string" && options.databaseUrl.trim().length > 0) {
      roomStore = createPostgresRoomStore({
        connectionString: options.databaseUrl.trim(),
        maxPersistedRooms,
        maxTotalPersistedBytes,
        healthCheckTimeoutMillis: healthCheckTimeoutMs
      });
      resolvedStorageType = "postgres";
    } else if (typeof options.storageDir === "string" && options.storageDir.trim().length > 0) {
      roomStore = createFileRoomStore({ dir: options.storageDir });
      resolvedStorageType = "file";
    }
  }

  /** @type {Map<string, Map<string, WebSocket>>} roomId -> (siteId -> WebSocket) */
  const rooms = new Map();
  /** @type {Map<WebSocket, { roomId: string, siteId: string, syncCapable: boolean, synchronized: boolean, roomEpoch: number }>} */
  const connections = new Map();
  /** @type {Map<string, { syncId: string, roomId: string, requesterSiteId: string, requesterWs: WebSocket, providerSiteId: string, providerWs: WebSocket | null }>} */
  const pendingSyncs = new Map();
  /** @type {Map<string, { persistedExists: boolean, revision?: string | null, snapshot: any, acceptedOpIdentities: Map<string, string> }>} */
  const roomStates = new Map();
  /** @type {Map<string, { persistedExists: boolean, snapshot: any, acceptedOpIdentities: Map<string, string> }>} */
  const inMemoryRoomBatches = new Map();
  /** @type {Map<string, Promise<any>>} */
  const roomQueues = new Map();
  /** @type {Map<string, number>} */
  const roomEpochs = new Map();
  /** @type {Set<WebSocket>} */
  const joiningSockets = new Set();
  /** @type {WeakMap<WebSocket, { windowStart: number, count: number }>} */
  const rateStates = new WeakMap();
  /** @type {WeakMap<WebSocket, number>} */
  const rateStrikes = new WeakMap();
  /** @type {WeakMap<WebSocket, boolean>} */
  const aliveClients = new WeakMap();
  /** @type {Map<string, number>} */
  const connectionsByIp = new Map();
  /** @type {WeakMap<WebSocket, string>} */
  const socketIps = new WeakMap();
  /** @type {Map<string, { windowStart: number, count: number }>} */
  const connRateBuckets = new Map();

  let httpServer = null;
  let wss = null;
  let heartbeatTimer = null;
  let nextSyncSeq = 1;
  let isShuttingDown = false;

  function getRoomEpoch(roomId) {
    return roomEpochs.get(roomId) ?? 0;
  }

  function bumpRoomEpoch(roomId) {
    const next = getRoomEpoch(roomId) + 1;
    roomEpochs.set(roomId, next);
    return next;
  }

  function trackIpConnect(ws, ip) {
    if (!ip) return;
    socketIps.set(ws, ip);
    connectionsByIp.set(ip, (connectionsByIp.get(ip) ?? 0) + 1);
  }

  function releaseIpConnect(ws) {
    const ip = socketIps.get(ws);
    if (!ip) return;
    socketIps.delete(ws);
    const prev = connectionsByIp.get(ip) ?? 0;
    if (prev <= 1) {
      connectionsByIp.delete(ip);
    } else {
      connectionsByIp.set(ip, prev - 1);
    }
  }

  function checkAndRecordConnAttempt(ip) {
    const nowMs = Date.now();
    if (connRateBuckets.size > 4096) {
      for (const [k, b] of connRateBuckets.entries()) {
        if (nowMs - b.windowStart >= connectionRateWindowMs) {
          connRateBuckets.delete(k);
        }
      }
    }
    let bucket = connRateBuckets.get(ip);
    if (!bucket || nowMs - bucket.windowStart >= connectionRateWindowMs) {
      bucket = { windowStart: nowMs, count: 1 };
      connRateBuckets.set(ip, bucket);
      return true;
    }
    bucket.count += 1;
    return bucket.count <= connectionRateMax;
  }

  function enqueueRoomTask(roomId, taskFn) {
    const prev = roomQueues.get(roomId) ?? Promise.resolve();
    const next = prev.catch(() => {}).then(() => taskFn());
    const tracked = next.finally(() => {
      if (roomQueues.get(roomId) === tracked) {
        roomQueues.delete(roomId);
      }
    });
    roomQueues.set(roomId, tracked);
    return next;
  }

  function findSynchronizedProvider(roomId, excludeWs = null) {
    const room = rooms.get(roomId);
    if (!room) return null;
    for (const [siteId, memberWs] of room.entries()) {
      if (memberWs === excludeWs) continue;
      if (memberWs.readyState !== WebSocket.OPEN) continue;
      const memberState = connections.get(memberWs);
      if (memberState && memberState.syncCapable && memberState.synchronized) {
        return { siteId, ws: memberWs };
      }
    }
    return null;
  }

  function removeConnection(ws) {
    joiningSockets.delete(ws);
    releaseIpConnect(ws);
    const state = connections.get(ws);
    if (!state) return;
    connections.delete(ws);

    const room = rooms.get(state.roomId);
    if (room) {
      if (room.get(state.siteId) === ws) {
        room.delete(state.siteId);
      }
      if (room.size === 0) {
        rooms.delete(state.roomId);
        // Clean cached memory once all queued writes for this room settle
        void enqueueRoomTask(state.roomId, () => {
          if (!rooms.has(state.roomId)) {
            roomStates.delete(state.roomId);
            inMemoryRoomBatches.delete(state.roomId);
          }
        });
      }
    }

    for (const [syncId, syncEntry] of pendingSyncs.entries()) {
      if (syncEntry.requesterWs === ws) {
        pendingSyncs.delete(syncId);
        continue;
      }
      if (syncEntry.providerWs === ws) {
        const replacement = findSynchronizedProvider(syncEntry.roomId, syncEntry.requesterWs);
        if (replacement) {
          syncEntry.providerSiteId = replacement.siteId;
          syncEntry.providerWs = replacement.ws;
          sendJson(replacement.ws, {
            type: "sync_request",
            roomId: syncEntry.roomId,
            syncId,
            targetSiteId: syncEntry.requesterSiteId
          });
        } else {
          pendingSyncs.delete(syncId);
          sendError(
            syncEntry.requesterWs,
            "SYNC_PROVIDER_DISCONNECTED",
            "Snapshot provider disconnected before synchronization completed"
          );
        }
      }
    }
  }

  function invalidateRoomSession(roomId, reason = "Room state invalidated; reconnect to resync") {
    bumpRoomEpoch(roomId);
    roomStates.delete(roomId);

    const room = rooms.get(roomId);
    if (!room) {
      return;
    }

    const members = Array.from(room.values());
    for (const memberWs of members) {
      removeConnection(memberWs);
      if (
        memberWs.readyState === WebSocket.OPEN ||
        memberWs.readyState === WebSocket.CONNECTING
      ) {
        try {
          memberWs.close(1011, reason.slice(0, 120));
        } catch {
          try {
            memberWs.terminate();
          } catch {
            // ignore terminate failure
          }
        }
      }
    }
  }

  async function ensureRoomStateLoaded(roomId) {
    if (!roomStore) {
      let memState = inMemoryRoomBatches.get(roomId);
      if (!memState) {
        memState = {
          persistedExists: false,
          snapshot: createEmptySnapshot(),
          acceptedOpIdentities: new Map()
        };
        inMemoryRoomBatches.set(roomId, memState);
      }
      return memState;
    }
    const existing = roomStates.get(roomId);
    if (existing) {
      return existing;
    }
    const loaded = await roomStore.loadRoom(roomId);
    const isRevisionTracked = resolvedStorageType === "postgres" || typeof roomStore.ownsPool === "boolean";
    const entry = loaded
      ? {
          persistedExists: true,
          revision: loaded.revision ?? null,
          snapshot: loaded.snapshot,
          acceptedOpIdentities: new Map()
        }
      : {
          persistedExists: false,
          revision: isRevisionTracked ? "0" : null,
          snapshot: createEmptySnapshot(),
          acceptedOpIdentities: new Map()
        };
    roomStates.set(roomId, entry);
    return entry;
  }

  async function persistRoomSnapshot(roomId, roomState, nextSnapshot) {
    const hasRevision = roomState.revision !== undefined && roomState.revision !== null;
    try {
      const saved = hasRevision
        ? await roomStore.saveRoom(roomId, nextSnapshot, { expectedRevision: roomState.revision })
        : await roomStore.saveRoom(roomId, nextSnapshot);
      roomState.persistedExists = true;
      if (saved && saved.revision !== undefined && saved.revision !== null) {
        roomState.revision = saved.revision;
      }
      return saved;
    } catch (saveErr) {
      if (
        saveErr &&
        (saveErr.code === "STORAGE_CONFLICT" || (hasRevision && saveErr.code === "STORAGE_ERROR"))
      ) {
        saveErr._requiresRoomReset = true;
        roomStates.delete(roomId);
      }
      throw saveErr;
    }
  }

  function handleJoin(ws, msg) {
    if (connections.has(ws) || joiningSockets.has(ws)) {
      sendError(ws, "ALREADY_JOINED", "Connection has already joined a room");
      return;
    }
    if (!isValidRoomId(msg.roomId)) {
      sendError(ws, "INVALID_ROOM", "Invalid or missing roomId");
      return;
    }
    if (!isValidSiteId(msg.siteId)) {
      sendError(ws, "INVALID_SITE_ID", "Invalid or missing siteId");
      return;
    }

    joiningSockets.add(ws);

    void enqueueRoomTask(msg.roomId, async () => {
      try {
        if (isShuttingDown || ws.readyState !== WebSocket.OPEN || connections.has(ws)) {
          return;
        }

        const existingRoom = rooms.get(msg.roomId);
        if (!existingRoom && rooms.size >= maxRooms) {
          sendError(
            ws,
            "ROOM_LIMIT_REACHED",
            `Active room limit (${maxRooms}) reached`
          );
          return;
        }
        if (existingRoom) {
          if (existingRoom.has(msg.siteId)) {
            sendError(
              ws,
              "SITE_ID_IN_USE",
              `siteId "${msg.siteId}" is already active in room "${msg.roomId}"`
            );
            return;
          }
          if (existingRoom.size >= maxClientsPerRoom) {
            sendError(
              ws,
              "ROOM_FULL",
              `Room "${msg.roomId}" has reached member limit (${maxClientsPerRoom})`
            );
            return;
          }
        }

        let roomState = null;
        if (roomStore) {
          try {
            roomState = await ensureRoomStateLoaded(msg.roomId);
          } catch (loadErr) {
            sendError(
              ws,
              "ROOM_LOAD_FAILED",
              `Failed to load persisted state for room "${msg.roomId}": ${loadErr.message}`
            );
            return;
          }
          if (isShuttingDown || ws.readyState !== WebSocket.OPEN || connections.has(ws)) {
            return;
          }
        }

        let room = rooms.get(msg.roomId);
        if (!room) {
          if (rooms.size >= maxRooms) {
            sendError(
              ws,
              "ROOM_LIMIT_REACHED",
              `Active room limit (${maxRooms}) reached`
            );
            return;
          }
          room = new Map();
          rooms.set(msg.roomId, room);
        } else {
          if (room.has(msg.siteId)) {
            sendError(
              ws,
              "SITE_ID_IN_USE",
              `siteId "${msg.siteId}" is already active in room "${msg.roomId}"`
            );
            return;
          }
          if (room.size >= maxClientsPerRoom) {
            sendError(
              ws,
              "ROOM_FULL",
              `Room "${msg.roomId}" has reached member limit (${maxClientsPerRoom})`
            );
            return;
          }
        }

        const syncCapable = msg.sync === true;
        const peerProvider = syncCapable ? findSynchronizedProvider(msg.roomId, ws) : null;
        const serverHasSnapshot =
          Boolean(roomStore) &&
          syncCapable &&
          !peerProvider &&
          roomState &&
          roomState.persistedExists &&
          isSnapshotNonEmpty(roomState.snapshot);
        const needsSync = Boolean(peerProvider) || Boolean(serverHasSnapshot);

        const roomEpoch = getRoomEpoch(msg.roomId);
        room.set(msg.siteId, ws);
        connections.set(ws, {
          roomId: msg.roomId,
          siteId: msg.siteId,
          syncCapable,
          synchronized: !needsSync,
          roomEpoch
        });

        const joinedPayload = {
          type: "joined",
          roomId: msg.roomId,
          siteId: msg.siteId,
          memberCount: room.size,
          ...(roomStore ? { durableRooms: true } : {})
        };

        if (peerProvider) {
          const syncId = `sync-${nextSyncSeq++}`;
          pendingSyncs.set(syncId, {
            syncId,
            roomId: msg.roomId,
            requesterSiteId: msg.siteId,
            requesterWs: ws,
            providerSiteId: peerProvider.siteId,
            providerWs: peerProvider.ws,
            authSnapshotAtJoin: roomState ? structuredClone(roomState.snapshot) : null
          });

          sendJson(ws, {
            type: "sync_start",
            roomId: msg.roomId,
            syncId
          });
          sendJson(ws, joinedPayload);
          sendJson(peerProvider.ws, {
            type: "sync_request",
            roomId: msg.roomId,
            syncId,
            targetSiteId: msg.siteId
          });
        } else if (serverHasSnapshot) {
          const syncId = `sync-${nextSyncSeq++}`;
          pendingSyncs.set(syncId, {
            syncId,
            roomId: msg.roomId,
            requesterSiteId: msg.siteId,
            requesterWs: ws,
            providerSiteId: SERVER_SNAPSHOT_SITE_ID,
            providerWs: null
          });

          sendJson(ws, {
            type: "sync_start",
            roomId: msg.roomId,
            syncId
          });
          sendJson(ws, joinedPayload);
          sendJson(ws, {
            type: "sync_snapshot",
            roomId: msg.roomId,
            syncId,
            targetSiteId: msg.siteId,
            fromSiteId: SERVER_SNAPSHOT_SITE_ID,
            snapshot: roomState.snapshot
          });
        } else {
          sendJson(ws, joinedPayload);
        }
      } finally {
        joiningSockets.delete(ws);
        if (!rooms.has(msg.roomId)) {
          roomStates.delete(msg.roomId);
          inMemoryRoomBatches.delete(msg.roomId);
        }
      }
    });
  }

  function handleOperation(ws, msg) {
    const state = connections.get(ws);
    if (!state) {
      sendError(ws, "NOT_JOINED", "Must join a room before sending operations");
      return;
    }
    if (!state.synchronized) {
      sendError(ws, "SYNC_IN_PROGRESS", "Cannot send operations before synchronization completes");
      return;
    }

    const candidateOpIds = extractCandidateOpIds(msg);
    const opErrorExtra =
      candidateOpIds.length > 0
        ? { opId: candidateOpIds[0], opIds: candidateOpIds, durable: false }
        : { durable: false };

    if (msg.roomId !== undefined && msg.roomId !== state.roomId) {
      sendError(ws, "ROOM_MISMATCH", "Operation roomId does not match joined room", opErrorExtra);
      return;
    }

    const validationErr = validateEnvelope(msg.envelope, state.siteId);
    if (validationErr) {
      sendError(ws, validationErr.code, validationErr.message, opErrorExtra);
      return;
    }

    const targetRoomId = state.roomId;
    const expectedEpoch = state.roomEpoch;
    const envelopeCopy = structuredClone(msg.envelope);
    const identityRecord = createOperationIdentityRecord(envelopeCopy);

    void enqueueRoomTask(targetRoomId, async () => {
      const activeConn = connections.get(ws);
      if (
        isShuttingDown ||
        !activeConn ||
        activeConn.roomId !== targetRoomId ||
        activeConn.roomEpoch !== expectedEpoch ||
        getRoomEpoch(targetRoomId) !== expectedEpoch
      ) {
        return;
      }

      let roomState;
      try {
        roomState = await ensureRoomStateLoaded(targetRoomId);
      } catch (loadErr) {
        sendError(
          ws,
          "PERSISTENCE_FAILED",
          `Room persistence state unavailable: ${loadErr.message}`,
          { opId: envelopeCopy.opId, opIds: [envelopeCopy.opId], durable: false }
        );
        return;
      }

      const existingIdentity = roomState.acceptedOpIdentities.get(envelopeCopy.opId);
      if (existingIdentity !== undefined) {
        if (existingIdentity !== identityRecord) {
          sendError(
            ws,
            "INVALID_OPERATION",
            `Duplicate operation ID "${envelopeCopy.opId}" does not match original operation contents`,
            { opId: envelopeCopy.opId, opIds: [envelopeCopy.opId], durable: false }
          );
          return;
        }
        if (ws.readyState === WebSocket.OPEN && connections.has(ws)) {
          sendJson(ws, {
            type: "operation_ack",
            roomId: targetRoomId,
            opId: envelopeCopy.opId,
            opIds: [envelopeCopy.opId],
            durable: Boolean(roomStore)
          });
        }
        return;
      }

      const candidateDoc = new RGADocument("_server-applier");
      try {
        candidateDoc.importSnapshot(roomState.snapshot);
      } catch (snapshotErr) {
        sendError(
          ws,
          "PERSISTENCE_FAILED",
          `Corrupted in-memory room snapshot: ${snapshotErr.message}`,
          { opId: envelopeCopy.opId, opIds: [envelopeCopy.opId], durable: false }
        );
        return;
      }

      let wasDeletedBefore = false;
      if (envelopeCopy.op.type === "delete") {
        const existingNode = candidateDoc.nodes.get(envelopeCopy.op.targetId);
        wasDeletedBefore = Boolean(
          (existingNode && existingNode.deleted) || candidateDoc.pendingDeletions.has(envelopeCopy.op.targetId)
        );
      }

      let applyResult;
      try {
        applyResult = candidateDoc.applyRemote(structuredClone(envelopeCopy.op));
      } catch (opErr) {
        sendError(ws, "INVALID_OPERATION", opErr.message, {
          opId: envelopeCopy.opId,
          opIds: [envelopeCopy.opId],
          durable: false
        });
        return;
      }

      const itemMutated =
        envelopeCopy.op.type === "insert" ? applyResult.status !== "duplicate" : !wasDeletedBefore;
      const shouldSave = itemMutated || (Boolean(roomStore) && !roomState.persistedExists);
      if (shouldSave) {
        const nextSnapshot = candidateDoc.exportSnapshot();
        const nodeCount = Math.max(0, candidateDoc.nodes.size - 1);
        const pendingOpCount = candidateDoc.pendingOpsById.size;
        if (nodeCount + pendingOpCount > maxRoomNodes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Room "${targetRoomId}" exceeds maximum node limit (${maxRoomNodes})`,
            { opId: envelopeCopy.opId, opIds: [envelopeCopy.opId], durable: false }
          );
          return;
        }
        if (Buffer.byteLength(JSON.stringify(nextSnapshot), "utf8") > maxSnapshotBytes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Room "${targetRoomId}" exceeds maximum persisted snapshot size (${maxSnapshotBytes} bytes)`,
            { opId: envelopeCopy.opId, opIds: [envelopeCopy.opId], durable: false }
          );
          return;
        }
        if (roomStore) {
          try {
            await persistRoomSnapshot(targetRoomId, roomState, nextSnapshot);
          } catch (saveErr) {
            const errorCode = saveErr?.code === "ROOM_QUOTA_EXCEEDED" ? "ROOM_CAPACITY_EXCEEDED" : "PERSISTENCE_FAILED";
            const errorMsg =
              saveErr?.code === "ROOM_QUOTA_EXCEEDED"
                ? saveErr.message
                : `Failed to persist room operation: ${saveErr.message}`;
            sendError(ws, errorCode, errorMsg, {
              opId: envelopeCopy.opId,
              opIds: [envelopeCopy.opId],
              durable: false
            });
            if (saveErr?._requiresRoomReset) {
              invalidateRoomSession(targetRoomId, "Storage conflict invalidated room state; reconnect to resync");
            }
            return;
          }
        }
        roomState.snapshot = nextSnapshot;
      }

      roomState.acceptedOpIdentities.set(envelopeCopy.opId, identityRecord);

      const room = rooms.get(targetRoomId);
      if (room) {
        const relayMessage = JSON.stringify({
          type: "operation",
          roomId: targetRoomId,
          envelope: envelopeCopy
        });

        for (const memberWs of room.values()) {
          if (memberWs === ws) continue;
          if (memberWs.readyState === WebSocket.OPEN) {
            memberWs.send(relayMessage);
          }
        }
      }

      if (ws.readyState === WebSocket.OPEN && connections.has(ws)) {
        sendJson(ws, {
          type: "operation_ack",
          roomId: targetRoomId,
          opId: envelopeCopy.opId,
          opIds: [envelopeCopy.opId],
          durable: Boolean(roomStore)
        });
      }
    });
  }

  function handleOperationBatch(ws, msg, rawByteLength) {
    const state = connections.get(ws);
    if (!state) {
      sendError(ws, "NOT_JOINED", "Must join a room before sending operation batches");
      return;
    }
    if (!state.synchronized) {
      sendError(ws, "SYNC_IN_PROGRESS", "Cannot send operation batches before synchronization completes");
      return;
    }

    const candidateOpIds = extractCandidateOpIds(msg);
    const batchErrorExtra =
      candidateOpIds.length > 0 ? { opIds: candidateOpIds, durable: false } : { durable: false };

    if (msg.roomId !== undefined && msg.roomId !== state.roomId) {
      sendError(ws, "ROOM_MISMATCH", "Batch roomId does not match joined room", batchErrorExtra);
      return;
    }
    if (rawByteLength > maxBatchBytes) {
      sendError(
        ws,
        "PAYLOAD_TOO_LARGE",
        `Operation batch exceeds max batch size of ${maxBatchBytes} bytes`,
        batchErrorExtra
      );
      return;
    }
    if (!Array.isArray(msg.envelopes) || msg.envelopes.length === 0) {
      sendError(ws, "INVALID_BATCH", "Operation batch envelopes must be a non-empty array", batchErrorExtra);
      return;
    }
    if (msg.envelopes.length > maxBatchOps) {
      sendError(
        ws,
        "INVALID_BATCH",
        `Operation batch exceeds max count of ${maxBatchOps} operations`,
        batchErrorExtra
      );
      return;
    }

    const envelopesCopy = [];
    for (let i = 0; i < msg.envelopes.length; i += 1) {
      const validationErr = validateEnvelope(msg.envelopes[i], state.siteId);
      if (validationErr) {
        sendError(ws, validationErr.code, validationErr.message, batchErrorExtra);
        return;
      }
      envelopesCopy.push(structuredClone(msg.envelopes[i]));
    }

    const targetRoomId = state.roomId;
    const expectedEpoch = state.roomEpoch;
    const batchOpIds = envelopesCopy.map((env) => env.opId);

    void enqueueRoomTask(targetRoomId, async () => {
      const activeConn = connections.get(ws);
      if (
        isShuttingDown ||
        !activeConn ||
        activeConn.roomId !== targetRoomId ||
        activeConn.roomEpoch !== expectedEpoch ||
        getRoomEpoch(targetRoomId) !== expectedEpoch
      ) {
        return;
      }

      let roomState;
      try {
        roomState = await ensureRoomStateLoaded(targetRoomId);
      } catch (loadErr) {
        sendError(
          ws,
          "PERSISTENCE_FAILED",
          `Room persistence state unavailable: ${loadErr.message}`,
          { opIds: batchOpIds, durable: false }
        );
        return;
      }

      const candidateDoc = new RGADocument("_server-applier");
      try {
        candidateDoc.importSnapshot(roomState.snapshot);
      } catch (snapshotErr) {
        sendError(
          ws,
          "PERSISTENCE_FAILED",
          `Corrupted in-memory room snapshot: ${snapshotErr.message}`,
          { opIds: batchOpIds, durable: false }
        );
        return;
      }

      const nextAcceptedIdentities = new Map(roomState.acceptedOpIdentities);
      const newlyAcceptedEntries = [];
      const relays = [];
      let anyMutated = false;

      for (const envelope of envelopesCopy) {
        const identityRecord = createOperationIdentityRecord(envelope);
        const existingIdentity = nextAcceptedIdentities.get(envelope.opId);

        if (existingIdentity !== undefined) {
          if (existingIdentity !== identityRecord) {
            sendError(
              ws,
              "INVALID_OPERATION",
              `Duplicate operation ID "${envelope.opId}" does not match original operation contents`,
              { opIds: batchOpIds, durable: false }
            );
            return;
          }
          continue;
        }

        let wasDeletedBefore = false;
        if (envelope.op.type === "delete") {
          const existingNode = candidateDoc.nodes.get(envelope.op.targetId);
          wasDeletedBefore = Boolean(
            (existingNode && existingNode.deleted) || candidateDoc.pendingDeletions.has(envelope.op.targetId)
          );
        }

        let applyResult;
        try {
          applyResult = candidateDoc.applyRemote(structuredClone(envelope.op));
        } catch (opErr) {
          sendError(ws, "INVALID_OPERATION", opErr.message, {
            opIds: batchOpIds,
            durable: false
          });
          return;
        }

        const itemMutated =
          envelope.op.type === "insert" ? applyResult.status !== "duplicate" : !wasDeletedBefore;
        if (itemMutated) {
          anyMutated = true;
        }
        nextAcceptedIdentities.set(envelope.opId, identityRecord);
        newlyAcceptedEntries.push([envelope.opId, identityRecord]);
        relays.push(envelope);
      }

      const shouldSave = anyMutated || (Boolean(roomStore) && !roomState.persistedExists);
      let nextSnapshot = roomState.snapshot;
      if (shouldSave) {
        nextSnapshot = candidateDoc.exportSnapshot();
        const nodeCount = Math.max(0, candidateDoc.nodes.size - 1);
        const pendingOpCount = candidateDoc.pendingOpsById.size;
        if (nodeCount + pendingOpCount > maxRoomNodes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Room "${targetRoomId}" exceeds maximum node limit (${maxRoomNodes})`,
            { opIds: batchOpIds, durable: false }
          );
          return;
        }
        if (Buffer.byteLength(JSON.stringify(nextSnapshot), "utf8") > maxSnapshotBytes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Room "${targetRoomId}" exceeds maximum persisted snapshot size (${maxSnapshotBytes} bytes)`,
            { opIds: batchOpIds, durable: false }
          );
          return;
        }
        if (roomStore) {
          try {
            await persistRoomSnapshot(targetRoomId, roomState, nextSnapshot);
          } catch (saveErr) {
            const errorCode = saveErr?.code === "ROOM_QUOTA_EXCEEDED" ? "ROOM_CAPACITY_EXCEEDED" : "PERSISTENCE_FAILED";
            const errorMsg =
              saveErr?.code === "ROOM_QUOTA_EXCEEDED"
                ? saveErr.message
                : `Failed to persist room operation batch: ${saveErr.message}`;
            sendError(ws, errorCode, errorMsg, { opIds: batchOpIds, durable: false });
            if (saveErr?._requiresRoomReset) {
              invalidateRoomSession(targetRoomId, "Storage conflict invalidated room state; reconnect to resync");
            }
            return;
          }
        }
        roomState.snapshot = nextSnapshot;
      }

      for (const [opId, identityRecord] of newlyAcceptedEntries) {
        roomState.acceptedOpIdentities.set(opId, identityRecord);
      }

      if (relays.length > 0) {
        const room = rooms.get(targetRoomId);
        if (room) {
          const relayMessage = JSON.stringify({
            type: "operation_batch",
            roomId: targetRoomId,
            envelopes: relays
          });

          for (const memberWs of room.values()) {
            if (memberWs === ws) continue;
            if (memberWs.readyState === WebSocket.OPEN) {
              memberWs.send(relayMessage);
            }
          }
        }
      }

      if (ws.readyState === WebSocket.OPEN && connections.has(ws)) {
        sendJson(ws, {
          type: "operation_ack",
          roomId: targetRoomId,
          opIds: batchOpIds,
          durable: Boolean(roomStore)
        });
      }
    });
  }

  function handleSyncSeed(ws, msg) {
    const state = connections.get(ws);
    if (!state) {
      sendError(ws, "NOT_JOINED", "Must join a room before seeding room state");
      return;
    }
    if (!state.synchronized) {
      sendError(ws, "SYNC_IN_PROGRESS", "Unsynchronized connection cannot seed room state");
      return;
    }
    if (msg.roomId !== undefined && msg.roomId !== state.roomId) {
      sendError(ws, "ROOM_MISMATCH", "Seed roomId does not match joined room");
      return;
    }
    if (!isValidSnapshotPayload(msg.snapshot)) {
      sendError(ws, "INVALID_SNAPSHOT", "Seed snapshot payload is malformed");
      return;
    }

    const targetRoomId = state.roomId;
    const expectedEpoch = state.roomEpoch;
    const rawSnapshot = structuredClone(msg.snapshot);

    void enqueueRoomTask(targetRoomId, async () => {
      const currentState = connections.get(ws);
      if (
        isShuttingDown ||
        !currentState ||
        !currentState.synchronized ||
        currentState.roomId !== targetRoomId ||
        currentState.roomEpoch !== expectedEpoch ||
        getRoomEpoch(targetRoomId) !== expectedEpoch
      ) {
        return;
      }

      if (!roomStore) {
        sendJson(ws, { type: "room_seeded", roomId: targetRoomId, durable: false });
        return;
      }

      let roomState;
      try {
        roomState = await ensureRoomStateLoaded(targetRoomId);
      } catch (loadErr) {
        sendError(ws, "PERSISTENCE_FAILED", `Room storage error: ${loadErr.message}`, {
          durable: false
        });
        return;
      }

      if (roomState.persistedExists && isSnapshotNonEmpty(roomState.snapshot)) {
        sendError(ws, "ROOM_ALREADY_INITIALIZED", "Room already holds persisted state", {
          durable: false
        });
        return;
      }

      let cleanSnapshot;
      try {
        const validator = new RGADocument("_seed-validator");
        validator.importSnapshot(rawSnapshot);
        const totalNodes = Math.max(0, validator.nodes.size - 1) + validator.pendingOpsById.size;
        if (totalNodes > maxRoomNodes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Seed snapshot exceeds maximum node limit (${maxRoomNodes})`,
            { durable: false }
          );
          return;
        }
        cleanSnapshot = validator.exportSnapshot();
        if (Buffer.byteLength(JSON.stringify(cleanSnapshot), "utf8") > maxSnapshotBytes) {
          sendError(
            ws,
            "ROOM_CAPACITY_EXCEEDED",
            `Seed snapshot exceeds maximum snapshot size (${maxSnapshotBytes} bytes)`,
            { durable: false }
          );
          return;
        }
      } catch (snapErr) {
        sendError(ws, "INVALID_SNAPSHOT", snapErr.message, { durable: false });
        return;
      }

      try {
        await persistRoomSnapshot(targetRoomId, roomState, cleanSnapshot);
      } catch (saveErr) {
        const errorCode = saveErr?.code === "ROOM_QUOTA_EXCEEDED" ? "ROOM_CAPACITY_EXCEEDED" : "PERSISTENCE_FAILED";
        const errorMsg =
          saveErr?.code === "ROOM_QUOTA_EXCEEDED"
            ? saveErr.message
            : `Failed to persist initial room state: ${saveErr.message}`;
        sendError(ws, errorCode, errorMsg, { durable: false });
        if (saveErr?._requiresRoomReset) {
          invalidateRoomSession(targetRoomId, "Storage conflict invalidated room state; reconnect to resync");
        }
        return;
      }

      roomState.snapshot = cleanSnapshot;
      sendJson(ws, { type: "room_seeded", roomId: targetRoomId, durable: true });
    });
  }

  function handleSyncSnapshot(ws, msg) {
    const state = connections.get(ws);
    if (!state) {
      sendError(ws, "NOT_JOINED", "Must join a room before sending a snapshot");
      return;
    }
    if (!state.synchronized) {
      sendError(ws, "UNAUTHORIZED_SNAPSHOT", "Unsynchronized connection cannot provide snapshots");
      return;
    }
    if (typeof msg.syncId !== "string" || msg.syncId.length === 0) {
      sendError(ws, "INVALID_SYNC", "Missing syncId on sync_snapshot");
      return;
    }

    const syncEntry = pendingSyncs.get(msg.syncId);
    if (!syncEntry || syncEntry.providerWs !== ws || syncEntry.roomId !== state.roomId) {
      sendError(ws, "UNAUTHORIZED_SNAPSHOT", "Unexpected or unauthorized sync_snapshot");
      return;
    }
    if (msg.roomId !== undefined && msg.roomId !== syncEntry.roomId) {
      sendError(ws, "ROOM_MISMATCH", "Snapshot roomId does not match active synchronization");
      return;
    }
    if (msg.targetSiteId !== undefined && msg.targetSiteId !== syncEntry.requesterSiteId) {
      sendError(ws, "INVALID_SYNC", "Snapshot targetSiteId does not match active synchronization");
      return;
    }
    if (msg.fromSiteId !== undefined && msg.fromSiteId !== state.siteId) {
      sendError(ws, "SENDER_MISMATCH", "Snapshot fromSiteId does not match provider siteId");
      return;
    }
    if (!isValidSnapshotPayload(msg.snapshot)) {
      sendError(ws, "INVALID_SNAPSHOT", "Snapshot payload is malformed");
      return;
    }

    let cleanSnapshot;
    try {
      const validator = new RGADocument("_sync-snapshot-validator");
      validator.importSnapshot(msg.snapshot);
      const totalNodes = Math.max(0, validator.nodes.size - 1) + validator.pendingOpsById.size;
      if (totalNodes > maxRoomNodes) {
        sendError(ws, "ROOM_CAPACITY_EXCEEDED", `Snapshot exceeds maximum node limit (${maxRoomNodes})`);
        return;
      }
      cleanSnapshot = validator.exportSnapshot();
      if (Buffer.byteLength(JSON.stringify(cleanSnapshot), "utf8") > maxSnapshotBytes) {
        sendError(ws, "ROOM_CAPACITY_EXCEEDED", `Snapshot exceeds maximum size (${maxSnapshotBytes} bytes)`);
        return;
      }
    } catch (snapErr) {
      sendError(ws, "INVALID_SNAPSHOT", `Snapshot validation failed: ${snapErr.message}`);
      return;
    }

    if (roomStore) {
      const targetRoomId = syncEntry.roomId;
      void enqueueRoomTask(targetRoomId, async () => {
        const currentProviderState = connections.get(ws);
        const currentSyncEntry = pendingSyncs.get(msg.syncId);
        if (
          isShuttingDown ||
          ws.readyState !== WebSocket.OPEN ||
          !currentProviderState ||
          !currentProviderState.synchronized ||
          currentProviderState.roomId !== targetRoomId ||
          !currentSyncEntry ||
          currentSyncEntry !== syncEntry ||
          currentSyncEntry.providerWs !== ws
        ) {
          return;
        }

        const authState = await ensureRoomStateLoaded(targetRoomId);
        const lowerBound = currentSyncEntry.authSnapshotAtJoin ?? authState.snapshot;
        const check = validatePeerSnapshotAgainstAuthoritative(cleanSnapshot, lowerBound, authState.snapshot);
        if (!check.valid) {
          sendError(ws, "INVALID_SNAPSHOT", check.reason || "Peer snapshot conflicts with authoritative room state");
          return;
        }

        sendJson(currentSyncEntry.requesterWs, {
          type: "sync_snapshot",
          roomId: currentSyncEntry.roomId,
          syncId: currentSyncEntry.syncId,
          targetSiteId: currentSyncEntry.requesterSiteId,
          fromSiteId: state.siteId,
          snapshot: cleanSnapshot
        });
      });
      return;
    }

    sendJson(syncEntry.requesterWs, {
      type: "sync_snapshot",
      roomId: syncEntry.roomId,
      syncId: syncEntry.syncId,
      targetSiteId: syncEntry.requesterSiteId,
      fromSiteId: state.siteId,
      snapshot: cleanSnapshot
    });
  }

  function handleSyncAck(ws, msg) {
    const state = connections.get(ws);
    if (!state) {
      sendError(ws, "NOT_JOINED", "Must join a room before acknowledging synchronization");
      return;
    }
    if (typeof msg.syncId !== "string" || msg.syncId.length === 0) {
      sendError(ws, "INVALID_SYNC", "Missing syncId on sync_ack");
      return;
    }

    const syncEntry = pendingSyncs.get(msg.syncId);
    if (!syncEntry || syncEntry.requesterWs !== ws || syncEntry.roomId !== state.roomId) {
      sendError(ws, "INVALID_SYNC", "Unknown or mismatched sync_ack");
      return;
    }

    pendingSyncs.delete(msg.syncId);
    state.synchronized = true;

    sendJson(ws, {
      type: "sync_complete",
      roomId: state.roomId,
      syncId: msg.syncId
    });
  }

  function checkRateLimit(ws) {
    const nowMs = Date.now();
    let bucket = rateStates.get(ws);
    if (!bucket || nowMs - bucket.windowStart >= rateLimitWindowMs) {
      if (bucket && nowMs - bucket.windowStart >= rateLimitWindowMs * 5) {
        rateStrikes.set(ws, 0);
      }
      bucket = { windowStart: nowMs, count: 1 };
      rateStates.set(ws, bucket);
      return true;
    }
    bucket.count += 1;
    return bucket.count <= rateLimitMaxMessages;
  }

  function handleMessage(ws, rawData, isBinary) {
    aliveClients.set(ws, true);

    if (!checkRateLimit(ws)) {
      const strikes = (rateStrikes.get(ws) ?? 0) + 1;
      rateStrikes.set(ws, strikes);
      sendError(
        ws,
        "RATE_LIMIT_EXCEEDED",
        `Rate limit exceeded: max ${rateLimitMaxMessages} messages per ${rateLimitWindowMs}ms`
      );
      if (strikes >= rateLimitStrikes) {
        removeConnection(ws);
        try {
          ws.close(1008, "Repeated rate-limit violations");
        } catch {
          try {
            ws.terminate();
          } catch {
            // ignore
          }
        }
      }
      return;
    }

    if (isBinary) {
      sendError(ws, "INVALID_MESSAGE", "Binary frames are not supported");
      return;
    }

    const byteLength = Buffer.isBuffer(rawData)
      ? rawData.byteLength
      : Buffer.byteLength(String(rawData), "utf8");

    if (byteLength > maxSnapshotBytes) {
      sendError(ws, "PAYLOAD_TOO_LARGE", `Message exceeds max size of ${maxSnapshotBytes} bytes`);
      return;
    }

    let msg;
    try {
      msg = JSON.parse(rawData.toString("utf8"));
    } catch {
      sendError(ws, "INVALID_MESSAGE", "Message must be valid JSON");
      return;
    }

    if (!msg || typeof msg !== "object" || Array.isArray(msg)) {
      sendError(ws, "INVALID_MESSAGE", "Message must be a JSON object");
      return;
    }

    const isSnapshotEnvelope = msg.type === "sync_snapshot" || msg.type === "sync_seed";
    if (!isSnapshotEnvelope && byteLength > maxMessageBytes) {
      const candidateOpIds = extractCandidateOpIds(msg);
      sendError(ws, "PAYLOAD_TOO_LARGE", `Message exceeds max size of ${maxMessageBytes} bytes`, {
        ...(candidateOpIds.length > 0
          ? {
              opIds: candidateOpIds,
              ...(msg.type === "operation" ? { opId: candidateOpIds[0] } : {})
            }
          : {}),
        durable: false
      });
      return;
    }

    if (msg.type === "join") {
      handleJoin(ws, msg);
    } else if (msg.type === "operation") {
      handleOperation(ws, msg);
    } else if (msg.type === "operation_batch") {
      handleOperationBatch(ws, msg, byteLength);
    } else if (msg.type === "sync_snapshot") {
      handleSyncSnapshot(ws, msg);
    } else if (msg.type === "sync_ack") {
      handleSyncAck(ws, msg);
    } else if (msg.type === "sync_seed") {
      handleSyncSeed(ws, msg);
    } else {
      sendError(ws, "INVALID_MESSAGE", `Unsupported message type: "${String(msg.type)}"`);
    }
  }

  async function runBoundedStorageHealthCheck() {
    if (!roomStore || typeof roomStore.checkHealth !== "function") {
      return { ok: true };
    }
    let timer = null;
    try {
      await Promise.race([
        roomStore.checkHealth({ timeoutMs: healthCheckTimeoutMs }),
        new Promise((_, reject) => {
          timer = setTimeout(() => {
            reject(new Error(`Health check timed out after ${healthCheckTimeoutMs}ms`));
          }, healthCheckTimeoutMs);
          if (typeof timer.unref === "function") timer.unref();
        })
      ]);
      return { ok: true };
    } finally {
      if (timer !== null) {
        clearTimeout(timer);
      }
    }
  }

  function writeJsonHttpResponse(res, statusCode, payload, method = "GET") {
    const body = JSON.stringify(payload);
    res.writeHead(statusCode, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "Content-Length": Buffer.byteLength(body, "utf8")
    });
    if (method === "HEAD") {
      res.end();
    } else {
      res.end(body);
    }
  }

  async function handleHttpRequest(req, res) {
    const method = (req.method || "GET").toUpperCase();
    if (method !== "GET" && method !== "HEAD") {
      writeJsonHttpResponse(res, 405, { ok: false, error: "Method not allowed" }, method);
      return;
    }

    let pathname = "/";
    try {
      pathname = new URL(req.url || "/", "http://localhost").pathname;
    } catch {
      writeJsonHttpResponse(res, 400, { ok: false, error: "Malformed URL" }, method);
      return;
    }

    if (pathname === "/healthz") {
      if (isShuttingDown) {
        writeJsonHttpResponse(res, 503, { ok: false, status: "shutting_down" }, method);
        return;
      }
      writeJsonHttpResponse(res, 200, { ok: true, status: "alive" }, method);
      return;
    }

    if (pathname === "/readyz") {
      if (isShuttingDown) {
        writeJsonHttpResponse(res, 503, { ok: false, status: "shutting_down" }, method);
        return;
      }
      try {
        await runBoundedStorageHealthCheck();
        writeJsonHttpResponse(
          res,
          200,
          { ok: true, status: "ready", storage: resolvedStorageType },
          method
        );
      } catch {
        writeJsonHttpResponse(
          res,
          503,
          { ok: false, status: "not_ready", storage: resolvedStorageType },
          method
        );
      }
      return;
    }

    writeJsonHttpResponse(res, 404, { ok: false, error: "Not found" }, method);
  }

  return {
    /**
     * Starts listening for HTTP health probes and WebSocket connections.
     * @returns {Promise<{ host: string, port: number, url: string }>}
     */
    start() {
      if (wss || httpServer) {
        throw new Error("WebSocket server is already started");
      }

      isShuttingDown = false;
      return new Promise((resolve, reject) => {
        const frameLimit = Math.max(maxSnapshotBytes * 2, maxMessageBytes * 4, 131072);
        const createdHttpServer = http.createServer((req, res) => {
          void handleHttpRequest(req, res);
        });
        httpServer = createdHttpServer;

        const createdWss = new WebSocketServer({
          server: createdHttpServer,
          maxPayload: frameLimit,
          verifyClient: (info, done) => {
            if (isShuttingDown) {
              done(false, 503, "Server is shutting down");
              return;
            }
            const rawOrigin = info.req?.headers?.origin;
            if (rawOrigin === undefined) {
              if (!allowMissingOrigin) {
                done(false, 403, "Origin header is required");
                return;
              }
            } else {
              const normalized = normalizeOrigin(rawOrigin);
              if (!normalized || !allowedOriginSet.has(normalized)) {
                done(false, 403, "Origin not allowed");
                return;
              }
            }
            if (wss && wss.clients.size >= maxConnections) {
              done(false, 503, "Server connection limit reached");
              return;
            }
            const clientIp = resolveClientIp(info.req, { trustProxyHops });
            if (!checkAndRecordConnAttempt(clientIp)) {
              done(false, 429, "Too many connection attempts");
              return;
            }
            if ((connectionsByIp.get(clientIp) ?? 0) >= maxConnectionsPerIp) {
              done(false, 429, "Per-IP active connection limit reached");
              return;
            }
            done(true);
          }
        });
        wss = createdWss;

        const onStartupError = (err) => {
          wss = null;
          httpServer = null;
          try {
            createdWss.close();
          } catch {
            // ignore
          }
          reject(err);
        };

        createdHttpServer.once("error", onStartupError);
        createdHttpServer.listen(port, host, () => {
          createdHttpServer.off("error", onStartupError);
          const addr = createdHttpServer.address();
          const boundPort = typeof addr === "object" && addr ? addr.port : port;

          heartbeatTimer = setInterval(() => {
            if (!wss || isShuttingDown) return;
            for (const client of wss.clients) {
              if (client.readyState !== WebSocket.OPEN) continue;
              if (aliveClients.get(client) === false) {
                removeConnection(client);
                try {
                  client.terminate();
                } catch {
                  // ignore
                }
                continue;
              }
              aliveClients.set(client, false);
              try {
                client.ping();
              } catch {
                // ignore
              }
            }
          }, heartbeatIntervalMs);
          if (typeof heartbeatTimer.unref === "function") {
            heartbeatTimer.unref();
          }

          resolve({
            host,
            port: boundPort,
            url: `ws://${host}:${boundPort}`
          });
        });

        createdWss.on("connection", (ws, req) => {
          const clientIp = resolveClientIp(req, { trustProxyHops });
          trackIpConnect(ws, clientIp);
          aliveClients.set(ws, true);

          ws.on("pong", () => {
            aliveClients.set(ws, true);
          });
          ws.on("message", (data, isBinary) => {
            handleMessage(ws, data, isBinary);
          });
          ws.on("close", () => {
            removeConnection(ws);
          });
          ws.on("error", () => {
            removeConnection(ws);
          });
        });
      });
    },

    /**
     * Stops heartbeat, drains in-flight room persistence tasks, closes active client
     * connections, closes HTTP/WebSocket listeners, and shuts down room storage cleanly.
     * @returns {Promise<void>}
     */
    async close() {
      if (!wss && !httpServer) {
        return;
      }
      isShuttingDown = true;
      if (heartbeatTimer !== null) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
      }

      const server = wss;
      const activeHttpServer = httpServer;
      wss = null;
      httpServer = null;

      if (server) {
        for (const client of server.clients) {
          releaseIpConnect(client);
          try {
            client.terminate();
          } catch {
            // ignore
          }
        }
      }

      if (roomQueues.size > 0) {
        await Promise.allSettled(Array.from(roomQueues.values()));
      }

      rooms.clear();
      connections.clear();
      pendingSyncs.clear();
      roomStates.clear();
      inMemoryRoomBatches.clear();
      joiningSockets.clear();
      connectionsByIp.clear();
      connRateBuckets.clear();

      if (server) {
        await new Promise((resolve, reject) => {
          server.close((err) => {
            if (err) reject(err);
            else resolve();
          });
        });
      }

      if (activeHttpServer && activeHttpServer.listening) {
        activeHttpServer.closeAllConnections?.();
        await new Promise((resolve, reject) => {
          activeHttpServer.close((err) => {
            if (err) reject(err);
            else resolve();
          });
        });
      }

      if (roomStore && typeof roomStore.close === "function") {
        await roomStore.close();
      }
    },

    getStorageType() {
      return resolvedStorageType;
    },

    checkStorageHealth() {
      return runBoundedStorageHealthCheck();
    },

    /**
     * Returns an array of siteIds currently joined in the specified room.
     * @param {string} roomId
     * @returns {string[]}
     */
    getRoomMembers(roomId) {
      const room = rooms.get(roomId);
      return room ? Array.from(room.keys()) : [];
    },

    /**
     * Returns the number of active non-empty rooms.
     * @returns {number}
     */
    getRoomCount() {
      return rooms.size;
    },

    /**
     * Returns the number of cached room state entries currently held in memory.
     * @returns {number}
     */
    getCachedRoomStateCount() {
      return roomStates.size;
    },

    /**
     * Returns whether a cached room state entry exists in memory for the room.
     * @param {string} roomId
     * @returns {boolean}
     */
    hasCachedRoomState(roomId) {
      return roomStates.has(roomId);
    },

    /**
     * Returns the number of active connected WebSocket clients in `wss.clients`.
     * @returns {number}
     */
    getConnectionCount() {
      return wss ? wss.clients.size : 0;
    },

    /**
     * Returns whether a specific member in a room has completed synchronization.
     * @param {string} roomId
     * @param {string} siteId
     * @returns {boolean}
     */
    isMemberSynchronized(roomId, siteId) {
      const room = rooms.get(roomId);
      if (!room) return false;
      const ws = room.get(siteId);
      if (!ws) return false;
      const state = connections.get(ws);
      return Boolean(state && state.synchronized);
    }
  };
}
