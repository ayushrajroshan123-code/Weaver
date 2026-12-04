/**
 * WEAVER — PostgreSQL Durable Room Storage Adapter
 *
 * Implements the asynchronous `{ loadRoom, saveRoom }` room-store contract
 * backed by PostgreSQL using lossless UTF-8 BYTEA serialization of complete
 * RGADocument v1 structural snapshots and BIGINT revision optimistic
 * concurrency control.
 */

import pg from "pg";
import { ROOM_STORAGE_SCHEMA_VERSION, validateAndCloneRoomSnapshot } from "./room-store.js";

const { Pool } = pg;

export const POSTGRES_ROOM_STORAGE_SCHEMA_VERSION = ROOM_STORAGE_SCHEMA_VERSION;
export const DEFAULT_PG_MAX_CONNECTIONS = 10;
export const DEFAULT_PG_CONNECTION_TIMEOUT_MS = 8000;
export const DEFAULT_PG_QUERY_TIMEOUT_MS = 10000;
export const DEFAULT_PG_IDLE_TIMEOUT_MS = 30000;
export const DEFAULT_PG_HEALTH_TIMEOUT_MS = 5000;
export const DEFAULT_PG_MAX_PERSISTED_ROOMS = 250;

const ROOM_CREATION_QUOTA_LOCK_KEY = 719283741;
const MAX_ROOM_ID_LENGTH = 128;
const utf8Decoder = new TextDecoder("utf-8", { fatal: true });

function makeStoreError(message, code, cause) {
  const err = new Error(message);
  err.code = code;
  if (cause !== undefined) {
    err.cause = cause;
  }
  return err;
}

function isValidRoomId(roomId) {
  return (
    typeof roomId === "string" &&
    roomId.trim().length > 0 &&
    roomId.length <= MAX_ROOM_ID_LENGTH &&
    !/[\r\n]/.test(roomId)
  );
}

/**
 * Returns true if `value` contains NUL (`\u0000`) or any unpaired UTF-16
 * surrogate code unit that PostgreSQL UTF-8 `TEXT` cannot store losslessly.
 * @param {string} value
 * @returns {boolean}
 */
function hasPostgresIncompatibleTextChars(value) {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code === 0) {
      return true;
    }
    if (code >= 0xd800 && code <= 0xdbff) {
      if (i + 1 >= value.length) {
        return true;
      }
      const next = value.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        return true;
      }
      i += 1;
      continue;
    }
    if (code >= 0xdc00 && code <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/**
 * Losslessly, deterministically, and collision-free encodes any valid JS
 * `roomId` string into valid NUL-free UTF-8 PostgreSQL `TEXT`.
 *
 * - Normal valid Unicode scalars without NUL use prefix `"u:"`.
 * - Strings with `\u0000` or unpaired UTF-16 surrogates use fixed 4-hex-digit
 *   UTF-16 code-unit encoding with prefix `"w:"`.
 *
 * @param {string} roomId
 * @returns {string}
 */
export function encodeRoomIdForPgText(roomId) {
  if (!isValidRoomId(roomId)) {
    throw makeStoreError("Invalid roomId", "INVALID_ROOM");
  }
  if (!hasPostgresIncompatibleTextChars(roomId)) {
    return `u:${roomId}`;
  }
  let hex = "";
  for (let i = 0; i < roomId.length; i += 1) {
    hex += roomId.charCodeAt(i).toString(16).padStart(4, "0");
  }
  return `w:${hex}`;
}

/**
 * Decodes an encoded PostgreSQL `room_id` key back into the exact JS string.
 * @param {any} encoded
 * @returns {string}
 */
export function decodeRoomIdFromPgText(encoded) {
  if (typeof encoded !== "string" || encoded.length < 3) {
    throw makeStoreError("Malformed persisted room_id encoding", "CORRUPTED_ROOM_DATA");
  }
  if (encoded.startsWith("u:")) {
    const decoded = encoded.slice(2);
    if (!isValidRoomId(decoded) || hasPostgresIncompatibleTextChars(decoded)) {
      throw makeStoreError("Malformed persisted UTF-8 room_id value", "CORRUPTED_ROOM_DATA");
    }
    return decoded;
  }
  if (encoded.startsWith("w:")) {
    const hex = encoded.slice(2);
    if (hex.length === 0 || hex.length % 4 !== 0 || !/^[0-9a-f]+$/.test(hex)) {
      throw makeStoreError("Malformed persisted hex room_id value", "CORRUPTED_ROOM_DATA");
    }
    let decoded = "";
    for (let i = 0; i < hex.length; i += 4) {
      decoded += String.fromCharCode(Number.parseInt(hex.slice(i, i + 4), 16));
    }
    if (!isValidRoomId(decoded)) {
      throw makeStoreError("Decoded persisted room_id failed validation", "CORRUPTED_ROOM_DATA");
    }
    return decoded;
  }
  throw makeStoreError("Unsupported persisted room_id prefix", "CORRUPTED_ROOM_DATA");
}

/**
 * Parses a PostgreSQL BIGINT revision without unsafe JavaScript Number loss.
 * @param {any} rawRevision
 * @param {{ allowZero?: boolean }} [opts]
 * @returns {bigint}
 */
export function parseRevisionBigInt(rawRevision, { allowZero = false } = {}) {
  let value;
  if (typeof rawRevision === "bigint") {
    value = rawRevision;
  } else if (typeof rawRevision === "number") {
    if (!Number.isSafeInteger(rawRevision)) {
      throw makeStoreError("Unsafe or non-integer revision value", "CORRUPTED_ROOM_DATA");
    }
    value = BigInt(rawRevision);
  } else if (typeof rawRevision === "string") {
    const trimmed = rawRevision.trim();
    if (!/^(0|[1-9][0-9]*)$/.test(trimmed)) {
      throw makeStoreError(`Malformed revision string: "${rawRevision}"`, "CORRUPTED_ROOM_DATA");
    }
    value = BigInt(trimmed);
  } else {
    throw makeStoreError("Missing or malformed revision value", "CORRUPTED_ROOM_DATA");
  }

  if (allowZero ? value < 0n : value < 1n) {
    throw makeStoreError(`Revision out of valid bounds: ${value.toString()}`, "CORRUPTED_ROOM_DATA");
  }
  return value;
}

function parsePositiveIntOption(value, fallback, name) {
  if (value === undefined) return fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`${name} must be a positive safe integer`);
  }
  return value;
}

function toSnapshotBuffer(rawSnapshot) {
  if (Buffer.isBuffer(rawSnapshot)) {
    return rawSnapshot;
  }
  if (rawSnapshot instanceof Uint8Array) {
    return Buffer.from(rawSnapshot.buffer, rawSnapshot.byteOffset, rawSnapshot.byteLength);
  }
  throw makeStoreError("Persisted snapshot payload must be binary BYTEA", "CORRUPTED_ROOM_DATA");
}

function parseUpdatedAtMs(row, fallbackNow) {
  const rawMs = row?.updated_at_ms;
  if (typeof rawMs === "number" && Number.isFinite(rawMs)) {
    return Math.trunc(rawMs);
  }
  if (typeof rawMs === "string" && rawMs.trim().length > 0) {
    const parsed = Number(rawMs);
    if (Number.isFinite(parsed)) {
      return Math.trunc(parsed);
    }
  }
  if (row?.updated_at instanceof Date && Number.isFinite(row.updated_at.getTime())) {
    return row.updated_at.getTime();
  }
  if (typeof row?.updated_at === "string") {
    const parsedDate = Date.parse(row.updated_at);
    if (Number.isFinite(parsedDate)) {
      return parsedDate;
    }
  }
  return fallbackNow();
}

/**
 * Creates a PostgreSQL-backed durable room snapshot store preserving
 * `{ loadRoom, saveRoom }` semantics alongside `checkHealth()` and `close()`.
 *
 * @param {{
 *   connectionString?: string,
 *   pool?: { query: Function, end?: Function },
 *   maxConnections?: number,
 *   connectionTimeoutMillis?: number,
 *   queryTimeoutMillis?: number,
 *   idleTimeoutMillis?: number,
 *   healthCheckTimeoutMillis?: number,
 *   maxPersistedRooms?: number | null,
 *   maxTotalPersistedBytes?: number | null,
 *   ssl?: any,
 *   now?: () => number
 * }} options
 */
export function createPostgresRoomStore(options) {
  if (!options || typeof options !== "object" || Array.isArray(options)) {
    throw new TypeError("createPostgresRoomStore requires an options object");
  }

  const hasInjectedPool = options.pool !== undefined && options.pool !== null;
  if (hasInjectedPool) {
    if (typeof options.pool !== "object" || typeof options.pool.query !== "function") {
      throw new TypeError("createPostgresRoomStore options.pool must provide a query() method");
    }
  } else if (typeof options.connectionString !== "string" || options.connectionString.trim().length === 0) {
    throw new TypeError("createPostgresRoomStore requires options.connectionString or options.pool");
  }

  if (options.ssl && typeof options.ssl === "object" && options.ssl.rejectUnauthorized === false) {
    throw new TypeError("Disabling TLS certificate verification (ssl.rejectUnauthorized: false) is forbidden");
  }

  const maxConnections = parsePositiveIntOption(
    options.maxConnections,
    DEFAULT_PG_MAX_CONNECTIONS,
    "maxConnections"
  );
  const connectionTimeoutMillis = parsePositiveIntOption(
    options.connectionTimeoutMillis,
    DEFAULT_PG_CONNECTION_TIMEOUT_MS,
    "connectionTimeoutMillis"
  );
  const queryTimeoutMillis = parsePositiveIntOption(
    options.queryTimeoutMillis,
    DEFAULT_PG_QUERY_TIMEOUT_MS,
    "queryTimeoutMillis"
  );
  const idleTimeoutMillis = parsePositiveIntOption(
    options.idleTimeoutMillis,
    DEFAULT_PG_IDLE_TIMEOUT_MS,
    "idleTimeoutMillis"
  );
  const healthCheckTimeoutMillis = parsePositiveIntOption(
    options.healthCheckTimeoutMillis,
    DEFAULT_PG_HEALTH_TIMEOUT_MS,
    "healthCheckTimeoutMillis"
  );
  const maxPersistedRooms =
    options.maxPersistedRooms === null
      ? null
      : parsePositiveIntOption(
          options.maxPersistedRooms,
          DEFAULT_PG_MAX_PERSISTED_ROOMS,
          "maxPersistedRooms"
        );
  const maxTotalPersistedBytes =
    options.maxTotalPersistedBytes === null || options.maxTotalPersistedBytes === undefined
      ? null
      : parsePositiveIntOption(
          options.maxTotalPersistedBytes,
          options.maxTotalPersistedBytes,
          "maxTotalPersistedBytes"
        );
  const now = typeof options.now === "function" ? options.now : () => Date.now();

  const ownsPool = !hasInjectedPool;
  const pool = hasInjectedPool
    ? options.pool
    : new Pool({
        connectionString: options.connectionString,
        max: maxConnections,
        connectionTimeoutMillis,
        idleTimeoutMillis,
        query_timeout: queryTimeoutMillis,
        statement_timeout: queryTimeoutMillis,
        ...(options.ssl !== undefined ? { ssl: options.ssl } : {})
      });

  /**
   * Per-room revision cache inside this adapter instance:
   * - `{ status: "absent" }`: confirmed absent on last loadRoom()
   * - `{ status: "loaded", revision: bigint }`: last confirmed DB revision
   * - `{ status: "uncertain" }`: prior write had ambiguous/conflict outcome; requires loadRoom()
   *
   * @type {Map<string, { status: "absent" } | { status: "loaded", revision: bigint } | { status: "uncertain" }>}
   */
  const revisionStates = new Map();
  /** @type {Map<string, Promise<any>>} */
  const roomQueues = new Map();

  let closed = false;
  let closePromise = null;

  function enqueueRoomOp(roomId, taskFn) {
    const prev = roomQueues.get(roomId) ?? Promise.resolve();
    const next = prev.then(() => taskFn());
    const clearQueueSlot = () => {
      if (roomQueues.get(roomId) === tracked) {
        roomQueues.delete(roomId);
      }
    };
    const tracked = next.then(clearQueueSlot, clearQueueSlot);
    roomQueues.set(roomId, tracked);
    return next;
  }

  function assertOpen() {
    if (closed) {
      throw makeStoreError("PostgresRoomStore has been closed", "STORE_CLOSED");
    }
  }

  /**
   * Loads and validates persisted room state from PostgreSQL, or returns `null`
   * when the room genuinely does not exist.
   *
   * @param {string} roomId
   * @returns {Promise<{ roomId: string, updatedAt: number, schemaVersion: number, revision: string, snapshot: any } | null>}
   */
  async function loadRoom(roomId) {
    assertOpen();
    const encodedRoomId = encodeRoomIdForPgText(roomId);

    return enqueueRoomOp(roomId, async () => {
      assertOpen();

      let result;
      try {
        result = await pool.query(
          `SELECT room_id, schema_version, revision, snapshot, node_count, snapshot_bytes,
                  (EXTRACT(EPOCH FROM updated_at) * 1000) AS updated_at_ms
             FROM weaver_rooms
            WHERE room_id = $1`,
          [encodedRoomId]
        );
      } catch (err) {
        throw makeStoreError(`Failed to load room "${roomId}" from PostgreSQL: ${err.message}`, "STORAGE_ERROR", err);
      }

      if (!result || !Array.isArray(result.rows)) {
        throw makeStoreError(`Malformed query result loading room "${roomId}"`, "STORAGE_ERROR");
      }

      if (result.rows.length === 0) {
        revisionStates.set(roomId, { status: "absent" });
        return null;
      }

      const row = result.rows[0];
      if (!row || typeof row !== "object") {
        throw makeStoreError(`Malformed persisted room row for "${roomId}"`, "CORRUPTED_ROOM_DATA");
      }

      const decodedRoomId = decodeRoomIdFromPgText(row.room_id);
      if (decodedRoomId !== roomId) {
        throw makeStoreError(
          `Persisted room_id mismatch for "${roomId}"`,
          "CORRUPTED_ROOM_DATA"
        );
      }

      const schemaVersion = Number(row.schema_version);
      if (schemaVersion !== POSTGRES_ROOM_STORAGE_SCHEMA_VERSION) {
        throw makeStoreError(
          `Unsupported room storage schema_version: ${String(row.schema_version)}`,
          "CORRUPTED_ROOM_DATA"
        );
      }

      const revision = parseRevisionBigInt(row.revision, { allowZero: false });
      const snapshotBuf = toSnapshotBuffer(row.snapshot);

      if (
        row.snapshot_bytes !== undefined &&
        row.snapshot_bytes !== null &&
        Number(row.snapshot_bytes) !== snapshotBuf.byteLength
      ) {
        throw makeStoreError(
          `Persisted snapshot_bytes mismatch for room "${roomId}"`,
          "CORRUPTED_ROOM_DATA"
        );
      }

      let rawJson;
      try {
        rawJson = utf8Decoder.decode(snapshotBuf);
      } catch (err) {
        throw makeStoreError(`Invalid UTF-8 bytes in persisted room "${roomId}"`, "CORRUPTED_ROOM_DATA", err);
      }

      let parsedSnapshot;
      try {
        parsedSnapshot = JSON.parse(rawJson);
      } catch (err) {
        throw makeStoreError(`Corrupted JSON in persisted room "${roomId}"`, "CORRUPTED_ROOM_DATA", err);
      }

      let validatedSnapshot;
      try {
        validatedSnapshot = validateAndCloneRoomSnapshot(parsedSnapshot);
      } catch (err) {
        throw makeStoreError(
          `Invalid CRDT snapshot in persisted room "${roomId}": ${err.message}`,
          "CORRUPTED_ROOM_DATA",
          err
        );
      }

      if (
        row.node_count !== undefined &&
        row.node_count !== null &&
        Number(row.node_count) !== validatedSnapshot.nodes.length
      ) {
        throw makeStoreError(
          `Persisted node_count mismatch for room "${roomId}"`,
          "CORRUPTED_ROOM_DATA"
        );
      }

      revisionStates.set(roomId, { status: "loaded", revision });

      return {
        schemaVersion: POSTGRES_ROOM_STORAGE_SCHEMA_VERSION,
        roomId,
        updatedAt: parseUpdatedAtMs(row, now),
        revision: revision.toString(),
        snapshot: validatedSnapshot
      };
    });
  }

  /**
   * Optimistically persists a validated room snapshot using either conditional
   * first-revision insert (`revision = 1`) or conditional revision-matched update
   * (`WHERE revision = $expected`). Never performs blind overwrites or retries
   * ambiguous writes.
   *
   * @param {string} roomId
   * @param {any} snapshot
   * @param {{ expectedRevision?: string | number | bigint }} [saveOptions]
   * @returns {Promise<{ roomId: string, updatedAt: number, schemaVersion: number, revision: string, snapshot: any }>}
   */
  async function saveRoom(roomId, snapshot, saveOptions = {}) {
    assertOpen();
    const encodedRoomId = encodeRoomIdForPgText(roomId);
    const validatedSnapshot = validateAndCloneRoomSnapshot(snapshot);
    const serializedBuf = Buffer.from(JSON.stringify(validatedSnapshot), "utf8");
    const nodeCount = validatedSnapshot.nodes.length;
    const snapshotBytes = serializedBuf.byteLength;

    const hasExplicitExpected =
      saveOptions !== undefined &&
      saveOptions !== null &&
      saveOptions.expectedRevision !== undefined;
    const explicitExpectedRev = hasExplicitExpected
      ? parseRevisionBigInt(saveOptions.expectedRevision, { allowZero: true })
      : null;
    const entryCache = revisionStates.get(roomId);

    return enqueueRoomOp(roomId, async () => {
      assertOpen();

      const cached = revisionStates.get(roomId);
      if (
        (entryCache && entryCache.status === "uncertain") ||
        (cached && cached.status === "uncertain")
      ) {
        throw makeStoreError(
          `Revision state for room "${roomId}" is uncertain after an incomplete write; reload room before saving`,
          "STORAGE_CONFLICT"
        );
      }

      let expectedRev;
      if (explicitExpectedRev !== null) {
        if (cached) {
          const cachedRev = cached.status === "loaded" ? cached.revision : 0n;
          if (cachedRev !== explicitExpectedRev) {
            throw makeStoreError(
              `Expected revision ${explicitExpectedRev.toString()} conflicts with cached revision ${cachedRev.toString()} for room "${roomId}"`,
              "STORAGE_CONFLICT"
            );
          }
        }
        expectedRev = explicitExpectedRev;
      } else {
        const entryRev = entryCache && entryCache.status === "loaded" ? entryCache.revision : 0n;
        const currentRev = cached && cached.status === "loaded" ? cached.revision : 0n;
        if (cached && entryRev !== currentRev) {
          throw makeStoreError(
            `Concurrent state change detected for room "${roomId}": cached revision moved from ${entryRev.toString()} to ${currentRev.toString()}`,
            "STORAGE_CONFLICT"
          );
        }
        expectedRev = currentRev;
      }

      let result;
      const useQuotaTx =
        (expectedRev === 0n && (maxPersistedRooms !== null || maxTotalPersistedBytes !== null)) ||
        (expectedRev >= 1n && maxTotalPersistedBytes !== null);

      if (useQuotaTx) {
        const useClientTx = typeof pool.connect === "function";
        const client = useClientTx ? await pool.connect().catch((err) => {
          revisionStates.set(roomId, { status: "uncertain" });
          throw makeStoreError(
            `Failed to acquire PostgreSQL connection for room "${roomId}": ${err.message}`,
            "STORAGE_ERROR",
            err
          );
        }) : pool;

        let inTx = false;
        try {
          if (useClientTx) {
            await client.query("BEGIN");
            inTx = true;
            await client.query("SELECT pg_advisory_xact_lock($1)", [ROOM_CREATION_QUOTA_LOCK_KEY]);
          }

          if (expectedRev === 0n) {
            const existsRes = await client.query(
              "SELECT 1 FROM weaver_rooms WHERE room_id = $1",
              [encodedRoomId]
            );
            if (existsRes && Array.isArray(existsRes.rows) && existsRes.rows.length > 0) {
              if (inTx) {
                await client.query("ROLLBACK").catch(() => {});
                inTx = false;
              }
              revisionStates.set(roomId, { status: "uncertain" });
              throw makeStoreError(
                `Storage conflict: room "${roomId}" already exists in PostgreSQL`,
                "STORAGE_CONFLICT"
              );
            }

            const usageRes = await client.query(
              `SELECT COUNT(*)::bigint AS total_rooms,
                      COALESCE(SUM(snapshot_bytes), 0)::bigint AS total_bytes
                 FROM weaver_rooms`
            );
            const usageRow = usageRes?.rows?.[0];
            const totalRooms = parseRevisionBigInt(usageRow?.total_rooms ?? "0", { allowZero: true });
            const totalBytes = parseRevisionBigInt(usageRow?.total_bytes ?? "0", { allowZero: true });

            if (maxPersistedRooms !== null && totalRooms >= BigInt(maxPersistedRooms)) {
              if (inTx) {
                await client.query("ROLLBACK").catch(() => {});
                inTx = false;
              }
              revisionStates.set(roomId, { status: "absent" });
              throw makeStoreError(
                `Persisted room quota exceeded (limit: ${maxPersistedRooms} rooms)`,
                "ROOM_QUOTA_EXCEEDED"
              );
            }
            if (
              maxTotalPersistedBytes !== null &&
              totalBytes + BigInt(snapshotBytes) > BigInt(maxTotalPersistedBytes)
            ) {
              if (inTx) {
                await client.query("ROLLBACK").catch(() => {});
                inTx = false;
              }
              revisionStates.set(roomId, { status: "absent" });
              throw makeStoreError(
                `Persisted storage quota exceeded (limit: ${maxTotalPersistedBytes} bytes)`,
                "ROOM_QUOTA_EXCEEDED"
              );
            }

            result = await client.query(
              `INSERT INTO weaver_rooms (room_id, schema_version, revision, snapshot, node_count, snapshot_bytes)
               VALUES ($1, $2, 1, $3, $4, $5)
               ON CONFLICT (room_id) DO NOTHING
               RETURNING revision, (EXTRACT(EPOCH FROM updated_at) * 1000) AS updated_at_ms`,
              [encodedRoomId, POSTGRES_ROOM_STORAGE_SCHEMA_VERSION, serializedBuf, nodeCount, snapshotBytes]
            );
          } else {
            const currentRes = await client.query(
              useClientTx
                ? "SELECT revision, snapshot_bytes FROM weaver_rooms WHERE room_id = $1 FOR UPDATE"
                : "SELECT revision, snapshot_bytes FROM weaver_rooms WHERE room_id = $1",
              [encodedRoomId]
            );
            const currentRow = currentRes?.rows?.[0];
            if (!currentRow || parseRevisionBigInt(currentRow.revision, { allowZero: false }) !== expectedRev) {
              if (inTx) {
                await client.query("ROLLBACK").catch(() => {});
                inTx = false;
              }
              revisionStates.set(roomId, { status: "uncertain" });
              throw makeStoreError(
                `Storage conflict: stale revision ${expectedRev.toString()} for room "${roomId}"`,
                "STORAGE_CONFLICT"
              );
            }

            const prevBytes = parseRevisionBigInt(currentRow.snapshot_bytes ?? "0", { allowZero: true });
            const nextBytes = BigInt(snapshotBytes);
            if (nextBytes > prevBytes) {
              const sumRes = await client.query(
                "SELECT COALESCE(SUM(snapshot_bytes), 0)::bigint AS total_bytes FROM weaver_rooms"
              );
              const totalBytes = parseRevisionBigInt(sumRes?.rows?.[0]?.total_bytes ?? "0", { allowZero: true });
              const projectedBytes = totalBytes - prevBytes + nextBytes;
              if (projectedBytes > BigInt(maxTotalPersistedBytes)) {
                if (inTx) {
                  await client.query("ROLLBACK").catch(() => {});
                  inTx = false;
                }
                revisionStates.set(roomId, { status: "loaded", revision: expectedRev });
                throw makeStoreError(
                  `Persisted storage quota exceeded (limit: ${maxTotalPersistedBytes} bytes)`,
                  "ROOM_QUOTA_EXCEEDED"
                );
              }
            }

            result = await client.query(
              `UPDATE weaver_rooms
                  SET schema_version = $2,
                      revision = revision + 1,
                      snapshot = $3,
                      node_count = $4,
                      snapshot_bytes = $5,
                      updated_at = NOW()
                WHERE room_id = $1
                  AND revision = $6::bigint
               RETURNING revision, (EXTRACT(EPOCH FROM updated_at) * 1000) AS updated_at_ms`,
              [
                encodedRoomId,
                POSTGRES_ROOM_STORAGE_SCHEMA_VERSION,
                serializedBuf,
                nodeCount,
                snapshotBytes,
                expectedRev.toString()
              ]
            );
          }

          if (inTx) {
            await client.query("COMMIT");
            inTx = false;
          }
        } catch (err) {
          if (inTx) {
            await client.query("ROLLBACK").catch(() => {});
          }
          if (err && (err.code === "STORAGE_CONFLICT" || err.code === "ROOM_QUOTA_EXCEEDED")) {
            throw err;
          }
          revisionStates.set(roomId, { status: "uncertain" });
          throw makeStoreError(
            `Failed to persist room "${roomId}" to PostgreSQL: ${err.message}`,
            "STORAGE_ERROR",
            err
          );
        } finally {
          if (useClientTx && typeof client.release === "function") {
            client.release();
          }
        }
      } else {
        try {
          if (expectedRev === 0n) {
            result = await pool.query(
              `INSERT INTO weaver_rooms (room_id, schema_version, revision, snapshot, node_count, snapshot_bytes)
               VALUES ($1, $2, 1, $3, $4, $5)
               ON CONFLICT (room_id) DO NOTHING
               RETURNING revision, (EXTRACT(EPOCH FROM updated_at) * 1000) AS updated_at_ms`,
              [encodedRoomId, POSTGRES_ROOM_STORAGE_SCHEMA_VERSION, serializedBuf, nodeCount, snapshotBytes]
            );
          } else {
            result = await pool.query(
              `UPDATE weaver_rooms
                  SET schema_version = $2,
                      revision = revision + 1,
                      snapshot = $3,
                      node_count = $4,
                      snapshot_bytes = $5,
                      updated_at = NOW()
                WHERE room_id = $1
                  AND revision = $6::bigint
               RETURNING revision, (EXTRACT(EPOCH FROM updated_at) * 1000) AS updated_at_ms`,
              [
                encodedRoomId,
                POSTGRES_ROOM_STORAGE_SCHEMA_VERSION,
                serializedBuf,
                nodeCount,
                snapshotBytes,
                expectedRev.toString()
              ]
            );
          }
        } catch (err) {
          // Write may have committed remotely before failure/timeout; force reload before next write.
          revisionStates.set(roomId, { status: "uncertain" });
          throw makeStoreError(
            `Failed to persist room "${roomId}" to PostgreSQL: ${err.message}`,
            "STORAGE_ERROR",
            err
          );
        }
      }

      if (!result || !Array.isArray(result.rows)) {
        revisionStates.set(roomId, { status: "uncertain" });
        throw makeStoreError(`Malformed query result persisting room "${roomId}"`, "STORAGE_ERROR");
      }

      if (result.rows.length === 0) {
        revisionStates.set(roomId, { status: "uncertain" });
        throw makeStoreError(
          expectedRev === 0n
            ? `Storage conflict: room "${roomId}" already exists in PostgreSQL`
            : `Storage conflict: stale revision ${expectedRev.toString()} for room "${roomId}"`,
          "STORAGE_CONFLICT"
        );
      }

      const row = result.rows[0];
      const nextRevision = parseRevisionBigInt(row?.revision, { allowZero: false });
      if (nextRevision !== expectedRev + 1n) {
        revisionStates.set(roomId, { status: "uncertain" });
        throw makeStoreError(
          `Unexpected PostgreSQL revision transition (${expectedRev.toString()} -> ${nextRevision.toString()}) for room "${roomId}"`,
          "CORRUPTED_ROOM_DATA"
        );
      }

      revisionStates.set(roomId, { status: "loaded", revision: nextRevision });

      return {
        schemaVersion: POSTGRES_ROOM_STORAGE_SCHEMA_VERSION,
        roomId,
        updatedAt: parseUpdatedAtMs(row, now),
        revision: nextRevision.toString(),
        snapshot: validatedSnapshot
      };
    });
  }

  /**
   * Verifies basic PostgreSQL pool connectivity with a bounded timeout.
   * @param {{ timeoutMs?: number }} [healthOptions]
   * @returns {Promise<{ ok: true }>}
   */
  async function checkHealth(healthOptions = {}) {
    assertOpen();
    const timeoutMs =
      healthOptions?.timeoutMs !== undefined
        ? parsePositiveIntOption(healthOptions.timeoutMs, healthCheckTimeoutMillis, "timeoutMs")
        : healthCheckTimeoutMillis;

    let timer = null;
    try {
      const result = await Promise.race([
        pool.query("SELECT 1 AS ok"),
        new Promise((_, reject) => {
          timer = setTimeout(() => {
            reject(makeStoreError(`PostgreSQL health check timed out after ${timeoutMs}ms`, "STORAGE_ERROR"));
          }, timeoutMs);
          if (typeof timer.unref === "function") timer.unref();
        })
      ]);
      if (!result || !Array.isArray(result.rows) || result.rows.length === 0) {
        throw makeStoreError("PostgreSQL health check returned empty result", "STORAGE_ERROR");
      }
      return { ok: true };
    } catch (err) {
      if (err && (err.code === "STORAGE_ERROR" || err.code === "STORE_CLOSED")) {
        throw err;
      }
      throw makeStoreError(`PostgreSQL health check failed: ${err.message}`, "STORAGE_ERROR", err);
    } finally {
      if (timer !== null) {
        clearTimeout(timer);
      }
    }
  }

  /**
   * Closes the adapter cleanly, waiting for in-flight serialized room operations
   * and ending internally owned pools without closing externally injected pools.
   * @returns {Promise<void>}
   */
  async function close() {
    if (closePromise) {
      return closePromise;
    }
    closed = true;
    closePromise = (async () => {
      if (roomQueues.size > 0) {
        await Promise.allSettled(Array.from(roomQueues.values()));
      }
      revisionStates.clear();
      if (ownsPool && typeof pool.end === "function") {
        await pool.end();
      }
    })();
    return closePromise;
  }

  return {
    ownsPool,
    loadRoom,
    saveRoom,
    checkHealth,
    close
  };
}
