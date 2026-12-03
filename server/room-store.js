/**
 * WEAVER — Durable Server-Side Room Storage
 *
 * Persists per-room RGADocument v1 structural snapshots atomically on disk.
 * Uses SHA-256 hashed filenames (preventing path traversal and Windows
 * case-collision issues), atomic temp-file + fsync + rename writes, and
 * strict RGADocument invariant validation on both save and load.
 */

import fs from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import { RGADocument } from "../core/rga.js";

export const ROOM_STORAGE_SCHEMA_VERSION = 1;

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
    roomId.length <= 128 &&
    !/[\r\n]/.test(roomId)
  );
}

/**
 * Validates and defensively clones an RGADocument v1 snapshot using core invariants.
 * @param {any} snapshot
 */
export function validateAndCloneRoomSnapshot(snapshot) {
  const validator = new RGADocument("_room-storage-validator");
  validator.importSnapshot(snapshot);
  return validator.exportSnapshot();
}

/**
 * Deterministically maps a roomId to a filesystem-safe filename via SHA-256.
 * @param {string} roomId
 * @returns {string}
 */
export function getRoomStorageFileName(roomId) {
  if (!isValidRoomId(roomId)) {
    throw makeStoreError("Invalid roomId", "INVALID_ROOM");
  }
  const digest = crypto.createHash("sha256").update(roomId, "utf8").digest("hex");
  return `${digest}.json`;
}

/**
 * Creates an atomic file-backed durable room snapshot store.
 *
 * @param {{
 *   dir: string,
 *   now?: () => number,
 *   fsImpl?: typeof fs
 * }} options
 */
export function createFileRoomStore(options) {
  if (!options || typeof options !== "object" || typeof options.dir !== "string" || options.dir.trim().length === 0) {
    throw new TypeError("createFileRoomStore requires a non-empty options.dir path");
  }

  const storageDir = path.resolve(options.dir);
  const now = typeof options.now === "function" ? options.now : () => Date.now();
  const fsImpl = options.fsImpl ?? fs;

  let writeSeq = 0;
  let dirReadyPromise = null;

  async function ensureDir() {
    if (!dirReadyPromise) {
      dirReadyPromise = fsImpl.mkdir(storageDir, { recursive: true }).catch((err) => {
        dirReadyPromise = null;
        throw err;
      });
    }
    return dirReadyPromise;
  }

  function getFilePath(roomId) {
    return path.join(storageDir, getRoomStorageFileName(roomId));
  }

  /**
   * Loads and validates persisted room state from disk, or returns null if absent.
   * Rejects explicitly on corrupted JSON, schema mismatch, mismatched roomId,
   * or RGA invariant failure without overwriting the corrupted file.
   *
   * @param {string} roomId
   * @returns {Promise<{ roomId: string, updatedAt: number, schemaVersion: number, snapshot: any } | null>}
   */
  async function loadRoom(roomId) {
    const filePath = getFilePath(roomId);
    let rawText;
    try {
      rawText = await fsImpl.readFile(filePath, "utf8");
    } catch (err) {
      if (err && err.code === "ENOENT") {
        return null;
      }
      throw makeStoreError(`Failed to read persisted room "${roomId}": ${err.message}`, "STORAGE_ERROR", err);
    }

    let parsed;
    try {
      parsed = JSON.parse(rawText);
    } catch (err) {
      throw makeStoreError(`Corrupted JSON in persisted room "${roomId}"`, "CORRUPTED_ROOM_DATA", err);
    }

    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw makeStoreError(`Malformed persisted room record for "${roomId}"`, "CORRUPTED_ROOM_DATA");
    }
    if (parsed.schemaVersion !== ROOM_STORAGE_SCHEMA_VERSION) {
      throw makeStoreError(
        `Unsupported room storage schemaVersion: ${String(parsed.schemaVersion)}`,
        "CORRUPTED_ROOM_DATA"
      );
    }
    if (parsed.roomId !== roomId) {
      throw makeStoreError(
        `Persisted roomId "${String(parsed.roomId)}" does not match expected "${roomId}"`,
        "CORRUPTED_ROOM_DATA"
      );
    }
    if (typeof parsed.updatedAt !== "number" || !Number.isFinite(parsed.updatedAt)) {
      throw makeStoreError(`Malformed updatedAt in persisted room "${roomId}"`, "CORRUPTED_ROOM_DATA");
    }

    let validatedSnapshot;
    try {
      validatedSnapshot = validateAndCloneRoomSnapshot(parsed.snapshot);
    } catch (err) {
      throw makeStoreError(
        `Invalid CRDT snapshot in persisted room "${roomId}": ${err.message}`,
        "CORRUPTED_ROOM_DATA",
        err
      );
    }

    return {
      roomId: parsed.roomId,
      updatedAt: parsed.updatedAt,
      schemaVersion: ROOM_STORAGE_SCHEMA_VERSION,
      snapshot: validatedSnapshot
    };
  }

  /**
   * Atomically persists a validated room snapshot using temp-file + fsync + rename.
   * An interrupted or failing write leaves any previously valid room file intact.
   *
   * @param {string} roomId
   * @param {any} snapshot
   * @returns {Promise<{ roomId: string, updatedAt: number, schemaVersion: number, snapshot: any }>}
   */
  async function saveRoom(roomId, snapshot) {
    if (!isValidRoomId(roomId)) {
      throw makeStoreError("Invalid roomId", "INVALID_ROOM");
    }

    const validatedSnapshot = validateAndCloneRoomSnapshot(snapshot);
    const record = {
      schemaVersion: ROOM_STORAGE_SCHEMA_VERSION,
      roomId,
      updatedAt: now(),
      snapshot: validatedSnapshot
    };
    const serialized = JSON.stringify(record);
    const filePath = getFilePath(roomId);

    writeSeq += 1;
    const tmpPath = `${filePath}.${process.pid}.${writeSeq}.tmp`;

    await ensureDir();

    let handle = null;
    try {
      handle = await fsImpl.open(tmpPath, "w");
      await handle.writeFile(serialized, "utf8");
      await handle.sync();
      await handle.close();
      handle = null;

      await fsImpl.rename(tmpPath, filePath);
      return record;
    } catch (err) {
      if (handle) {
        try {
          await handle.close();
        } catch {
          // ignore close failure
        }
      }
      try {
        await fsImpl.unlink(tmpPath);
      } catch {
        // ignore cleanup failure
      }
      throw makeStoreError(`Failed to persist room "${roomId}": ${err.message}`, "STORAGE_ERROR", err);
    }
  }

  return {
    dir: storageDir,
    loadRoom,
    saveRoom
  };
}
