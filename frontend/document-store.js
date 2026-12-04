/**
 * WEAVER — IndexedDB Document Persistence Store
 *
 * Manages local browser persistence of Weaver documents and their complete
 * RGA CRDT snapshots. Documents are identified by an immutable UUID `id` and
 * mapped explicitly to an independent collaboration `roomId`.
 */

import { RGADocument } from "../core/rga.js";
import { validateAndNormalizeReplicationState } from "../replication/replica.js";

export const DEFAULT_DB_NAME = "sync-documents";
export const DEFAULT_DB_VERSION = 1;
export const DOCUMENTS_STORE_NAME = "documents";
export const UPDATED_AT_INDEX = "by_updatedAt";
export const DOCUMENT_SCHEMA_VERSION = 1;
export const DEFAULT_DOCUMENT_TITLE = "Untitled document";
export const MAX_TITLE_LENGTH = 200;

let fallbackIdSeq = 0;

function randomHex(length) {
  if (typeof globalThis.crypto?.getRandomValues === "function") {
    const bytes = new Uint8Array(Math.ceil(length / 2));
    globalThis.crypto.getRandomValues(bytes);
    return Array.from(bytes, (b) => b.toString(16).padStart(2, "0"))
      .join("")
      .slice(0, length);
  }
  if (typeof globalThis.crypto?.randomUUID === "function") {
    let out = "";
    while (out.length < length) {
      out += globalThis.crypto.randomUUID().replace(/-/g, "");
    }
    return out.slice(0, length);
  }
  fallbackIdSeq += 1;
  const raw = `${Date.now().toString(16)}${fallbackIdSeq.toString(16)}${Math.random().toString(16).slice(2)}`;
  return raw.padEnd(length, "0").slice(0, length);
}

/**
 * Generates an immutable unique document identifier (never derived from title).
 * @returns {string}
 */
export function generateDocumentId() {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  fallbackIdSeq += 1;
  return `doc-${Date.now().toString(36)}-${fallbackIdSeq}-${randomHex(8)}`;
}

/**
 * Generates a unique collaboration room identifier using 16 cryptographically
 * random bytes (128 random bits) from `crypto.getRandomValues()`, encoded as
 * `room-<32 lowercase hex chars>`, preserving compatibility with existing
 * locally stored rooms and the relay server.
 *
 * @returns {string}
 */
export function generateDocumentRoomId() {
  if (typeof globalThis.crypto?.getRandomValues === "function") {
    const bytes = new Uint8Array(16);
    globalThis.crypto.getRandomValues(bytes);
    const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    return `room-${hex}`;
  }
  return `room-${randomHex(32)}`;
}

/**
 * Normalizes a document title safely, preserving `Untitled document` for blank/invalid inputs.
 * @param {any} rawTitle
 * @returns {string}
 */
export function normalizeDocumentTitle(rawTitle) {
  if (typeof rawTitle !== "string") {
    return DEFAULT_DOCUMENT_TITLE;
  }
  const cleaned = rawTitle.replace(/[\r\n\t]+/g, " ").trim().slice(0, MAX_TITLE_LENGTH).trim();
  return cleaned.length > 0 ? cleaned : DEFAULT_DOCUMENT_TITLE;
}

/**
 * Validates a roomId against the Weaver relay contract.
 * @param {any} roomId
 * @returns {boolean}
 */
export function isValidDocumentRoomId(roomId) {
  return (
    typeof roomId === "string" &&
    roomId.trim().length > 0 &&
    roomId.length <= 128 &&
    !/[\r\n]/.test(roomId)
  );
}

/**
 * Returns an empty RGADocument v1 snapshot.
 * @returns {{ version: 1, counter: number, nodes: any[], pendingDeletions: string[], pendingOperations: any[] }}
 */
export function createEmptySnapshot() {
  return {
    version: 1,
    counter: 0,
    nodes: [],
    pendingDeletions: [],
    pendingOperations: []
  };
}

/**
 * Defensively clones and validates a structural CRDT snapshot against RGADocument invariants.
 * @param {any} snapshot
 * @returns {{ snapshot: any, text: string, charCount: number }}
 */
export function validateAndCloneSnapshot(snapshot) {
  const validator = new RGADocument("_schema-validator");
  validator.importSnapshot(snapshot);
  const cloned = validator.exportSnapshot();
  const text = validator.getText();
  return {
    snapshot: cloned,
    text,
    charCount: Array.from(text).length
  };
}

function makeError(message, code, cause) {
  const err = new Error(message);
  err.code = code;
  if (cause !== undefined) {
    err.cause = cause;
  }
  return err;
}

function validateOptionalReplication(rawReplication, snapshot) {
  if (rawReplication === undefined || rawReplication === null) {
    return null;
  }
  return validateAndNormalizeReplicationState(rawReplication, snapshot);
}

function normalizeStoreRecord(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw makeError("Malformed document record: expected an object", "INVALID_DOCUMENT_RECORD");
  }
  if (raw.schemaVersion !== DOCUMENT_SCHEMA_VERSION) {
    throw makeError(
      `Unsupported document schemaVersion: ${String(raw.schemaVersion)}`,
      "UNSUPPORTED_SCHEMA_VERSION"
    );
  }
  if (typeof raw.id !== "string" || raw.id.trim().length === 0) {
    throw makeError("Malformed document record: invalid id", "INVALID_DOCUMENT_RECORD");
  }
  if (!isValidDocumentRoomId(raw.roomId)) {
    throw makeError("Malformed document record: invalid roomId", "INVALID_DOCUMENT_RECORD");
  }
  if (typeof raw.createdAt !== "number" || !Number.isFinite(raw.createdAt)) {
    throw makeError("Malformed document record: invalid createdAt", "INVALID_DOCUMENT_RECORD");
  }
  if (typeof raw.updatedAt !== "number" || !Number.isFinite(raw.updatedAt)) {
    throw makeError("Malformed document record: invalid updatedAt", "INVALID_DOCUMENT_RECORD");
  }

  const { snapshot, charCount } = validateAndCloneSnapshot(raw.snapshot);
  const replication = validateOptionalReplication(raw.replication, snapshot);
  return {
    id: raw.id,
    title: normalizeDocumentTitle(raw.title),
    createdAt: raw.createdAt,
    updatedAt: raw.updatedAt,
    roomId: raw.roomId,
    schemaVersion: DOCUMENT_SCHEMA_VERSION,
    snapshot,
    replication,
    charCount
  };
}

function wrapRequest(request, fallbackMessage) {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => {
      reject(makeError(request.error?.message || fallbackMessage, "STORAGE_ERROR", request.error));
    };
  });
}

function wrapTransaction(tx, fallbackMessage) {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => {
      reject(makeError(tx.error?.message || fallbackMessage, "STORAGE_ERROR", tx.error));
    };
    tx.onerror = () => {
      reject(makeError(tx.error?.message || fallbackMessage, "STORAGE_ERROR", tx.error));
    };
  });
}

/**
 * Creates a document persistence repository backed by IndexedDB.
 *
 * @param {{
 *   dbName?: string,
 *   dbVersion?: number,
 *   indexedDB?: IDBFactory,
 *   now?: () => number
 * }} [options]
 */
export function createDocumentStore(options = {}) {
  const dbName = options.dbName ?? DEFAULT_DB_NAME;
  const dbVersion = options.dbVersion ?? DEFAULT_DB_VERSION;
  const indexedDBImpl = options.indexedDB ?? globalThis.indexedDB;
  const now = typeof options.now === "function" ? options.now : () => Date.now();
  const onWriteStateChange =
    typeof options.onWriteStateChange === "function" ? options.onWriteStateChange : null;

  let db = null;
  let openPromise = null;
  let closed = false;
  const inFlightWrites = new Set();
  const docWriteQueues = new Map();

  function enqueueDocWrite(docId, taskFn) {
    const key = typeof docId === "string" && docId.length > 0 ? docId : "__global__";
    const prev = docWriteQueues.get(key) ?? Promise.resolve();
    const next = prev.then(() => taskFn(), () => taskFn());
    const cleanup = () => {
      if (docWriteQueues.get(key) === settled) {
        docWriteQueues.delete(key);
      }
    };
    const settled = next.then(cleanup, cleanup);
    docWriteQueues.set(key, settled);
    return trackWrite(next);
  }

  function trackWrite(promise) {
    const hadNone = inFlightWrites.size === 0;
    inFlightWrites.add(promise);
    if (hadNone) {
      onWriteStateChange?.(inFlightWrites.size);
    }
    const finalize = () => {
      const removed = inFlightWrites.delete(promise);
      if (removed && inFlightWrites.size === 0) {
        onWriteStateChange?.(0);
      }
    };
    promise.then(finalize, finalize);
    return promise;
  }

  function hasInFlightWrites() {
    return inFlightWrites.size > 0;
  }

  async function waitForIdle() {
    while (inFlightWrites.size > 0) {
      await Promise.allSettled(Array.from(inFlightWrites));
    }
  }

  async function open() {
    if (closed) {
      throw makeError("Document store has been closed", "STORE_CLOSED");
    }
    if (db) {
      return db;
    }
    if (openPromise) {
      return openPromise;
    }
    if (!indexedDBImpl || typeof indexedDBImpl.open !== "function") {
      throw makeError("IndexedDB is unavailable in this environment", "INDEXEDDB_UNAVAILABLE");
    }

    openPromise = new Promise((resolve, reject) => {
      let request;
      try {
        request = indexedDBImpl.open(dbName, dbVersion);
      } catch (err) {
        openPromise = null;
        reject(makeError(err?.message || "Failed to open IndexedDB", "STORAGE_ERROR", err));
        return;
      }

      request.onupgradeneeded = () => {
        const upgradeDb = request.result;
        let objectStore;
        if (!upgradeDb.objectStoreNames.contains(DOCUMENTS_STORE_NAME)) {
          objectStore = upgradeDb.createObjectStore(DOCUMENTS_STORE_NAME, { keyPath: "id" });
        } else {
          objectStore = request.transaction.objectStore(DOCUMENTS_STORE_NAME);
        }
        if (!objectStore.indexNames.contains(UPDATED_AT_INDEX)) {
          objectStore.createIndex(UPDATED_AT_INDEX, "updatedAt", { unique: false });
        }
      };

      request.onblocked = () => {
        openPromise = null;
        reject(makeError("IndexedDB open request is blocked", "STORAGE_BLOCKED"));
      };

      request.onerror = () => {
        openPromise = null;
        reject(
          makeError(request.error?.message || "Failed to open IndexedDB database", "STORAGE_ERROR", request.error)
        );
      };

      request.onsuccess = () => {
        const openedDb = request.result;
        openedDb.onversionchange = () => {
          openedDb.close();
          if (db === openedDb) {
            db = null;
            openPromise = null;
          }
        };
        if (closed) {
          openedDb.close();
          openPromise = null;
          reject(makeError("Document store was closed before opening finished", "STORE_CLOSED"));
          return;
        }
        db = openedDb;
        openPromise = null;
        resolve(openedDb);
      };
    });

    return openPromise;
  }

  /**
   * Creates and persists a new document record before resolving.
   * @param {{ id?: string, roomId?: string, title?: string, snapshot?: any }} [initial]
   */
  async function createDocument(initial = {}) {
    return trackWrite((async () => {
      const database = await open();
      const id = initial.id !== undefined ? initial.id : generateDocumentId();
      if (typeof id !== "string" || id.trim().length === 0) {
        throw makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID");
      }

      const roomId = initial.roomId !== undefined ? initial.roomId : generateDocumentRoomId();
      if (!isValidDocumentRoomId(roomId)) {
        throw makeError("Invalid collaboration roomId", "INVALID_ROOM_ID");
      }

      const timestamp = now();
      const rawSnapshot = initial.snapshot !== undefined ? initial.snapshot : createEmptySnapshot();
      const { snapshot, charCount } = validateAndCloneSnapshot(rawSnapshot);
      const replication = validateOptionalReplication(initial.replication, snapshot);

      const record = {
        id,
        title: normalizeDocumentTitle(initial.title),
        createdAt: timestamp,
        updatedAt: timestamp,
        roomId,
        schemaVersion: DOCUMENT_SCHEMA_VERSION,
        snapshot,
        replication,
        charCount
      };

      const tx = database.transaction([DOCUMENTS_STORE_NAME], "readwrite");
      const txDone = wrapTransaction(tx, "Failed to persist new document");
      txDone.catch(() => {});
      const store = tx.objectStore(DOCUMENTS_STORE_NAME);

      await wrapRequest(store.add(record), "Failed to add document record");
      await txDone;

      return normalizeStoreRecord(record);
    })());
  }

  /**
   * Retrieves a document record by ID, or null if it does not exist.
   * @param {string} id
   */
  async function getDocument(id) {
    if (typeof id !== "string" || id.trim().length === 0) {
      throw makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID");
    }
    const database = await open();
    const tx = database.transaction([DOCUMENTS_STORE_NAME], "readonly");
    const store = tx.objectStore(DOCUMENTS_STORE_NAME);
    const raw = await wrapRequest(store.get(id), `Failed to read document "${id}"`);
    if (raw === undefined || raw === null) {
      return null;
    }
    return normalizeStoreRecord(raw);
  }

  /**
   * Lists all persisted documents ordered by most recently modified (`updatedAt` descending).
   * Strict: rejects if any record fails validation.
   */
  async function listDocuments() {
    const database = await open();
    const tx = database.transaction([DOCUMENTS_STORE_NAME], "readonly");
    const store = tx.objectStore(DOCUMENTS_STORE_NAME);
    const rawItems = await wrapRequest(store.getAll(), "Failed to list documents");
    const docs = rawItems.map(normalizeStoreRecord);
    docs.sort((a, b) => {
      if (b.updatedAt !== a.updatedAt) return b.updatedAt - a.updatedAt;
      if (b.createdAt !== a.createdAt) return b.createdAt - a.createdAt;
      return a.id.localeCompare(b.id);
    });
    return docs;
  }

  /**
   * Lists persisted documents with per-record error isolation so one corrupted record
   * does not prevent healthy documents from loading or recovering. Preserves corrupt
   * IndexedDB records untouched.
   *
   * @returns {Promise<{
   *   documents: any[],
   *   corruptRecords: Array<{ id: string | null, title: string | null, error: Error, code: string }>
   * }>}
   */
  async function listDocumentsSafe() {
    const database = await open();
    const tx = database.transaction([DOCUMENTS_STORE_NAME], "readonly");
    const store = tx.objectStore(DOCUMENTS_STORE_NAME);
    const rawItems = await wrapRequest(store.getAll(), "Failed to list documents");

    const documents = [];
    const corruptRecords = [];
    for (const raw of rawItems) {
      try {
        documents.push(normalizeStoreRecord(raw));
      } catch (err) {
        const error = err instanceof Error ? err : new Error(String(err));
        corruptRecords.push({
          id: typeof raw?.id === "string" ? raw.id : null,
          title: typeof raw?.title === "string" ? raw.title : null,
          error,
          code: typeof error.code === "string" ? error.code : "CORRUPTED_RECOVERY_STATE"
        });
      }
    }

    documents.sort((a, b) => {
      if (b.updatedAt !== a.updatedAt) return b.updatedAt - a.updatedAt;
      if (b.createdAt !== a.createdAt) return b.createdAt - a.createdAt;
      return a.id.localeCompare(b.id);
    });

    return { documents, corruptRecords };
  }

  /**
   * Updates document metadata (`title` and/or `roomId`) atomically and updates `updatedAt`.
   * Serialized per document ID.
   * @param {string} id
   * @param {{ title?: string, roomId?: string, updatedAt?: number }} patch
   */
  async function updateMetadata(id, patch = {}) {
    if (typeof id !== "string" || id.trim().length === 0) {
      return trackWrite(Promise.reject(makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID")));
    }
    return enqueueDocWrite(id, async () => {
      if (patch.roomId !== undefined && !isValidDocumentRoomId(patch.roomId)) {
        throw makeError("Invalid collaboration roomId", "INVALID_ROOM_ID");
      }

      const database = await open();
      const tx = database.transaction([DOCUMENTS_STORE_NAME], "readwrite");
      const txDone = wrapTransaction(tx, `Failed to update metadata for "${id}"`);
      txDone.catch(() => {});
      const store = tx.objectStore(DOCUMENTS_STORE_NAME);

      const existingRaw = await wrapRequest(store.get(id), `Failed to load document "${id}"`);
      if (existingRaw === undefined || existingRaw === null) {
        try {
          tx.abort();
        } catch {
          // ignore abort error
        }
        throw makeError(`Document "${id}" does not exist`, "DOCUMENT_NOT_FOUND");
      }

      const current = normalizeStoreRecord(existingRaw);
      const nextRecord = {
        ...current,
        title: patch.title !== undefined ? normalizeDocumentTitle(patch.title) : current.title,
        roomId: patch.roomId !== undefined ? patch.roomId : current.roomId,
        updatedAt:
          typeof patch.updatedAt === "number" && Number.isFinite(patch.updatedAt)
            ? patch.updatedAt
            : Math.max(now(), current.updatedAt)
      };

      await wrapRequest(store.put(nextRecord), `Failed to save metadata for "${id}"`);
      await txDone;

      return normalizeStoreRecord(nextRecord);
    });
  }

  /**
   * Updates a document's persisted CRDT state (and optional metadata) atomically.
   * @param {string} id
   * @param {{ snapshot: any, title?: string, roomId?: string, updatedAt?: number }} payload
   */
  async function updateContent(id, payload) {
    if (typeof id !== "string" || id.trim().length === 0) {
      return trackWrite(Promise.reject(makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID")));
    }
    return enqueueDocWrite(id, async () => {
      if (!payload || typeof payload !== "object") {
        throw makeError("Update payload must be an object", "INVALID_PAYLOAD");
      }
      if (payload.roomId !== undefined && !isValidDocumentRoomId(payload.roomId)) {
        throw makeError("Invalid collaboration roomId", "INVALID_ROOM_ID");
      }

      const { snapshot, charCount } = validateAndCloneSnapshot(payload.snapshot);
      const explicitReplication =
        payload.replication !== undefined
          ? validateOptionalReplication(payload.replication, snapshot)
          : undefined;

      const database = await open();
      const tx = database.transaction([DOCUMENTS_STORE_NAME], "readwrite");
      const txDone = wrapTransaction(tx, `Failed to persist content for "${id}"`);
      txDone.catch(() => {});
      const store = tx.objectStore(DOCUMENTS_STORE_NAME);

      const existingRaw = await wrapRequest(store.get(id), `Failed to load document "${id}"`);
      if (existingRaw === undefined || existingRaw === null) {
        try {
          tx.abort();
        } catch {
          // ignore abort error
        }
        throw makeError(`Document "${id}" does not exist`, "DOCUMENT_NOT_FOUND");
      }

      const current = normalizeStoreRecord(existingRaw);
      const nextReplication =
        explicitReplication !== undefined ? explicitReplication : current.replication;
      const nextRecord = {
        ...current,
        title: payload.title !== undefined ? normalizeDocumentTitle(payload.title) : current.title,
        roomId: payload.roomId !== undefined ? payload.roomId : current.roomId,
        snapshot,
        replication: nextReplication,
        charCount,
        updatedAt:
          typeof payload.updatedAt === "number" && Number.isFinite(payload.updatedAt)
            ? payload.updatedAt
            : Math.max(now(), current.updatedAt)
      };

      await wrapRequest(store.put(nextRecord), `Failed to write content for "${id}"`);
      await txDone;

      return normalizeStoreRecord(nextRecord);
    });
  }

  /**
   * Atomically updates durable replication state on an existing document record
   * while validating against the currently persisted snapshot.
   * @param {string} id
   * @param {any} replicationState
   */
  async function updateReplicationState(id, replicationState) {
    if (typeof id !== "string" || id.trim().length === 0) {
      return trackWrite(Promise.reject(makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID")));
    }
    return enqueueDocWrite(id, async () => {
      const database = await open();
      const tx = database.transaction([DOCUMENTS_STORE_NAME], "readwrite");
      const txDone = wrapTransaction(tx, `Failed to persist replication state for "${id}"`);
      txDone.catch(() => {});
      const store = tx.objectStore(DOCUMENTS_STORE_NAME);

      const existingRaw = await wrapRequest(store.get(id), `Failed to load document "${id}"`);
      if (existingRaw === undefined || existingRaw === null) {
        try {
          tx.abort();
        } catch {
          // ignore abort error
        }
        throw makeError(`Document "${id}" does not exist`, "DOCUMENT_NOT_FOUND");
      }

      const current = normalizeStoreRecord(existingRaw);
      const replication = validateOptionalReplication(replicationState, current.snapshot);
      const nextRecord = {
        ...current,
        replication,
        updatedAt: Math.max(now(), current.updatedAt)
      };

      await wrapRequest(store.put(nextRecord), `Failed to write replication state for "${id}"`);
      await txDone;

      return normalizeStoreRecord(nextRecord);
    });
  }

  /**
   * Duplicates an existing document from its visible plain text inside a fresh
   * CRDT lineage with a brand-new `id`, independent `roomId`, and no active session.
   * @param {string} sourceId
   * @param {{ title?: string }} [options]
   */
  async function duplicateDocument(sourceId, duplicateOptions = {}) {
    return trackWrite((async () => {
      if (typeof sourceId !== "string" || sourceId.trim().length === 0) {
        throw makeError("Source document id must be a non-empty string", "INVALID_DOCUMENT_ID");
      }

      const source = await getDocument(sourceId);
      if (!source) {
        throw makeError(`Document "${sourceId}" does not exist`, "DOCUMENT_NOT_FOUND");
      }

      const { text } = validateAndCloneSnapshot(source.snapshot);
      const freshAuthor = `dup-${randomHex(12)}`;
      const freshRga = new RGADocument(freshAuthor);
      if (text.length > 0) {
        freshRga.insert(0, text);
      }
      const freshSnapshot = freshRga.exportSnapshot();

      let nextTitle;
      if (typeof duplicateOptions.title === "string" && duplicateOptions.title.trim().length > 0) {
        nextTitle = normalizeDocumentTitle(duplicateOptions.title);
      } else {
        const suffix = " (copy)";
        const base = source.title || DEFAULT_DOCUMENT_TITLE;
        const truncated =
          base.length + suffix.length <= MAX_TITLE_LENGTH
            ? `${base}${suffix}`
            : `${base.slice(0, MAX_TITLE_LENGTH - suffix.length).trimEnd()}${suffix}`;
        nextTitle = normalizeDocumentTitle(truncated);
      }

      return createDocument({
        title: nextTitle,
        snapshot: freshSnapshot
      });
    })());
  }

  /**
   * Permanently deletes a persisted document by ID, failing explicitly if missing.
   * @param {string} id
   */
  async function deleteDocument(id) {
    if (typeof id !== "string" || id.trim().length === 0) {
      return trackWrite(Promise.reject(makeError("Document id must be a non-empty string", "INVALID_DOCUMENT_ID")));
    }
    return enqueueDocWrite(id, async () => {
      const database = await open();
      const tx = database.transaction([DOCUMENTS_STORE_NAME], "readwrite");
      const txDone = wrapTransaction(tx, `Failed to delete document "${id}"`);
      txDone.catch(() => {});
      const store = tx.objectStore(DOCUMENTS_STORE_NAME);

      const existingRaw = await wrapRequest(store.get(id), `Failed to inspect document "${id}"`);
      if (existingRaw === undefined || existingRaw === null) {
        try {
          tx.abort();
        } catch {
          // ignore abort error
        }
        throw makeError(`Document "${id}" does not exist`, "DOCUMENT_NOT_FOUND");
      }

      await wrapRequest(store.delete(id), `Failed to delete document "${id}"`);
      await txDone;
      return { deletedId: id };
    });
  }

  /**
   * Closes the active IndexedDB connection cleanly.
   */
  function close() {
    closed = true;
    openPromise = null;
    if (db) {
      db.close();
      db = null;
    }
  }

  /**
   * Clears a closed store flag (e.g., on BFCache `pageshow` restore) so subsequent
   * operations can safely reopen IndexedDB.
   */
  function reopen() {
    closed = false;
  }

  return {
    open,
    reopen,
    createDocument,
    getDocument,
    listDocuments,
    listDocumentsSafe,
    updateMetadata,
    updateContent,
    updateReplicationState,
    duplicateDocument,
    deleteDocument,
    hasInFlightWrites,
    waitForIdle,
    close
  };
}
