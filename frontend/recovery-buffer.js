/**
 * WEAVER — Emergency Synchronous Draft Recovery Buffer
 *
 * Captures pending uncommitted edits synchronously during browser unload
 * (`beforeunload` / `pagehide` / `visibilitychange`) when asynchronous IndexedDB
 * flushes may not finish before page teardown. Recovery entries are scoped to a
 * single `docId`, validated strictly on read, never used to resurrect deleted
 * documents or overwrite newer confirmed IndexedDB records, and cleared only
 * after a corresponding IndexedDB write succeeds.
 */

import {
  isValidDocumentRoomId,
  normalizeDocumentTitle,
  validateAndCloneSnapshot
} from "./document-store.js";
import { validateAndNormalizeReplicationState } from "../replication/replica.js";

export const SYNC_RECOVERY_KEY_PREFIX = "sync:recovery:v1:";
export const RECOVERY_SCHEMA_VERSION = 1;

function getDefaultStorage() {
  try {
    return typeof globalThis !== "undefined" && globalThis.localStorage
      ? globalThis.localStorage
      : null;
  } catch {
    return null;
  }
}

function makeRecoveryKey(docId) {
  return `${SYNC_RECOVERY_KEY_PREFIX}${docId}`;
}

/**
 * Validates and normalizes a parsed emergency recovery payload.
 * Returns `null` if invalid or mismatched with `expectedDocId`.
 * @param {any} raw
 * @param {string} [expectedDocId]
 */
export function validateRecoveryEntry(raw, expectedDocId = null) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return null;
  }
  if (raw.schemaVersion !== RECOVERY_SCHEMA_VERSION) {
    return null;
  }
  if (typeof raw.docId !== "string" || raw.docId.trim().length === 0) {
    return null;
  }
  if (expectedDocId !== null && raw.docId !== expectedDocId) {
    return null;
  }
  if (!isValidDocumentRoomId(raw.roomId)) {
    return null;
  }
  if (typeof raw.baseUpdatedAt !== "number" || !Number.isFinite(raw.baseUpdatedAt)) {
    return null;
  }
  if (typeof raw.capturedAt !== "number" || !Number.isFinite(raw.capturedAt)) {
    return null;
  }

  const dirtyContent = Boolean(raw.dirtyContent);
  const dirtyMetadata = Boolean(raw.dirtyMetadata);
  if (!dirtyContent && !dirtyMetadata) {
    return null;
  }

  let validatedSnapshot = null;
  if (dirtyContent) {
    try {
      validatedSnapshot = validateAndCloneSnapshot(raw.snapshot).snapshot;
    } catch {
      return null;
    }
  } else if (raw.snapshot !== null && raw.snapshot !== undefined) {
    try {
      validatedSnapshot = validateAndCloneSnapshot(raw.snapshot).snapshot;
    } catch {
      return null;
    }
  }

  let validatedReplication = null;
  if (raw.replication !== undefined && raw.replication !== null) {
    try {
      validatedReplication = validateAndNormalizeReplicationState(
        raw.replication,
        validatedSnapshot
      );
    } catch {
      return null;
    }
  }

  return {
    schemaVersion: RECOVERY_SCHEMA_VERSION,
    docId: raw.docId,
    title: normalizeDocumentTitle(raw.title),
    roomId: raw.roomId,
    baseUpdatedAt: raw.baseUpdatedAt,
    capturedAt: raw.capturedAt,
    dirtyContent,
    dirtyMetadata,
    snapshot: validatedSnapshot,
    replication: validatedReplication
  };
}

/**
 * Creates a safe synchronous recovery buffer over `localStorage` (or injected mock).
 * Never throws on storage quota, access denial, or serialization failures.
 *
 * @param {{ storage?: Storage | null, now?: () => number }} [options]
 */
export function createRecoveryBuffer(options = {}) {
  const hasExplicitStorage = Object.prototype.hasOwnProperty.call(options, "storage");
  const now = typeof options.now === "function" ? options.now : () => Date.now();

  function resolveStorage() {
    if (hasExplicitStorage) {
      return options.storage ?? null;
    }
    return getDefaultStorage();
  }

  function save(entry) {
    const storage = resolveStorage();
    if (!storage) {
      return { ok: false, error: new Error("Recovery storage unavailable") };
    }

    const candidate = {
      schemaVersion: RECOVERY_SCHEMA_VERSION,
      docId: entry?.docId,
      title: entry?.title,
      roomId: entry?.roomId,
      baseUpdatedAt: entry?.baseUpdatedAt,
      capturedAt: typeof entry?.capturedAt === "number" ? entry.capturedAt : now(),
      dirtyContent: Boolean(entry?.dirtyContent),
      dirtyMetadata: Boolean(entry?.dirtyMetadata),
      snapshot: entry?.dirtyContent ? entry?.snapshot : null,
      replication: entry?.dirtyContent ? entry?.replication ?? null : null
    };

    const validated = validateRecoveryEntry(candidate);
    if (!validated) {
      return { ok: false, error: new Error("Invalid emergency recovery payload") };
    }

    let serialized;
    try {
      serialized = JSON.stringify(validated);
    } catch (err) {
      return { ok: false, error: err instanceof Error ? err : new Error(String(err)) };
    }

    try {
      storage.setItem(makeRecoveryKey(validated.docId), serialized);
      return { ok: true, entry: validated };
    } catch (err) {
      return { ok: false, error: err instanceof Error ? err : new Error(String(err)) };
    }
  }

  function get(docId) {
    if (typeof docId !== "string" || docId.trim().length === 0) {
      return null;
    }
    const storage = resolveStorage();
    if (!storage) {
      return null;
    }
    try {
      const raw = storage.getItem(makeRecoveryKey(docId));
      if (typeof raw !== "string" || raw.length === 0) {
        return null;
      }
      const parsed = JSON.parse(raw);
      return validateRecoveryEntry(parsed, docId);
    } catch {
      return null;
    }
  }

  function clear(docId) {
    if (typeof docId !== "string" || docId.trim().length === 0) {
      return false;
    }
    const storage = resolveStorage();
    if (!storage) {
      return false;
    }
    try {
      storage.removeItem(makeRecoveryKey(docId));
      return true;
    } catch {
      return false;
    }
  }

  function listAllWithStatus() {
    const storage = resolveStorage();
    if (!storage || typeof storage.length !== "number" || typeof storage.key !== "function") {
      return { entries: [], corruptEntries: [] };
    }

    const keys = [];
    try {
      for (let i = 0; i < storage.length; i += 1) {
        const key = storage.key(i);
        if (typeof key === "string" && key.startsWith(SYNC_RECOVERY_KEY_PREFIX)) {
          keys.push(key);
        }
      }
    } catch (err) {
      return {
        entries: [],
        corruptEntries: [{ key: null, docId: null, error: err?.message || "Failed to enumerate recovery keys" }]
      };
    }

    const entries = [];
    const corruptEntries = [];
    for (const key of keys) {
      const expectedDocId = key.slice(SYNC_RECOVERY_KEY_PREFIX.length);
      if (!expectedDocId) {
        corruptEntries.push({
          key,
          docId: null,
          error: "Malformed recovery key without document ID"
        });
        continue;
      }
      let validated = null;
      let parseError = null;
      try {
        const raw = storage.getItem(key);
        if (typeof raw === "string" && raw.length > 0) {
          validated = validateRecoveryEntry(JSON.parse(raw), expectedDocId);
        }
      } catch (err) {
        validated = null;
        parseError = err?.message || "Invalid JSON in recovery entry";
      }
      if (validated) {
        entries.push(validated);
      } else {
        corruptEntries.push({
          key,
          docId: expectedDocId,
          error: parseError || "Malformed recovery entry payload"
        });
      }
    }

    return { entries, corruptEntries };
  }

  function listAll() {
    return listAllWithStatus().entries;
  }

  return {
    save,
    get,
    clear,
    listAll,
    listAllWithStatus
  };
}

/**
 * Applies any valid uncommitted recovery entries onto confirmed IndexedDB records
 * at startup. Never resurrects deleted documents, never overwrites newer
 * confirmed IndexedDB records, and clears a recovery entry only after its
 * corresponding IndexedDB write succeeds (or if the entry is stale/orphaned).
 *
 * @param {{
 *   documentStore: {
 *     listDocuments: () => Promise<any[]>,
 *     updateContent: (id: string, payload: any) => Promise<any>,
 *     updateMetadata: (id: string, patch: any) => Promise<any>
 *   },
 *   recoveryBuffer: ReturnType<typeof createRecoveryBuffer>
 * }} options
 * @returns {Promise<{ recoveredIds: string[], discardedIds: string[], failedIds: string[] }>}
 */
export async function recoverPendingDrafts({ documentStore, recoveryBuffer }) {
  const result = {
    recoveredIds: [],
    discardedIds: [],
    failedIds: [],
    corruptEntries: [],
    corruptStoreDocIds: []
  };

  if (!documentStore || !recoveryBuffer) {
    return result;
  }

  const listed =
    typeof recoveryBuffer.listAllWithStatus === "function"
      ? recoveryBuffer.listAllWithStatus()
      : { entries: recoveryBuffer.listAll(), corruptEntries: [] };
  const entries = Array.isArray(listed?.entries) ? listed.entries : [];
  result.corruptEntries = Array.isArray(listed?.corruptEntries) ? listed.corruptEntries : [];

  let docs = [];
  let corruptRecords = [];
  if (typeof documentStore.listDocumentsSafe === "function") {
    const safeResult = await documentStore.listDocumentsSafe();
    docs = Array.isArray(safeResult?.documents) ? safeResult.documents : [];
    corruptRecords = Array.isArray(safeResult?.corruptRecords) ? safeResult.corruptRecords : [];
  } else if (entries.length > 0) {
    docs = await documentStore.listDocuments();
  }
  result.corruptStoreDocIds = corruptRecords
    .map((record) => record?.id)
    .filter((id) => typeof id === "string" && id.length > 0);

  if (entries.length === 0) {
    return result;
  }

  const corruptDocIds = new Set(result.corruptStoreDocIds);
  const docsById = new Map(docs.map((doc) => [doc.id, doc]));

  for (const entry of entries) {
    if (corruptDocIds.has(entry.docId)) {
      // Do not clear the recovery entry when its IndexedDB record is corrupted.
      result.failedIds.push(entry.docId);
      continue;
    }

    const confirmed = docsById.get(entry.docId);
    if (!confirmed) {
      // Document was deleted or never confirmed in IndexedDB: never resurrect it.
      recoveryBuffer.clear(entry.docId);
      result.discardedIds.push(entry.docId);
      continue;
    }

    if (confirmed.updatedAt > entry.baseUpdatedAt) {
      // IndexedDB already has a strictly newer confirmed save: discard stale recovery.
      recoveryBuffer.clear(entry.docId);
      result.discardedIds.push(entry.docId);
      continue;
    }

    try {
      if (entry.dirtyContent) {
        await documentStore.updateContent(confirmed.id, {
          snapshot: entry.snapshot,
          ...(entry.replication !== null && entry.replication !== undefined
            ? { replication: entry.replication }
            : {}),
          title: entry.dirtyMetadata ? entry.title : confirmed.title,
          roomId: entry.roomId || confirmed.roomId
        });
      } else {
        await documentStore.updateMetadata(confirmed.id, {
          title: entry.title,
          roomId: entry.roomId || confirmed.roomId
        });
      }
      recoveryBuffer.clear(entry.docId);
      result.recoveredIds.push(entry.docId);
    } catch {
      // Preserve the recovery entry on write failure so the draft is not silently lost.
      result.failedIds.push(entry.docId);
    }
  }

  return result;
}
