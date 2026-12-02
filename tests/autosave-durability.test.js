import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { createDocumentStore } from "../frontend/document-store.js";
import { DocumentAutosaveController } from "../frontend/autosave.js";
import {
  createRecoveryBuffer,
  recoverPendingDrafts,
  SYNC_RECOVERY_KEY_PREFIX,
  RECOVERY_SCHEMA_VERSION,
  validateRecoveryEntry
} from "../frontend/recovery-buffer.js";

function createMemoryStorage({ throwOnSet = false, throwOnGet = false } = {}) {
  const map = new Map();
  return {
    _map: map,
    get length() {
      return map.size;
    },
    key(index) {
      return Array.from(map.keys())[index] ?? null;
    },
    getItem(k) {
      if (throwOnGet) throw new Error("SecurityError: storage disabled");
      return map.has(k) ? map.get(k) : null;
    },
    setItem(k, v) {
      if (throwOnSet) throw new Error("QuotaExceededError: storage full");
      map.set(k, String(v));
    },
    removeItem(k) {
      map.delete(k);
    }
  };
}

function createMockIndexedDB({ failOnUpdate = false } = {}) {
  const databases = new Map();
  function cloneValue(val) {
    return structuredClone(val);
  }
  function makeDomStringList(names) {
    return {
      contains: (name) => names.has(name),
      get length() {
        return names.size;
      }
    };
  }
  return {
    open(dbName, version = 1) {
      const request = { result: null, error: null, transaction: null, onsuccess: null, onerror: null, onupgradeneeded: null, onblocked: null };
      queueMicrotask(() => {
        let state = databases.get(dbName);
        const isUpgrade = !state || state.version < version;
        if (!state) {
          state = { version, stores: new Map() };
          databases.set(dbName, state);
        }
        const connection = {
          closed: false,
          onversionchange: null,
          get objectStoreNames() {
            return makeDomStringList(new Set(state.stores.keys()));
          },
          createObjectStore(name, opts = {}) {
            const storeState = { keyPath: opts.keyPath ?? "id", records: new Map(), indexes: new Set() };
            state.stores.set(name, storeState);
            return {
              get indexNames() { return makeDomStringList(storeState.indexes); },
              createIndex(indexName) { storeState.indexes.add(indexName); }
            };
          },
          transaction(storeNames) {
            const names = Array.isArray(storeNames) ? storeNames : [storeNames];
            let aborted = false;
            let pendingOps = 0;
            const tx = {
              error: null, oncomplete: null, onabort: null, onerror: null,
              abort() { if (!aborted) { aborted = true; queueMicrotask(() => tx.onabort?.()); } },
              objectStore(name) {
                const storeState = state.stores.get(name);
                function runOp(fn) {
                  const opReq = { result: undefined, error: null, onsuccess: null, onerror: null };
                  pendingOps += 1;
                  queueMicrotask(() => {
                    if (aborted) return;
                    try {
                      opReq.result = fn();
                      pendingOps -= 1;
                      opReq.onsuccess?.();
                      if (pendingOps === 0 && !aborted) {
                        queueMicrotask(() => { if (!aborted) tx.oncomplete?.(); });
                      }
                    } catch (err) {
                      opReq.error = err;
                      tx.error = err;
                      aborted = true;
                      pendingOps -= 1;
                      opReq.onerror?.();
                      tx.onerror?.();
                    }
                  });
                  return opReq;
                }
                return {
                  get indexNames() { return makeDomStringList(storeState.indexes); },
                  createIndex(i) { storeState.indexes.add(i); },
                  add(rec) {
                    return runOp(() => {
                      storeState.records.set(rec[storeState.keyPath], cloneValue(rec));
                      return rec[storeState.keyPath];
                    });
                  },
                  put(rec) {
                    return runOp(() => {
                      if (failOnUpdate) throw new Error("QuotaExceededError: IDB full");
                      storeState.records.set(rec[storeState.keyPath], cloneValue(rec));
                      return rec[storeState.keyPath];
                    });
                  },
                  get(k) { return runOp(() => cloneValue(storeState.records.get(k))); },
                  getAll() { return runOp(() => Array.from(storeState.records.values()).map(cloneValue)); },
                  delete(k) { return runOp(() => { storeState.records.delete(k); }); }
                };
              }
            };
            return tx;
          },
          close() { connection.closed = true; }
        };
        request.result = connection;
        if (isUpgrade) {
          state.version = version;
          request.transaction = connection.transaction(Array.from(state.stores.keys()));
          request.onupgradeneeded?.();
          request.transaction = null;
        }
        request.onsuccess?.();
      });
      return request;
    }
  };
}

describe("Phase 7.1 — Autosave Durability & Recovery Buffer", () => {
  test("1. recovery buffer validates schema, associates docId strictly, and handles quota/corrupt JSON", () => {
    const storage = createMemoryStorage();
    const buffer = createRecoveryBuffer({ storage, now: () => 5000 });
    const rep = new ReplicaSession("site-1");
    rep.insert(0, "Draft text");

    const saved = buffer.save({
      docId: "doc-1",
      title: "My Draft",
      roomId: "room-1",
      baseUpdatedAt: 1000,
      dirtyContent: true,
      dirtyMetadata: false,
      snapshot: rep.exportSnapshot()
    });
    assert.strictEqual(saved.ok, true);
    assert.ok(buffer.get("doc-1"));
    assert.strictEqual(buffer.get("doc-2"), null);

    // Cross-doc tampering & malformed JSON are rejected safely
    storage.setItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-wrong`, storage.getItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-1`));
    assert.strictEqual(buffer.get("doc-wrong"), null);
    storage.setItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt`, "{invalid json");
    assert.strictEqual(buffer.get("doc-corrupt"), null);

    // Quota / storage errors never throw
    const quotaBuffer = createRecoveryBuffer({ storage: createMemoryStorage({ throwOnSet: true }) });
    const failedSave = quotaBuffer.save({
      docId: "doc-q",
      title: "Q",
      roomId: "room-q",
      baseUpdatedAt: 1000,
      dirtyContent: true,
      snapshot: rep.exportSnapshot()
    });
    assert.strictEqual(failedSave.ok, false);
    assert.strictEqual(validateRecoveryEntry({ schemaVersion: RECOVERY_SCHEMA_VERSION, docId: "x" }), null);

    // listAll cleans invalid entries and keeps only valid doc-1
    const list = buffer.listAll();
    assert.deepStrictEqual(list.map((e) => e.docId), ["doc-1"]);
  });

  test("2. startup recovery commits dirty draft to existing IDB record and clears buffer only after write succeeds", async () => {
    const idb = createMockIndexedDB();
    let clock = 1000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 100) });
    const storage = createMemoryStorage();
    const buffer = createRecoveryBuffer({ storage, now: () => 2000 });

    const doc1 = await store.createDocument({ title: "Original Title" });
    const rep = new ReplicaSession("site-a");
    rep.insert(0, "Recovered 20ms edit");
    buffer.save({
      docId: doc1.id,
      title: "Updated Offline Title",
      roomId: doc1.roomId,
      baseUpdatedAt: doc1.updatedAt,
      dirtyContent: true,
      dirtyMetadata: true,
      snapshot: rep.exportSnapshot()
    });

    const outcome = await recoverPendingDrafts({ documentStore: store, recoveryBuffer: buffer });
    assert.deepStrictEqual(outcome.recoveredIds, [doc1.id]);
    assert.strictEqual(buffer.get(doc1.id), null);

    const reloaded = await store.getDocument(doc1.id);
    const reader = new ReplicaSession("reader");
    reader.importSnapshot(reloaded.snapshot);
    assert.strictEqual(reloaded.title, "Updated Offline Title");
    assert.strictEqual(reader.getText(), "Recovered 20ms edit");
    store.close();
  });

  test("3. startup recovery NEVER overwrites newer confirmed IndexedDB data and NEVER resurrects deleted docs", async () => {
    const idb = createMockIndexedDB();
    let clock = 1000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 100) });
    const storage = createMemoryStorage();
    const buffer = createRecoveryBuffer({ storage, now: () => 3000 });

    const existingDoc = await store.createDocument({ title: "Initial" });
    const staleRep = new ReplicaSession("site-stale");
    staleRep.insert(0, "STALE_DRAFT");

    // Advance confirmed IndexedDB state AFTER the baseUpdatedAt of the recovery entry
    const newerRep = new ReplicaSession("site-newer");
    newerRep.insert(0, "NEWER_CONFIRMED");
    await store.updateContent(existingDoc.id, {
      title: "Confirmed Newer Title",
      snapshot: newerRep.exportSnapshot()
    });

    buffer.save({
      docId: existingDoc.id,
      title: "Stale Recovery Title",
      roomId: existingDoc.roomId,
      baseUpdatedAt: existingDoc.updatedAt, // older than confirmedDoc.updatedAt!
      dirtyContent: true,
      dirtyMetadata: true,
      snapshot: staleRep.exportSnapshot()
    });

    // Also add orphan recovery entry for a deleted/non-existent document
    buffer.save({
      docId: "deleted-doc-id",
      title: "Ghost Doc",
      roomId: "room-ghost",
      baseUpdatedAt: 1000,
      dirtyContent: true,
      dirtyMetadata: true,
      snapshot: staleRep.exportSnapshot()
    });

    const outcome = await recoverPendingDrafts({ documentStore: store, recoveryBuffer: buffer });
    assert.deepStrictEqual(outcome.recoveredIds, []);
    assert.strictEqual(outcome.discardedIds.length, 2);

    const check = await store.getDocument(existingDoc.id);
    const reader = new ReplicaSession("r");
    reader.importSnapshot(check.snapshot);
    assert.strictEqual(check.title, "Confirmed Newer Title");
    assert.strictEqual(reader.getText(), "NEWER_CONFIRMED");
    assert.strictEqual(await store.getDocument("deleted-doc-id"), null);
    assert.strictEqual(buffer.listAll().length, 0);
    store.close();
  });

  test("4. failed IDB write during startup recovery preserves recovery buffer instead of losing draft", async () => {
    const idb = createMockIndexedDB({ failOnUpdate: true });
    const store = createDocumentStore({ indexedDB: idb });
    const storage = createMemoryStorage();
    const buffer = createRecoveryBuffer({ storage });

    const doc = await store.createDocument({ title: "Before Fail" });
    const rep = new ReplicaSession("site-f");
    rep.insert(0, "Must Not Vanish");
    buffer.save({
      docId: doc.id,
      title: "Before Fail",
      roomId: doc.roomId,
      baseUpdatedAt: doc.updatedAt,
      dirtyContent: true,
      dirtyMetadata: false,
      snapshot: rep.exportSnapshot()
    });

    const outcome = await recoverPendingDrafts({ documentStore: store, recoveryBuffer: buffer });
    assert.deepStrictEqual(outcome.failedIds, [doc.id]);
    assert.ok(buffer.get(doc.id), "Recovery entry must remain preserved when IDB write fails");
    store.close();
  });

  test("5. DocumentAutosaveController exposes pending flags accurately before and after flush", async () => {
    const idb = createMockIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });
    const doc = await store.createDocument({ title: "Flags" });
    const rep = new ReplicaSession("site-flags");

    const autosave = new DocumentAutosaveController({
      docId: doc.id,
      store,
      debounceMs: 25,
      captureState: () => ({
        title: "Flags",
        roomId: doc.roomId,
        snapshot: rep.exportSnapshot()
      })
    });

    assert.deepStrictEqual(autosave.getPendingFlags(), { content: false, metadata: false });
    rep.insert(0, "abc");
    autosave.markDirty({ content: true });
    assert.strictEqual(autosave.hasPendingChanges(), true);
    assert.deepStrictEqual(autosave.getPendingFlags(), { content: true, metadata: false });

    const res = await autosave.flush();
    assert.strictEqual(res.ok, true);
    assert.strictEqual(autosave.hasPendingChanges(), false);
    assert.deepStrictEqual(autosave.getPendingFlags(), { content: false, metadata: false });
    autosave.dispose();
    store.close();
  });
});
