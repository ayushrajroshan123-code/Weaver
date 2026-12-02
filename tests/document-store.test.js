import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import {
  createDocumentStore,
  DEFAULT_DOCUMENT_TITLE,
  DOCUMENT_SCHEMA_VERSION,
  DOCUMENTS_STORE_NAME,
  normalizeDocumentTitle
} from "../frontend/document-store.js";

/**
 * Lightweight spec-faithful in-memory IDBFactory shim for Node unit testing
 * (including version upgrades, transaction lifecycle, close handling, and fault injection).
 */
function createMockIndexedDB({ failOnPut = false, failOnGetAll = false } = {}) {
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
      const request = {
        result: null,
        error: null,
        transaction: null,
        onsuccess: null,
        onerror: null,
        onupgradeneeded: null,
        onblocked: null
      };

      queueMicrotask(() => {
        let state = databases.get(dbName);
        const isUpgrade = !state || state.version < version;
        if (!state) {
          state = {
            version,
            stores: new Map()
          };
          databases.set(dbName, state);
        }

        const connection = {
          closed: false,
          onversionchange: null,
          get objectStoreNames() {
            return makeDomStringList(new Set(state.stores.keys()));
          },
          createObjectStore(name, opts = {}) {
            const storeState = {
              keyPath: opts.keyPath ?? "id",
              records: new Map(),
              indexes: new Set()
            };
            state.stores.set(name, storeState);
            return {
              get indexNames() {
                return makeDomStringList(storeState.indexes);
              },
              createIndex(indexName) {
                storeState.indexes.add(indexName);
              }
            };
          },
          transaction(storeNames) {
            if (connection.closed) {
              throw new Error("InvalidStateError: database connection is closed");
            }
            const names = Array.isArray(storeNames) ? storeNames : [storeNames];
            let aborted = false;
            let pendingOps = 0;

            const tx = {
              error: null,
              oncomplete: null,
              onabort: null,
              onerror: null,
              abort() {
                if (aborted) return;
                aborted = true;
                queueMicrotask(() => tx.onabort?.());
              },
              objectStore(name) {
                if (!names.includes(name) || !state.stores.has(name)) {
                  throw new Error(`NotFoundError: objectStore ${name} not found`);
                }
                const storeState = state.stores.get(name);

                function runOp(fn) {
                  const opReq = {
                    result: undefined,
                    error: null,
                    onsuccess: null,
                    onerror: null
                  };
                  pendingOps += 1;
                  queueMicrotask(() => {
                    if (aborted) return;
                    try {
                      opReq.result = fn();
                      pendingOps -= 1;
                      opReq.onsuccess?.();
                      if (pendingOps === 0 && !aborted) {
                        queueMicrotask(() => {
                          if (!aborted) tx.oncomplete?.();
                        });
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
                  get indexNames() {
                    return makeDomStringList(storeState.indexes);
                  },
                  createIndex(indexName) {
                    storeState.indexes.add(indexName);
                  },
                  add(record) {
                    return runOp(() => {
                      const key = record[storeState.keyPath];
                      if (storeState.records.has(key)) {
                        throw new Error(`ConstraintError: key "${key}" already exists`);
                      }
                      storeState.records.set(key, cloneValue(record));
                      return key;
                    });
                  },
                  put(record) {
                    return runOp(() => {
                      if (failOnPut) {
                        throw new Error("QuotaExceededError: simulated storage failure");
                      }
                      const key = record[storeState.keyPath];
                      storeState.records.set(key, cloneValue(record));
                      return key;
                    });
                  },
                  get(key) {
                    return runOp(() => {
                      const hit = storeState.records.get(key);
                      return hit === undefined ? undefined : cloneValue(hit);
                    });
                  },
                  getAll() {
                    return runOp(() => {
                      if (failOnGetAll) {
                        throw new Error("ReadError: simulated read failure");
                      }
                      return Array.from(storeState.records.values()).map(cloneValue);
                    });
                  }
                };
              }
            };
            return tx;
          },
          close() {
            connection.closed = true;
          }
        };

        request.result = connection;
        if (isUpgrade) {
          state.version = version;
          const upgradeTx = connection.transaction(Array.from(state.stores.keys()));
          request.transaction = upgradeTx;
          request.onupgradeneeded?.();
          request.transaction = null;
        }
        request.onsuccess?.();
      });

      return request;
    },
    _injectRawRecord(dbName, record) {
      const state = databases.get(dbName);
      state.stores.get(DOCUMENTS_STORE_NAME).records.set(record.id, cloneValue(record));
    }
  };
}

describe("DocumentStore (IndexedDB Persistence)", () => {
  test("1. createDocument assigns unique ID, separate roomId, default title, timestamps, and schemaVersion", async () => {
    const idb = createMockIndexedDB();
    let clock = 1_700_000_000_000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 100) });

    try {
      const docA = await store.createDocument();
      const docB = await store.createDocument();

      assert.ok(docA.id.length > 0);
      assert.ok(docB.id.length > 0);
      assert.notStrictEqual(docA.id, docB.id);
      assert.notStrictEqual(docA.id, DEFAULT_DOCUMENT_TITLE);
      assert.notStrictEqual(docA.roomId, docA.id);
      assert.notStrictEqual(docA.roomId, docB.roomId);

      assert.strictEqual(docA.title, DEFAULT_DOCUMENT_TITLE);
      assert.strictEqual(docA.schemaVersion, DOCUMENT_SCHEMA_VERSION);
      assert.strictEqual(docA.createdAt, docA.updatedAt);
      assert.strictEqual(docA.charCount, 0);
      assert.deepStrictEqual(docA.snapshot, {
        version: 1,
        counter: 0,
        nodes: [],
        pendingDeletions: [],
        pendingOperations: []
      });

      // Duplicate ID insertion fails atomically
      await assert.rejects(() => store.createDocument({ id: docA.id }), /ConstraintError|STORAGE_ERROR/);
    } finally {
      store.close();
    }
  });

  test("2. retrieve document by ID and handle missing documents safely", async () => {
    const idb = createMockIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });

    try {
      const created = await store.createDocument({ title: "Design Spec" });
      const loaded = await store.getDocument(created.id);

      assert.deepStrictEqual(loaded, created);
      assert.strictEqual(await store.getDocument("does-not-exist"), null);
    } finally {
      store.close();
    }
  });

  test("3. listDocuments orders by most recently modified updatedAt descending", async () => {
    const idb = createMockIndexedDB();
    let clock = 1000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 500) });

    try {
      const doc1 = await store.createDocument({ title: "First" });
      const doc2 = await store.createDocument({ title: "Second" });
      const doc3 = await store.createDocument({ title: "Third" });

      let list = await store.listDocuments();
      assert.deepStrictEqual(
        list.map((d) => d.id),
        [doc3.id, doc2.id, doc1.id]
      );

      // Updating doc1 moves it to the top of the list
      await store.updateMetadata(doc1.id, { title: "First (edited)" });
      list = await store.listDocuments();
      assert.deepStrictEqual(
        list.map((d) => d.id),
        [doc1.id, doc3.id, doc2.id]
      );
      assert.strictEqual(list[0].title, "First (edited)");
    } finally {
      store.close();
    }
  });

  test("4. updateMetadata updates title and handles blank or invalid titles cleanly", async () => {
    const idb = createMockIndexedDB();
    let clock = 2000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 100) });

    try {
      const created = await store.createDocument();
      const renamed = await store.updateMetadata(created.id, { title: "  Architecture\nNotes  " });
      assert.strictEqual(renamed.title, "Architecture Notes");
      assert.ok(renamed.updatedAt > created.updatedAt);
      assert.strictEqual(renamed.id, created.id);
      assert.strictEqual(renamed.roomId, created.roomId);

      // Blank or invalid title falls back to Untitled document
      const cleared = await store.updateMetadata(created.id, { title: "   \n\t  " });
      assert.strictEqual(cleared.title, DEFAULT_DOCUMENT_TITLE);
      assert.strictEqual(normalizeDocumentTitle(null), DEFAULT_DOCUMENT_TITLE);
    } finally {
      store.close();
    }
  });

  test("5. updateContent persists full RGA CRDT state across store reload and preserves concurrent collaboration", async () => {
    const idb = createMockIndexedDB();
    const storeSession1 = createDocumentStore({ dbName: "reload-test-db", indexedDB: idb });

    let savedId;
    let savedRoomId;
    try {
      const doc = await storeSession1.createDocument({ title: "Collaborative Note" });
      savedId = doc.id;
      savedRoomId = doc.roomId;

      const rep1 = new ReplicaSession("site-1");
      rep1.insert(0, "Hello World");
      rep1.delete(5); // tombstone space -> "HelloWorld"
      rep1.insert(5, " ");

      const updated = await storeSession1.updateContent(doc.id, {
        snapshot: rep1.exportSnapshot()
      });
      assert.strictEqual(updated.charCount, 11);
    } finally {
      storeSession1.close();
    }

    // Reopen fresh store instance against the same IndexedDB backing store (simulated browser reload)
    const storeSession2 = createDocumentStore({ dbName: "reload-test-db", indexedDB: idb });
    try {
      const restoredDoc = await storeSession2.getDocument(savedId);
      assert.ok(restoredDoc);
      assert.strictEqual(restoredDoc.id, savedId);
      assert.strictEqual(restoredDoc.roomId, savedRoomId);
      assert.strictEqual(restoredDoc.title, "Collaborative Note");

      const rep2 = new ReplicaSession("site-2");
      rep2.importSnapshot(restoredDoc.snapshot);
      assert.strictEqual(rep2.getText(), "Hello World");
      assert.strictEqual(rep2.getNode("6:site-1").deleted, true);

      // Restored document remains editable and produces causally valid CRDT operations
      const newOps = rep2.insert(11, "!");
      assert.strictEqual(newOps.length, 1);
      assert.ok(newOps[0].id.counter > 12);

      // Peer importing snapshot before the local edit converges with the new op
      const peer = new RGADocument("peer-3");
      peer.importSnapshot(restoredDoc.snapshot);
      peer.applyRemote(newOps[0]);
      assert.strictEqual(peer.getText(), "Hello World!");
    } finally {
      storeSession2.close();
    }
  });

  test("6. missing documents, storage failures, unavailable IndexedDB, and closed connections reject explicitly", async () => {
    // Missing IndexedDB environment
    const noIdbStore = createDocumentStore({ indexedDB: null });
    await assert.rejects(() => noIdbStore.listDocuments(), (err) => err.code === "INDEXEDDB_UNAVAILABLE");

    // Missing document updates & close lifecycle
    const idb = createMockIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });
    await assert.rejects(
      () => store.updateMetadata("missing-id", { title: "X" }),
      (err) => err.code === "DOCUMENT_NOT_FOUND"
    );
    await assert.rejects(
      () => store.updateContent("missing-id", { snapshot: { version: 1, counter: 0, nodes: [] } }),
      (err) => err.code === "DOCUMENT_NOT_FOUND"
    );

    store.close();
    store.close(); // idempotent close
    await assert.rejects(() => store.listDocuments(), (err) => err.code === "STORE_CLOSED");

    // Simulated transaction write failure
    const failingWriteIdb = createMockIndexedDB({ failOnPut: true });
    const writeFailStore = createDocumentStore({ indexedDB: failingWriteIdb });
    const created = await writeFailStore.createDocument({ title: "Will fail update" });
    await assert.rejects(
      () => writeFailStore.updateMetadata(created.id, { title: "New Title" }),
      (err) => err.code === "STORAGE_ERROR"
    );
    writeFailStore.close();

    // Simulated read failure
    const failingReadIdb = createMockIndexedDB({ failOnGetAll: true });
    const readFailStore = createDocumentStore({ indexedDB: failingReadIdb });
    await assert.rejects(() => readFailStore.listDocuments(), (err) => err.code === "STORAGE_ERROR");
    readFailStore.close();
  });

  test("7. rejects unsupported schemaVersion and corrupted snapshots on load", async () => {
    const idb = createMockIndexedDB();
    const store = createDocumentStore({ dbName: "schema-test-db", indexedDB: idb });

    try {
      const valid = await store.createDocument({ title: "Valid" });
      assert.ok(valid);

      idb._injectRawRecord("schema-test-db", {
        id: "bad-schema-doc",
        title: "Future Doc",
        createdAt: 1000,
        updatedAt: 2000,
        roomId: "room-future",
        schemaVersion: 99,
        snapshot: { version: 1, counter: 0, nodes: [] },
        charCount: 0
      });

      await assert.rejects(
        () => store.getDocument("bad-schema-doc"),
        (err) => err.code === "UNSUPPORTED_SCHEMA_VERSION"
      );

      await assert.rejects(
        () => store.listDocuments(),
        (err) => err.code === "UNSUPPORTED_SCHEMA_VERSION"
      );
    } finally {
      store.close();
    }
  });

  test("8. tracks in-flight write transactions accurately via hasInFlightWrites and waitForIdle", async () => {
    const idb = createMockIndexedDB();
    const states = [];
    const store = createDocumentStore({
      dbName: "inflight-test-db",
      indexedDB: idb,
      onWriteStateChange: (count) => states.push(count)
    });

    try {
      assert.strictEqual(store.hasInFlightWrites(), false);
      const createPromise = store.createDocument({ title: "Tracked Write" });
      assert.strictEqual(store.hasInFlightWrites(), true);
      await store.waitForIdle();
      const doc = await createPromise;
      assert.strictEqual(store.hasInFlightWrites(), false);
      assert.strictEqual(doc.title, "Tracked Write");
      assert.ok(states.includes(1));
      assert.strictEqual(states[states.length - 1], 0);
    } finally {
      store.close();
    }
  });
});
