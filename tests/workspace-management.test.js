import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { createDocumentStore } from "../frontend/document-store.js";
import { DocumentAutosaveController } from "../frontend/autosave.js";
import {
  SORT_MODES,
  HOME_CARD_COLORS,
  filterDocumentsByTitle,
  sortDocuments,
  getRecentDocuments,
  validateExplicitRename,
  buildDuplicateTitle,
  assignDocumentCardColors
} from "../frontend/workspace.js";

function createMockIndexedDBWithDelete({ failOnDelete = false, delayPutMs = 0 } = {}) {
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

                function runOp(fn, extraDelay = 0) {
                  const opReq = {
                    result: undefined,
                    error: null,
                    onsuccess: null,
                    onerror: null
                  };
                  pendingOps += 1;
                  const exec = () => {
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
                  };
                  if (extraDelay > 0) setTimeout(exec, extraDelay);
                  else queueMicrotask(exec);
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
                      const key = record[storeState.keyPath];
                      storeState.records.set(key, cloneValue(record));
                      return key;
                    }, delayPutMs);
                  },
                  get(key) {
                    return runOp(() => {
                      const hit = storeState.records.get(key);
                      return hit === undefined ? undefined : cloneValue(hit);
                    });
                  },
                  getAll() {
                    return runOp(() => Array.from(storeState.records.values()).map(cloneValue));
                  },
                  delete(key) {
                    return runOp(() => {
                      if (failOnDelete) {
                        throw new Error("DeleteError: simulated IndexedDB delete failure");
                      }
                      storeState.records.delete(key);
                      return undefined;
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
    }
  };
}

describe("Workspace Search, Sorting & Recent Helpers", () => {
  test("1. handles empty lists, recent document slicing, search filtering, and alphabetical sorting", () => {
    assert.deepStrictEqual(filterDocumentsByTitle([], "note"), []);
    assert.deepStrictEqual(sortDocuments([], SORT_MODES.TITLE_ASC), []);
    assert.deepStrictEqual(getRecentDocuments([]), []);

    const sample = [
      { id: "1", title: "zebra Notes", updatedAt: 100, createdAt: 10 },
      { id: "2", title: "Alpha Plan", updatedAt: 300, createdAt: 20 },
      { id: "3", title: "meeting Notes", updatedAt: 500, createdAt: 30 },
      { id: "4", title: "Design Spec", updatedAt: 200, createdAt: 40 }
    ];

    // Recent order ignores alphabetical mode and caps cleanly
    assert.deepStrictEqual(
      getRecentDocuments(sample, 3).map((d) => d.id),
      ["3", "2", "4"]
    );

    // Search: case-insensitive + whitespace trimming + non-mutating
    const matched = filterDocumentsByTitle(sample, "  NOTES ");
    assert.deepStrictEqual(
      matched.map((d) => d.id),
      ["1", "3"]
    );

    // Empty / whitespace query restores full list
    assert.strictEqual(filterDocumentsByTitle(sample, "   ").length, 4);

    // No results
    assert.deepStrictEqual(filterDocumentsByTitle(sample, "nonexistent-keyword"), []);

    // Sorting: recently modified vs alphabetical A-Z
    assert.deepStrictEqual(
      sortDocuments(sample, SORT_MODES.UPDATED_DESC).map((d) => d.id),
      ["3", "2", "4", "1"]
    );
    assert.deepStrictEqual(
      sortDocuments(sample, SORT_MODES.TITLE_ASC).map((d) => d.title),
      ["Alpha Plan", "Design Spec", "meeting Notes", "zebra Notes"]
    );
  });

  test("2. validateExplicitRename rejects blank titles cleanly and normalizes valid titles", () => {
    assert.strictEqual(validateExplicitRename("").ok, false);
    assert.strictEqual(validateExplicitRename("   \t\n ").ok, false);
    assert.strictEqual(validateExplicitRename(null).ok, false);

    assert.deepStrictEqual(validateExplicitRename("  Project\nSpecs  "), {
      ok: true,
      title: "Project Specs",
      error: null
    });

    assert.strictEqual(buildDuplicateTitle("Roadmap"), "Roadmap (copy)");
    assert.ok(buildDuplicateTitle("A".repeat(200)).length <= 200);
    assert.ok(buildDuplicateTitle("A".repeat(200)).endsWith(" (copy)"));
  });
});

describe("Workspace Actions: Rename, Duplicate & Delete", () => {
  test("3. explicit rename preserves id, roomId, and CRDT content while updating title and updatedAt", async () => {
    const idb = createMockIndexedDBWithDelete();
    let clock = 10_000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 200) });

    try {
      const created = await store.createDocument({ title: "Original Title" });
      const rep = new ReplicaSession("site-ren");
      rep.insert(0, "Kept content");
      const savedContent = await store.updateContent(created.id, { snapshot: rep.exportSnapshot() });

      const renamed = await store.updateMetadata(created.id, { title: "Renamed Safely" });
      assert.strictEqual(renamed.title, "Renamed Safely");
      assert.strictEqual(renamed.id, created.id);
      assert.strictEqual(renamed.roomId, created.roomId);
      assert.ok(renamed.updatedAt > savedContent.updatedAt);

      const verify = new ReplicaSession("verify-ren");
      verify.importSnapshot(renamed.snapshot);
      assert.strictEqual(verify.getText(), "Kept content");
      assert.deepStrictEqual(verify.exportSnapshot(), savedContent.snapshot);
    } finally {
      store.close();
    }
  });

  test("4. duplicateDocument creates independent id, roomId, fresh CRDT lineage, and isolated edits", async () => {
    const idb = createMockIndexedDBWithDelete();
    let clock = 20_000;
    const store = createDocumentStore({ indexedDB: idb, now: () => (clock += 100) });

    try {
      const source = await store.createDocument({ title: "Meeting Notes" });
      const srcRep = new ReplicaSession("site-src");
      srcRep.insert(0, "Draft XYZ");
      srcRep.delete(6); // delete 'X' -> "Draft YZ"
      srcRep.insert(6, "AB"); // "Draft ABYZ"
      await store.updateContent(source.id, { snapshot: srcRep.exportSnapshot() });

      const dup = await store.duplicateDocument(source.id);

      assert.notStrictEqual(dup.id, source.id);
      assert.notStrictEqual(dup.roomId, source.roomId);
      assert.strictEqual(dup.title, "Meeting Notes (copy)");
      assert.strictEqual(dup.charCount, 10);

      // Fresh independent CRDT lineage: visible text matches, tombstones/node siteIds are NOT shared
      const dupRep = new ReplicaSession("site-dup");
      dupRep.importSnapshot(dup.snapshot);
      assert.strictEqual(dupRep.getText(), "Draft ABYZ");
      assert.strictEqual(dupRep.getNode("7:site-src"), null);

      // Editing duplicate does NOT touch original document
      dupRep.insert(10, " — Copy Only");
      await store.updateContent(dup.id, { snapshot: dupRep.exportSnapshot() });

      const freshSource = await store.getDocument(source.id);
      const freshSourceRep = new ReplicaSession("site-check");
      freshSourceRep.importSnapshot(freshSource.snapshot);
      assert.strictEqual(freshSourceRep.getText(), "Draft ABYZ");
      assert.strictEqual(freshSource.roomId, source.roomId);
    } finally {
      store.close();
    }
  });

  test("5. deleteDocument removes persisted record across reload, protects against active in-flight write, and reports errors", async () => {
    const idb = createMockIndexedDBWithDelete({ delayPutMs: 35 });
    const dbName = "delete-lifecycle-db";
    const store1 = createDocumentStore({ dbName, indexedDB: idb });

    const docKeep = await store1.createDocument({ title: "Keep Me" });
    const docDelete = await store1.createDocument({ title: "Delete Me" });

    // Simulate active document with an in-flight autosave transaction when deletion is confirmed
    const rep = new ReplicaSession("site-del");
    rep.insert(0, "Will be deleted");
    const autosave = new DocumentAutosaveController({
      docId: docDelete.id,
      store: store1,
      debounceMs: 50,
      captureState: () => ({ title: "Delete Me", roomId: docDelete.roomId, snapshot: rep.exportSnapshot() })
    });

    autosave.markDirty({ content: true });
    const inFlightFlush = autosave.flush(); // kicks off delayed 35ms put()

    // Deleting must cancel + await any in-flight write BEFORE deleting so the put cannot resurrect it
    await autosave.cancelAndAwaitInFlight();
    await inFlightFlush;
    await store1.deleteDocument(docDelete.id);

    assert.strictEqual(await store1.getDocument(docDelete.id), null);
    assert.deepStrictEqual((await store1.listDocuments()).map((d) => d.id), [docKeep.id]);
    await assert.rejects(() => store1.deleteDocument(docDelete.id), (err) => err.code === "DOCUMENT_NOT_FOUND");
    store1.close();

    // Simulated reload: deleted document stays gone permanently
    const store2 = createDocumentStore({ dbName, indexedDB: idb });
    try {
      assert.strictEqual(await store2.getDocument(docDelete.id), null);
      assert.deepStrictEqual((await store2.listDocuments()).map((d) => d.id), [docKeep.id]);
    } finally {
      store2.close();
    }

    // Simulated delete storage failure reports error cleanly without claiming success
    const failIdb = createMockIndexedDBWithDelete({ failOnDelete: true });
    const failStore = createDocumentStore({ indexedDB: failIdb });
    const victim = await failStore.createDocument({ title: "Protected" });
    await assert.rejects(() => failStore.deleteDocument(victim.id), (err) => err.code === "STORAGE_ERROR");
    assert.ok(await failStore.getDocument(victim.id));
    failStore.close();
  });

  test("6. assignDocumentCardColors assigns stable distinct pastel colours and distinguishes duplicates", async () => {
    const idb = createMockIndexedDBWithDelete();
    const store = createDocumentStore({ indexedDB: idb });

    const created = [];
    for (let i = 1; i <= 4; i += 1) {
      created.push(await store.createDocument({ title: `Doc ${i}` }));
    }
    const dup = await store.duplicateDocument(created[0].id);

    const recent = getRecentDocuments(await store.listDocuments(), 5);
    assert.strictEqual(recent.length, 5);

    const firstPass = assignDocumentCardColors(recent);
    const secondPass = assignDocumentCardColors(recent);

    // Identical across rerenders / reloads and strictly constrained to the 6-colour pastel palette
    assert.deepStrictEqual(Array.from(firstPass.entries()), Array.from(secondPass.entries()));
    for (const color of firstPass.values()) {
      assert.ok(HOME_CARD_COLORS.includes(color));
    }

    // All 5 visible cards receive distinct colours (no neighbouring collisions), and duplicate differs from source
    assert.strictEqual(new Set(firstPass.values()).size, 5);
    assert.notStrictEqual(firstPass.get(dup.id), firstPass.get(created[0].id));

    store.close();
  });
});
