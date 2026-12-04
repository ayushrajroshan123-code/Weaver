import { test, describe } from "node:test";
import assert from "node:assert/strict";
import {
  ReplicaSession,
  DEFAULT_MAX_TRACKED_ACKED_OP_IDS,
  validateAndNormalizeReplicationState
} from "../replication/replica.js";
import {
  createDocumentStore,
  DOCUMENTS_STORE_NAME
} from "../frontend/document-store.js";
import {
  createRecoveryBuffer,
  recoverPendingDrafts,
  SYNC_RECOVERY_KEY_PREFIX
} from "../frontend/recovery-buffer.js";
import { createDocumentSessionController } from "../frontend/core/document-session.js";
import { createShellController } from "../frontend/ui/shell.js";

function createMemoryStorage() {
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
      return map.has(k) ? map.get(k) : null;
    },
    setItem(k, v) {
      map.set(k, String(v));
    },
    removeItem(k) {
      map.delete(k);
    }
  };
}

function createPersistentIndexedDB() {
  const databases = new Map();
  let failNextPut = false;
  let putDelayMs = 0;
  const putDelaysById = new Map();

  function makeDomStringList(names) {
    return {
      contains: (name) => names.has(name),
      get length() {
        return names.size;
      }
    };
  }

  return {
    _databases: databases,
    setFailOnPut(flag) {
      failNextPut = Boolean(flag);
    },
    setPutDelayMs(ms, docId = null) {
      if (typeof docId === "string" && docId.length > 0) {
        putDelaysById.set(docId, Number(ms) || 0);
      } else {
        putDelayMs = Number(ms) || 0;
      }
    },
    open(dbName, version = 1) {
      const request = {
        result: null,
        error: null,
        transaction: null,
        onsuccess: null,
        onerror: null,
        onupgradeneeded: null
      };

      queueMicrotask(() => {
        try {
          let dbState = databases.get(dbName);
          const isUpgrade = !dbState || dbState.version < version;
          if (!dbState) {
            dbState = { version, stores: new Map() };
            databases.set(dbName, dbState);
          } else {
            dbState.version = Math.max(dbState.version, version);
          }

          const makeObjectStoreHandle = (storeData, txRef = null) => {
            const runOp = (fn, delay = 0) => {
              if (!txRef) {
                throw new Error("Transaction required for object store operation");
              }
              txRef._pendingOps += 1;
              const req = { result: undefined, error: null, onsuccess: null, onerror: null };
              const exec = () => {
                if (txRef._aborted) return;
                try {
                  req.result = fn();
                  req.onsuccess?.();
                } catch (err) {
                  req.error = err;
                  txRef.error = err;
                  txRef._aborted = true;
                  req.onerror?.();
                  txRef.onerror?.();
                  return;
                }
                txRef._pendingOps -= 1;
                if (txRef._pendingOps === 0 && !txRef._aborted && !txRef._completed) {
                  txRef._completed = true;
                  queueMicrotask(() => txRef.oncomplete?.());
                }
              };
              if (delay > 0) {
                setTimeout(exec, delay);
              } else {
                queueMicrotask(exec);
              }
              return req;
            };

            return {
              get indexNames() {
                return makeDomStringList(new Set(storeData.indexes.keys()));
              },
              createIndex(idxName, keyPath) {
                storeData.indexes.set(idxName, { keyPath });
                return { name: idxName, keyPath };
              },
              get: (key) => runOp(() => structuredClone(storeData.records.get(key))),
              getAll: () => runOp(() => Array.from(storeData.records.values()).map((r) => structuredClone(r))),
              add: (val) =>
                runOp(() => {
                  const key = val[storeData.keyPath];
                  if (storeData.records.has(key)) throw new Error("Key already exists");
                  storeData.records.set(key, structuredClone(val));
                  return key;
                }),
              put: (val) => {
                const key = val?.[storeData.keyPath];
                const delay = (key && putDelaysById.get(key)) || putDelayMs;
                return runOp(() => {
                  if (failNextPut) {
                    failNextPut = false;
                    throw new Error("Simulated IDB put failure");
                  }
                  const recordKey = val[storeData.keyPath];
                  storeData.records.set(recordKey, structuredClone(val));
                  return recordKey;
                }, delay);
              },
              delete: (key) =>
                runOp(() => {
                  storeData.records.delete(key);
                })
            };
          };

          const api = {
            get objectStoreNames() {
              return makeDomStringList(new Set(dbState.stores.keys()));
            },
            createObjectStore(name, opts = {}) {
              const existing = dbState.stores.get(name);
              if (!existing) {
                dbState.stores.set(name, {
                  keyPath: opts.keyPath ?? "id",
                  records: new Map(),
                  indexes: new Map()
                });
              }
              return makeObjectStoreHandle(dbState.stores.get(name), request.transaction);
            },
            transaction(storeNames) {
              const storeList = Array.isArray(storeNames) ? storeNames : [storeNames];
              const tx = {
                error: null,
                oncomplete: null,
                onerror: null,
                onabort: null,
                _pendingOps: 0,
                _aborted: false,
                _completed: false,
                abort() {
                  if (tx._aborted || tx._completed) return;
                  tx._aborted = true;
                  queueMicrotask(() => tx.onabort?.());
                },
                objectStore(name) {
                  if (!storeList.includes(name) || !dbState.stores.has(name)) {
                    throw new Error(`Object store ${name} not found`);
                  }
                  return makeObjectStoreHandle(dbState.stores.get(name), tx);
                }
              };
              return tx;
            },
            close() {}
          };

          request.result = api;
          if (isUpgrade) {
            request.transaction = {
              objectStore(name) {
                if (!dbState.stores.has(name)) {
                  throw new Error(`Object store ${name} not found`);
                }
                return makeObjectStoreHandle(dbState.stores.get(name), null);
              }
            };
            request.onupgradeneeded?.();
          }
          request.onsuccess?.();
        } catch (err) {
          request.error = err;
          request.onerror?.();
        }
      });

      return request;
    }
  };
}

function createDomHarness() {
  const windowListeners = new Map();
  const documentListeners = new Map();

  const makeClassList = () => {
    const classes = new Set();
    return {
      add: (...tokens) => tokens.forEach((t) => classes.add(t)),
      remove: (...tokens) => tokens.forEach((t) => classes.delete(t)),
      toggle: (t, force) => {
        if (force === undefined) {
          if (classes.has(t)) classes.delete(t);
          else classes.add(t);
        } else if (force) {
          classes.add(t);
        } else {
          classes.delete(t);
        }
      },
      contains: (t) => classes.has(t)
    };
  };

  const makeElement = (initial = {}) => {
    const listeners = new Map();
    const attrs = new Map();
    const children = [];
    return {
      value: "",
      textContent: "",
      title: "",
      disabled: false,
      hidden: false,
      selectionStart: 0,
      selectionEnd: 0,
      scrollHeight: 120,
      style: { height: "" },
      dataset: {},
      classList: makeClassList(),
      children,
      focus() {},
      setAttribute(name, val) {
        attrs.set(name, String(val));
      },
      removeAttribute(name) {
        attrs.delete(name);
      },
      getAttribute(name) {
        return attrs.get(name) ?? null;
      },
      appendChild(child) {
        children.push(child);
        return child;
      },
      replaceChildren(...nodes) {
        children.length = 0;
        children.push(...nodes);
      },
      setSelectionRange(start, end) {
        this.selectionStart = start;
        this.selectionEnd = end;
      },
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      dispatch(type, event = {}) {
        for (const fn of listeners.get(type) ?? []) {
          fn(event);
        }
      },
      ...initial
    };
  };

  const mockWindow = {
    innerWidth: 1280,
    addEventListener(type, fn) {
      if (!windowListeners.has(type)) windowListeners.set(type, new Set());
      windowListeners.get(type).add(fn);
    },
    removeEventListener(type, fn) {
      windowListeners.get(type)?.delete(fn);
    },
    dispatchEvent(type, event = {}) {
      for (const fn of windowListeners.get(type) ?? []) {
        fn(event);
      }
    }
  };

  const mockDocument = {
    activeElement: null,
    visibilityState: "visible",
    createElement(tagName) {
      return makeElement({ tagName });
    },
    createElementNS(_ns, tagName) {
      return makeElement({ tagName });
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, fn) {
      if (!documentListeners.has(type)) documentListeners.set(type, new Set());
      documentListeners.get(type).add(fn);
    },
    removeEventListener(type, fn) {
      documentListeners.get(type)?.delete(fn);
    },
    dispatchEvent(type, event = {}) {
      for (const fn of documentListeners.get(type) ?? []) {
        fn(event);
      }
    }
  };

  const elements = {
    documentTitleInput: makeElement(),
    toolbarDocTitle: makeElement(),
    textarea: makeElement(),
    mainContent: makeElement(),
    saveStatusLabel: makeElement(),
    charCountValue: makeElement(),
    charCountUnit: makeElement(),
    wordCountValue: makeElement(),
    wordCountUnit: makeElement(),
    homeNewDocBtn: makeElement(),
    sidebarNewDocBtn: makeElement(),
    docsNewDocBtn: makeElement(),
    sidebar: makeElement(),
    sidebarBackdrop: makeElement(),
    sidebarToggleBtn: makeElement(),
    sidebarToggleLabel: makeElement(),
    mobileMenuBtn: makeElement(),
    mobileDrawerCloseBtn: makeElement(),
    navHomeBrandBtn: makeElement(),
    navHomeBtn: makeElement(),
    navDocumentsBtn: makeElement(),
    sidebarSearchBtn: makeElement(),
    sidebarRecentList: makeElement(),
    sidebarRecentEmpty: makeElement(),
    homeViewAllBtn: makeElement(),
    homeView: makeElement(),
    documentsView: makeElement(),
    editorView: makeElement(),
    docsSearchInput: makeElement()
  };

  const prevWindow = globalThis.window;
  const prevDocument = globalThis.document;
  globalThis.window = mockWindow;
  globalThis.document = mockDocument;

  const teardown = () => {
    if (prevWindow === undefined) delete globalThis.window;
    else globalThis.window = prevWindow;
    if (prevDocument === undefined) delete globalThis.document;
    else globalThis.document = prevDocument;
  };

  return { elements, mockWindow, mockDocument, teardown };
}

function createCollaborationStub({ transport = null } = {}) {
  let siteCounter = 0;
  let currentSiteId = "site-local-test";
  let currentTransport = transport;
  return {
    transportCloseCalls: 0,
    detachTransport: () => {
      const t = currentTransport;
      currentTransport = null;
      return t;
    },
    clearConflictPrompt: () => {},
    clearJoinDuplicatePrompts: () => {},
    setClipboardFeedback: () => {},
    setRoomDisplay: () => {},
    setCollabPhase: () => {},
    setConnectionControlsState: () => {},
    ensureValidSiteId: () => {
      siteCounter += 1;
      currentSiteId = `site-test-${siteCounter}`;
      return currentSiteId;
    },
    setSiteId: (id) => {
      currentSiteId = id;
    },
    setConnectionPanelOpen: () => {},
    connect: async () => {},
    setJoinButtonsDisabled: () => {},
    setHomeJoinFeedback: () => {},
    clearPendingInvite: () => {},
    hideHomeJoinBar: () => {}
  };
}

describe("Stage 5 Step 4.1 — Recovery Integrity & Corruption Isolation", () => {
  test("1. document-session switch before debounce commits snapshot + replication atomically and clears recovery buffer", async () => {
    const dom = createDomHarness();
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });
    const workspaceErrors = [];
    let currentView = "home";

    const docA = await store.createDocument({ id: "doc-a", title: "Doc A", roomId: "room-a" });
    const docB = await store.createDocument({ id: "doc-b", title: "Doc B", roomId: "room-b" });

    const controller = createDocumentSessionController({
      elements: dom.elements,
      documentStore: store,
      recoveryBuffer,
      getCurrentView: () => currentView,
      onNavigate: (view) => {
        currentView = view;
      },
      onDiagnosticsSetOpen: () => {},
      onDiagnosticsUpdate: () => {},
      onWorkspaceError: (msg) => {
        if (msg) workspaceErrors.push(msg);
      },
      onRefreshWorkspaceLists: async () => {},
      collaboration: createCollaborationStub()
    });

    try {
      await controller.openDocumentById(docA.id);
      assert.strictEqual(controller.getActiveDoc().id, docA.id);

      // Simulate offline typing in textarea BEFORE autosave debounce fires
      dom.elements.textarea.value = "Offline paragraph";
      dom.elements.textarea.dispatch("input", { isComposing: false });
      assert.ok(controller.getActiveAutosave().hasPendingChanges());

      // Immediately switch to Doc B (calls detachCurrentSession)
      await controller.openDocumentById(docB.id);
      assert.strictEqual(controller.getActiveDoc().id, docB.id);
      assert.deepStrictEqual(workspaceErrors, []);

      // Emergency recovery buffer for docA MUST be cleared because flush succeeded
      assert.strictEqual(recoveryBuffer.get(docA.id), null);

      // Verify IndexedDB holds BOTH text snapshot AND pending outbound replication envelopes for docA
      const savedA = await store.getDocument(docA.id);
      assert.ok(savedA.replication);
      assert.ok(savedA.replication.pendingEnvelopes.length > 0);
      assert.strictEqual(savedA.replication.pendingEnvelopes[0].op.value, "O");

      const reloaded = new ReplicaSession(savedA.replication.siteId);
      reloaded.restorePersistedState(savedA.snapshot, savedA.replication);
      assert.strictEqual(reloaded.getText(), "Offline paragraph");
      assert.strictEqual(
        reloaded.getUnacknowledgedOutbound().length,
        savedA.replication.pendingEnvelopes.length
      );
    } finally {
      controller.disposeActiveSessionWithoutSaving();
      store.close();
      dom.teardown();
    }
  });

  test("2 & 3. failed detach flush retains recoveryBuffer with snapshot + replication and recoverPendingDrafts restores it cleanly", async () => {
    const dom = createDomHarness();
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });
    const workspaceErrors = [];

    const docA = await store.createDocument({ id: "doc-detach-fail", title: "Draft Fail", roomId: "room-df" });

    const controller = createDocumentSessionController({
      elements: dom.elements,
      documentStore: store,
      recoveryBuffer,
      getCurrentView: () => "editor",
      onNavigate: () => {},
      onDiagnosticsSetOpen: () => {},
      onDiagnosticsUpdate: () => {},
      onWorkspaceError: (msg) => {
        if (msg) workspaceErrors.push(msg);
      },
      onRefreshWorkspaceLists: async () => {},
      collaboration: createCollaborationStub()
    });

    try {
      await controller.openDocumentById(docA.id);
      dom.elements.textarea.value = "Survives IDB Failure";
      dom.elements.textarea.dispatch("input", { isComposing: false });

      // Inject IDB write failure during detach
      idb.setFailOnPut(true);
      await controller.detachCurrentSession();

      // Workspace error surfaced AND emergency buffer kept with BOTH snapshot and replication
      assert.ok(workspaceErrors.length > 0);
      const buffered = recoveryBuffer.get(docA.id);
      assert.ok(buffered);
      assert.strictEqual(buffered.dirtyContent, true);
      assert.ok(buffered.replication);
      assert.strictEqual(buffered.replication.pendingEnvelopes.length, "Survives IDB Failure".length);
    } finally {
      controller.disposeActiveSessionWithoutSaving();
      store.close();
      dom.teardown();
    }

    // Reload: fresh documentStore + recoveryBuffer recovers the buffered draft (snapshot + replication)
    const store2 = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer2 = createRecoveryBuffer({ storage });
    const recoveryResult = await recoverPendingDrafts({
      documentStore: store2,
      recoveryBuffer: recoveryBuffer2
    });
    assert.deepStrictEqual(recoveryResult.recoveredIds, ["doc-detach-fail"]);
    assert.strictEqual(recoveryBuffer2.get("doc-detach-fail"), null);

    const restoredDoc = await store2.getDocument("doc-detach-fail");
    const restoredRep = new ReplicaSession(restoredDoc.replication.siteId);
    restoredRep.restorePersistedState(restoredDoc.snapshot, restoredDoc.replication);
    assert.strictEqual(restoredRep.getText(), "Survives IDB Failure");
    assert.strictEqual(restoredRep.getUnacknowledgedOutbound().length, "Survives IDB Failure".length);
    store2.close();
  });

  test("4. stale recovery buffer entry does not overwrite newer IndexedDB snapshot or replication state", async () => {
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    let clock = 1000;
    const store = createDocumentStore({ indexedDB: idb, now: () => clock });
    const recoveryBuffer = createRecoveryBuffer({ storage, now: () => clock });

    await store.createDocument({ id: "doc-stale", title: "Newer Doc", roomId: "room-stale" });

    const oldRep = new ReplicaSession("siteA");
    oldRep.insert(0, "Old");
    recoveryBuffer.save({
      docId: "doc-stale",
      baseUpdatedAt: 1000,
      dirtyContent: true,
      snapshot: oldRep.exportSnapshot(),
      replication: oldRep.exportReplicationState(),
      title: "Old Title",
      roomId: "room-stale"
    });

    clock = 5000;
    const newRep = new ReplicaSession("siteA");
    newRep.insert(0, "Newer Confirmed Text");
    await store.updateContent("doc-stale", {
      snapshot: newRep.exportSnapshot(),
      replication: newRep.exportReplicationState(),
      title: "Fresh Title"
    });

    const result = await recoverPendingDrafts({ documentStore: store, recoveryBuffer });
    assert.deepStrictEqual(result.discardedIds, ["doc-stale"]);
    assert.deepStrictEqual(result.recoveredIds, []);
    assert.strictEqual(recoveryBuffer.get("doc-stale"), null);

    const stored = await store.getDocument("doc-stale");
    const check = new ReplicaSession(stored.replication.siteId);
    check.restorePersistedState(stored.snapshot, stored.replication);
    assert.strictEqual(check.getText(), "Newer Confirmed Text");
    store.close();
  });

  test("5. pagehide closes store cleanly and pageshow BFCache restoration reopens store for further edits", async () => {
    const dom = createDomHarness();
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });

    const doc = await store.createDocument({ id: "doc-bfcache", title: "BFCache", roomId: "room-bf" });
    const controller = createDocumentSessionController({
      elements: dom.elements,
      documentStore: store,
      recoveryBuffer,
      getCurrentView: () => "editor",
      onNavigate: () => {},
      onDiagnosticsSetOpen: () => {},
      onDiagnosticsUpdate: () => {},
      onWorkspaceError: () => {},
      onRefreshWorkspaceLists: async () => {},
      collaboration: createCollaborationStub()
    });

    try {
      await controller.openDocumentById(doc.id);
      dom.elements.textarea.value = "Before pagehide";
      dom.elements.textarea.dispatch("input", { isComposing: false });

      // Simulate browser pagehide without BFCache persisted -> closes IDB cleanly after flush
      dom.mockWindow.dispatchEvent("pagehide", { persisted: false });
      await new Promise((r) => setTimeout(r, 40));

      // Simulate BFCache restore via pageshow -> must reopen documentStore
      dom.mockWindow.dispatchEvent("pageshow", { persisted: true });

      dom.elements.textarea.value = "Before pagehide + after pageshow";
      dom.elements.textarea.dispatch("input", { isComposing: false });
      const flushRes = await controller.getActiveAutosave().flush();
      assert.strictEqual(flushRes.ok, true);

      const loaded = await store.getDocument(doc.id);
      const rep = new ReplicaSession(loaded.replication.siteId);
      rep.restorePersistedState(loaded.snapshot, loaded.replication);
      assert.strictEqual(rep.getText(), "Before pagehide + after pageshow");
    } finally {
      controller.disposeActiveSessionWithoutSaving();
      store.close();
      dom.teardown();
    }
  });

  test("6. corrupt IndexedDB record does not hide healthy documents and preserves recovery entry for corrupt doc", async () => {
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });

    const healthy = await store.createDocument({ id: "doc-ok", title: "Healthy", roomId: "room-ok" });
    const corrupt = await store.createDocument({ id: "doc-bad", title: "Corrupt", roomId: "room-bad" });

    const repOk = new ReplicaSession("site-ok");
    repOk.insert(0, "Healthy text");
    recoveryBuffer.save({
      docId: healthy.id,
      baseUpdatedAt: healthy.updatedAt,
      dirtyContent: true,
      snapshot: repOk.exportSnapshot(),
      replication: repOk.exportReplicationState(),
      title: healthy.title,
      roomId: healthy.roomId
    });

    const repBad = new ReplicaSession("site-bad");
    repBad.insert(0, "Pending draft for corrupt rec");
    recoveryBuffer.save({
      docId: corrupt.id,
      baseUpdatedAt: corrupt.updatedAt,
      dirtyContent: true,
      snapshot: repBad.exportSnapshot(),
      replication: repBad.exportReplicationState(),
      title: corrupt.title,
      roomId: corrupt.roomId
    });

    // Corrupt only doc-bad directly in IndexedDB
    const rawMap = idb._databases.get("sync-documents").stores.get(DOCUMENTS_STORE_NAME).records;
    rawMap.get("doc-bad").schemaVersion = 99;

    const safeList = await store.listDocumentsSafe();
    assert.strictEqual(safeList.documents.length, 1);
    assert.strictEqual(safeList.documents[0].id, "doc-ok");
    assert.strictEqual(safeList.corruptRecords.length, 1);
    assert.strictEqual(safeList.corruptRecords[0].id, "doc-bad");
    assert.ok(rawMap.has("doc-bad"));

    const recovery = await recoverPendingDrafts({ documentStore: store, recoveryBuffer });
    assert.deepStrictEqual(recovery.recoveredIds, ["doc-ok"]);
    assert.deepStrictEqual(recovery.failedIds, ["doc-bad"]);
    assert.deepStrictEqual(recovery.corruptStoreDocIds, ["doc-bad"]);

    // Healthy doc recovered and cleared; corrupt doc buffer preserved untouched
    assert.strictEqual(recoveryBuffer.get("doc-ok"), null);
    assert.ok(recoveryBuffer.get("doc-bad"));
    const restoredHealthy = await store.getDocument("doc-ok");
    assert.strictEqual(restoredHealthy.charCount, "Healthy text".length);
    store.close();
  });

  test("7. corrupt localStorage recovery entry is preserved untouched and does not block healthy entry recovery", async () => {
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });

    const doc = await store.createDocument({ id: "doc-good-buf", title: "Good", roomId: "room-gb" });
    const rep = new ReplicaSession("site-good");
    rep.insert(0, "Recovered text");
    recoveryBuffer.save({
      docId: doc.id,
      baseUpdatedAt: doc.updatedAt,
      dirtyContent: true,
      snapshot: rep.exportSnapshot(),
      replication: rep.exportReplicationState(),
      title: doc.title,
      roomId: doc.roomId
    });

    // Inject corrupt recovery entries directly in localStorage
    storage.setItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-json`, "{invalid json");
    storage.setItem(
      `${SYNC_RECOVERY_KEY_PREFIX}doc-bad-schema`,
      JSON.stringify({ version: 99, docId: "doc-bad-schema" })
    );

    const status = recoveryBuffer.listAllWithStatus();
    assert.strictEqual(status.entries.length, 1);
    assert.strictEqual(status.entries[0].docId, "doc-good-buf");
    assert.strictEqual(status.corruptEntries.length, 2);

    // Corrupt storage keys MUST remain intact (never silently wiped)
    assert.strictEqual(storage.getItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-json`), "{invalid json");

    const rec = await recoverPendingDrafts({ documentStore: store, recoveryBuffer });
    assert.deepStrictEqual(rec.recoveredIds, ["doc-good-buf"]);
    assert.strictEqual(rec.corruptEntries.length, 2);
    assert.strictEqual(storage.getItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-json`), "{invalid json");

    const saved = await store.getDocument("doc-good-buf");
    assert.strictEqual(saved.charCount, "Recovered text".length);
    store.close();
  });

  test("8. rejects duplicate seq numbers across pendingEnvelopes and pending vs rejectedOps", () => {
    const rep = new ReplicaSession("site-seq");
    rep.insert(0, "AB");
    const snap = rep.exportSnapshot();
    const state = rep.exportReplicationState();

    // Duplicate seq inside pendingEnvelopes
    const dupPending = structuredClone(state);
    dupPending.pendingEnvelopes[1].seq = dupPending.pendingEnvelopes[0].seq;
    assert.throws(
      () => validateAndNormalizeReplicationState(dupPending, snap),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    // Duplicate seq across pendingEnvelopes and rejectedOps
    const overlapState = structuredClone(state);
    const secondEnv = overlapState.pendingEnvelopes.pop();
    secondEnv.seq = overlapState.pendingEnvelopes[0].seq;
    overlapState.rejectedOps = [
      { envelope: secondEnv, errorMessage: "Rejected", errorCode: "INVALID_BATCH" }
    ];
    assert.throws(
      () => validateAndNormalizeReplicationState(overlapState, snap),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    const candidate = new ReplicaSession("site-seq");
    assert.throws(
      () => candidate.restorePersistedState(snap, dupPending),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );
  });

  test("9. rejects self-origin inserts and causal counter inversions in persisted replication state", () => {
    const rep = new ReplicaSession("site-causal");
    rep.insert(0, "AB");
    const snap = rep.exportSnapshot();
    const state = rep.exportReplicationState();

    // Self-origin on node 1:site-causal
    const selfOrigin = structuredClone(state);
    selfOrigin.pendingEnvelopes[0].op.originId = "1:site-causal";
    assert.throws(
      () => validateAndNormalizeReplicationState(selfOrigin, snap),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    // Causal counter inversion: counter 2 pointing to future counter 5:site-causal
    const inverted = structuredClone(state);
    inverted.pendingEnvelopes[1].op.originId = "5:site-causal";
    assert.throws(
      () => validateAndNormalizeReplicationState(inverted, snap),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );
  });

  test("10. rejects snapshot vs pendingEnvelopes desynchronization for both inserts and deletes", () => {
    // 10a. Pending insert op missing from expectedSnapshot
    const repA = new ReplicaSession("site-desync");
    repA.insert(0, "A");
    const snapOne = repA.exportSnapshot();
    repA.insert(1, "B");
    const stateTwo = repA.exportReplicationState();

    assert.throws(
      () => validateAndNormalizeReplicationState(stateTwo, snapOne),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    // 10b. Pending delete targets a node that is NOT marked deleted in expectedSnapshot
    const repB = new ReplicaSession("site-desync-del");
    repB.insert(0, "Z");
    const snapUndeleted = repB.exportSnapshot();
    repB.delete(0, 1);
    const stateWithDelete = repB.exportReplicationState();

    assert.throws(
      () => validateAndNormalizeReplicationState(stateWithDelete, snapUndeleted),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );
  });

  test("11. same-document concurrent updateContent / updateMetadata serialize deterministically without corruption or queue stall", async () => {
    const idb = createPersistentIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });
    const doc = await store.createDocument({ id: "doc-serial", title: "Initial", roomId: "room-ser" });

    const rep1 = new ReplicaSession("site-s");
    rep1.insert(0, "First");
    const rep2 = new ReplicaSession("site-s");
    rep2.insert(0, "Second Final");

    idb.setPutDelayMs(15);
    const p1 = store.updateContent(doc.id, {
      snapshot: rep1.exportSnapshot(),
      replication: rep1.exportReplicationState()
    });
    const p2 = store.updateMetadata(doc.id, { title: "Updated Title" });
    const p3 = store.updateContent(doc.id, {
      snapshot: rep2.exportSnapshot(),
      replication: rep2.exportReplicationState()
    });

    await Promise.all([p1, p2, p3]);
    idb.setPutDelayMs(0);

    const finalDoc = await store.getDocument(doc.id);
    assert.strictEqual(finalDoc.title, "Updated Title");
    const check = new ReplicaSession("site-s");
    check.restorePersistedState(finalDoc.snapshot, finalDoc.replication);
    assert.strictEqual(check.getText(), "Second Final");

    // Failed write must reject cleanly without stalling subsequent queued writes
    idb.setFailOnPut(true);
    await assert.rejects(() => store.updateMetadata(doc.id, { title: "Fail" }), /Simulated IDB put failure/);
    const afterFail = await store.updateMetadata(doc.id, { title: "Recovered After Failure" });
    assert.strictEqual(afterFail.title, "Recovered After Failure");
    store.close();
  });

  test("12. independent docId writes remain concurrent while hasInFlightWrites and waitForIdle track every active write", async () => {
    const idb = createPersistentIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });

    await store.createDocument({ id: "doc-slow", title: "Slow", roomId: "room-slow" });
    await store.createDocument({ id: "doc-fast", title: "Fast", roomId: "room-fast" });

    const completionOrder = [];
    idb.setPutDelayMs(45, "doc-slow");
    const pSlow = store.updateMetadata("doc-slow", { title: "Slow Done" }).then(() => {
      completionOrder.push("doc-slow");
    });

    idb.setPutDelayMs(0, "doc-fast");
    const pFast = store.updateMetadata("doc-fast", { title: "Fast Done" }).then(() => {
      completionOrder.push("doc-fast");
    });

    assert.strictEqual(store.hasInFlightWrites(), true);
    await pFast;
    // Fast independent document finished while slow doc write is still queued/running
    assert.deepStrictEqual(completionOrder, ["doc-fast"]);
    assert.strictEqual(store.hasInFlightWrites(), true);

    await store.waitForIdle();
    await pSlow;
    idb.setPutDelayMs(0, "doc-slow");
    assert.strictEqual(store.hasInFlightWrites(), false);
    assert.deepStrictEqual(completionOrder, ["doc-fast", "doc-slow"]);
    store.close();
  });

  test("13. bounded ackedOpIds compaction preserves unacked ops, survives reload, and reconciles cleanly", () => {
    const session = new ReplicaSession("site-compact");
    const totalOps = DEFAULT_MAX_TRACKED_ACKED_OP_IDS + 250;

    // Insert in chunks and ACK all operations
    const ackedIds = [];
    for (let i = 0; i < totalOps; i += 1) {
      session.insert(i, "x");
    }
    for (const env of session.getUnacknowledgedOutbound()) {
      ackedIds.push(env.opId);
    }
    session.acknowledgeOperations(ackedIds);

    // Add 3 new unacknowledged operations AFTER exceeding the ACK bound
    session.insert(totalOps, "N");
    session.insert(totalOps + 1, "E");
    session.insert(totalOps + 2, "W");

    const exported = session.exportReplicationState();
    assert.strictEqual(exported.ackedOpIds.length, DEFAULT_MAX_TRACKED_ACKED_OP_IDS);
    assert.strictEqual(exported.pendingEnvelopes.length, 3);
    assert.strictEqual(exported.ackedOpIds.includes(ackedIds[0]), false);
    assert.strictEqual(exported.ackedOpIds.includes(ackedIds[ackedIds.length - 1]), true);

    const snap = session.exportSnapshot();
    const normalized = validateAndNormalizeReplicationState(exported, snap);
    assert.strictEqual(normalized.ackedOpIds.length, DEFAULT_MAX_TRACKED_ACKED_OP_IDS);
    assert.strictEqual(normalized.pendingEnvelopes.length, 3);

    // Restore on fresh session and reconcile against remote server that received only the ACKed ops
    const serverReplica = new ReplicaSession("server-view");
    for (const env of session.getOutboundLog().slice(0, totalOps)) {
      serverReplica.receive(env);
    }
    assert.strictEqual(serverReplica.getText().length, totalOps);

    const restored = new ReplicaSession("site-compact");
    restored.restorePersistedState(snap, exported);
    const summary = restored.reconcileWithRemoteSnapshot(serverReplica.exportSnapshot());
    assert.strictEqual(summary.pendingToSendCount, 3);
    assert.strictEqual(restored.getText().length, totalOps + 3);
    assert.ok(restored.getText().endsWith("NEW"));

    // Flush the 3 surviving offline ops to the remote replica and confirm zero duplication of compacted ACKs
    for (const pendingEnv of restored.getUnacknowledgedOutbound()) {
      serverReplica.receive(pendingEnv);
    }
    assert.strictEqual(serverReplica.getText(), restored.getText());
    assert.strictEqual(serverReplica.getText().length, totalOps + 3);
  });

  test("14. real Home navigation via shell controller detaches session, persists snapshot + replication, clears recovery buffer, and reopens intact", async () => {
    const dom = createDomHarness();
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });
    let closedTransport = false;
    let cachedDocs = [];
    const workspaceErrors = [];

    const doc = await store.createDocument({ id: "doc-home-nav", title: "Home Nav Doc", roomId: "room-home" });

    let shell = null;
    let controller = null;

    const refreshLists = async ({ preserveError = false } = {}) => {
      const safe = await store.listDocumentsSafe();
      cachedDocs = safe.documents;
      if (!preserveError && safe.corruptRecords.length === 0) {
        workspaceErrors.length = 0;
      }
    };

    controller = createDocumentSessionController({
      elements: dom.elements,
      documentStore: store,
      recoveryBuffer,
      getCurrentView: () => shell.getCurrentView(),
      onNavigate: (view) => shell.navigateTo(view),
      onDiagnosticsSetOpen: () => {},
      onDiagnosticsUpdate: () => {},
      onWorkspaceError: (msg) => {
        if (msg) workspaceErrors.push(msg);
      },
      onRefreshWorkspaceLists: refreshLists,
      collaboration: createCollaborationStub({
        transport: {
          close: async () => {
            closedTransport = true;
          }
        }
      })
    });

    shell = createShellController({
      elements: dom.elements,
      getDocs: () => cachedDocs,
      getActiveDoc: () => controller.getActiveDoc(),
      isDiagnosticsOpen: () => false,
      onCloseDiagnostics: () => {},
      onWorkspaceViewEntered: () => {
        void controller.enterWorkspaceView();
      },
      onCreateNewDocument: () => {
        void controller.createNewDocument();
      },
      onOpenDocument: (docId) => {
        void controller.openDocumentById(docId);
      },
      onResizeEditor: () => controller.resizeEditorTextarea()
    });

    try {
      await controller.openDocumentById(doc.id);
      assert.strictEqual(shell.getCurrentView(), "editor");
      assert.strictEqual(controller.getActiveDoc().id, doc.id);

      // Edit offline before autosave debounce fires
      dom.elements.textarea.value = "Edited before Home click";
      dom.elements.textarea.dispatch("input", { isComposing: false });
      assert.ok(controller.getActiveAutosave().hasPendingChanges());
      assert.ok(recoveryBuffer.get(doc.id));

      // Click actual Home navigation button in shell controller
      dom.elements.navHomeBtn.dispatch("click");
      assert.strictEqual(shell.getCurrentView(), "home");

      // Wait for async detach + workspace refresh triggered by navigation
      await new Promise((r) => setTimeout(r, 40));

      assert.strictEqual(controller.getActiveDoc(), null);
      assert.strictEqual(controller.getActiveAutosave(), null);
      assert.strictEqual(closedTransport, true);
      assert.strictEqual(recoveryBuffer.get(doc.id), null);
      assert.deepStrictEqual(workspaceErrors, []);
      assert.strictEqual(cachedDocs[0].charCount, "Edited before Home click".length);

      // Reopen the document from Home and verify text + pending replication ops survive
      await controller.openDocumentById(doc.id);
      assert.strictEqual(shell.getCurrentView(), "editor");
      assert.strictEqual(dom.elements.textarea.value, "Edited before Home click");
      assert.strictEqual(
        controller.getReplica().getUnacknowledgedOutbound().length,
        "Edited before Home click".length
      );
    } finally {
      await controller.disposeActiveSessionWithoutSaving();
      store.close();
      dom.teardown();
    }
  });

  test("15. Home navigation persistence failure preserves error banner and recoveryBuffer, then reopening recovers draft intact", async () => {
    const dom = createDomHarness();
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const store = createDocumentStore({ indexedDB: idb });
    const recoveryBuffer = createRecoveryBuffer({ storage });
    let cachedDocs = [];
    const workspaceErrors = [];

    const doc = await store.createDocument({ id: "doc-home-fail", title: "Home Fail", roomId: "room-hf" });

    let shell = null;
    let controller = null;

    const refreshLists = async ({ preserveError = false } = {}) => {
      const safe = await store.listDocumentsSafe();
      cachedDocs = safe.documents;
      if (!preserveError && safe.corruptRecords.length === 0) {
        workspaceErrors.length = 0;
      }
    };

    controller = createDocumentSessionController({
      elements: dom.elements,
      documentStore: store,
      recoveryBuffer,
      getCurrentView: () => shell.getCurrentView(),
      onNavigate: (view) => shell.navigateTo(view),
      onDiagnosticsSetOpen: () => {},
      onDiagnosticsUpdate: () => {},
      onWorkspaceError: (msg) => {
        if (msg) workspaceErrors.push(msg);
      },
      onRefreshWorkspaceLists: refreshLists,
      collaboration: createCollaborationStub()
    });

    shell = createShellController({
      elements: dom.elements,
      getDocs: () => cachedDocs,
      getActiveDoc: () => controller.getActiveDoc(),
      isDiagnosticsOpen: () => false,
      onCloseDiagnostics: () => {},
      onWorkspaceViewEntered: () => {
        void controller.enterWorkspaceView();
      },
      onCreateNewDocument: () => {
        void controller.createNewDocument();
      },
      onOpenDocument: (docId) => {
        void controller.openDocumentById(docId);
      },
      onResizeEditor: () => controller.resizeEditorTextarea()
    });

    try {
      await controller.openDocumentById(doc.id);
      dom.elements.textarea.value = "Draft surviving Home fail";
      dom.elements.textarea.dispatch("input", { isComposing: false });

      // Inject IndexedDB persistence failure on detach when user navigates Home
      idb.setFailOnPut(true);
      dom.elements.navHomeBtn.dispatch("click");
      await new Promise((r) => setTimeout(r, 40));

      // Detach error banner was NOT wiped by refreshWorkspaceLists, and recoveryBuffer retained snapshot + replication
      assert.ok(workspaceErrors.length > 0);
      const retained = recoveryBuffer.get(doc.id);
      assert.ok(retained);
      assert.strictEqual(retained.dirtyContent, true);
      assert.strictEqual(retained.replication.pendingEnvelopes.length, "Draft surviving Home fail".length);

      // User immediately clicks document card on Home to reopen without refreshing browser
      await controller.openDocumentById(doc.id);
      assert.strictEqual(shell.getCurrentView(), "editor");
      assert.strictEqual(dom.elements.textarea.value, "Draft surviving Home fail");
      assert.strictEqual(
        controller.getReplica().getUnacknowledgedOutbound().length,
        "Draft surviving Home fail".length
      );
      assert.strictEqual(recoveryBuffer.get(doc.id), null);

      const persisted = await store.getDocument(doc.id);
      assert.strictEqual(persisted.charCount, "Draft surviving Home fail".length);
    } finally {
      await controller.disposeActiveSessionWithoutSaving();
      store.close();
      dom.teardown();
    }
  });
});
