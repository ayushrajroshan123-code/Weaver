import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import {
  createDocumentStore,
  DOCUMENTS_STORE_NAME
} from "../frontend/document-store.js";
import {
  createRecoveryBuffer,
  SYNC_RECOVERY_KEY_PREFIX
} from "../frontend/recovery-buffer.js";
import { createDocumentSessionController } from "../frontend/core/document-session.js";
import { createShellController } from "../frontend/ui/shell.js";
import { createWorkspaceUiController } from "../frontend/ui/workspace-ui.js";

function createDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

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

/**
 * Deterministic barrier-controlled IDBFactory shim for reproducing exact concurrency races
 * and persistent failure regimes without timing sleeps.
 */
function createBarrierIndexedDB() {
  const databases = new Map();
  let failPuts = false;
  let failNextPutCount = 0;
  let failGets = false;
  let failNextGetCount = 0;
  let putGate = null;
  let putGateStarted = null;
  let getGate = null;
  let getGateStarted = null;
  const putLog = [];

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
    _putLog: putLog,
    setFailAllPuts(flag) {
      failPuts = Boolean(flag);
    },
    setFailNextPuts(count) {
      failNextPutCount = Number(count) || 0;
    },
    setFailAllGets(flag) {
      failGets = Boolean(flag);
    },
    setFailNextGets(count) {
      failNextGetCount = Number(count) || 0;
    },
    holdNextPut() {
      putGate = createDeferred();
      putGateStarted = createDeferred();
      const gate = putGate;
      const started = putGateStarted;
      return {
        started: started.promise,
        release: () => {
          if (putGate === gate) putGate = null;
          gate.resolve();
        },
        fail: (err) => {
          if (putGate === gate) putGate = null;
          gate.reject(err);
        }
      };
    },
    holdNextGet() {
      getGate = createDeferred();
      getGateStarted = createDeferred();
      const gate = getGate;
      const started = getGateStarted;
      return {
        started: started.promise,
        release: () => {
          if (getGate === gate) getGate = null;
          gate.resolve();
        }
      };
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
            const runOp = (fn, gateInfo = null) => {
              if (!txRef) {
                throw new Error("Transaction required for object store operation");
              }
              txRef._pendingOps += 1;
              const req = { result: undefined, error: null, onsuccess: null, onerror: null };
              const exec = async () => {
                if (txRef._aborted) return;
                if (gateInfo?.gate) {
                  gateInfo.started?.resolve();
                  try {
                    await gateInfo.gate.promise;
                  } catch (gateErr) {
                    req.error = gateErr;
                    txRef.error = gateErr;
                    txRef._aborted = true;
                    req.onerror?.();
                    txRef.onerror?.();
                    return;
                  }
                }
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
              queueMicrotask(() => {
                void exec();
              });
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
              get: (key) => {
                const gateInfo = getGate ? { gate: getGate, started: getGateStarted } : null;
                if (gateInfo) {
                  getGate = null;
                  getGateStarted = null;
                }
                return runOp(() => {
                  if (failNextGetCount > 0) {
                    failNextGetCount -= 1;
                    throw new Error("Injected single IDB get failure");
                  }
                  if (failGets) {
                    throw new Error("Persistent IDB get failure");
                  }
                  return structuredClone(storeData.records.get(key));
                }, gateInfo);
              },
              getAll: () => runOp(() => Array.from(storeData.records.values()).map((r) => structuredClone(r))),
              add: (val) =>
                runOp(() => {
                  if (failNextPutCount > 0) {
                    failNextPutCount -= 1;
                    throw new Error("Injected IDB add failure");
                  }
                  if (failPuts) {
                    throw new Error("Persistent IDB put/add failure");
                  }
                  const key = val[storeData.keyPath];
                  if (storeData.records.has(key)) throw new Error("Key already exists");
                  storeData.records.set(key, structuredClone(val));
                  return key;
                }),
              put: (val) => {
                const gateInfo = putGate ? { gate: putGate, started: putGateStarted } : null;
                if (gateInfo) {
                  putGate = null;
                  putGateStarted = null;
                }
                return runOp(() => {
                  if (failNextPutCount > 0) {
                    failNextPutCount -= 1;
                    throw new Error("Injected single IDB put failure");
                  }
                  if (failPuts) {
                    throw new Error("Persistent IDB put failure");
                  }
                  const key = val[storeData.keyPath];
                  putLog.push({ id: key, updatedAt: val.updatedAt, charCount: val.charCount });
                  storeData.records.set(key, structuredClone(val));
                  return key;
                }, gateInfo);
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

/**
 * Wires real `createDocumentSessionController`, `createShellController`, and
 * `createWorkspaceUiController` identically to `frontend/main.js`.
 */
function createAppHarness({ idb = createBarrierIndexedDB(), storage = createMemoryStorage() } = {}) {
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
      className: "",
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
      blur() {},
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
      querySelectorAll() {
        return [];
      },
      closest() {
        return null;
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

  const prevWindow = globalThis.window;
  const prevDocument = globalThis.document;
  globalThis.window = mockWindow;
  globalThis.document = mockDocument;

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
    sidebar: makeElement(),
    sidebarBackdrop: makeElement(),
    sidebarToggleBtn: makeElement(),
    sidebarToggleLabel: makeElement(),
    mobileMenuBtn: makeElement(),
    mobileDrawerCloseBtn: makeElement(),
    navHomeBrandBtn: makeElement(),
    navHomeBtn: makeElement(),
    navDocumentsBtn: makeElement(),
    sidebarNewDocBtn: makeElement(),
    sidebarSearchBtn: makeElement(),
    sidebarRecentList: makeElement(),
    sidebarRecentEmpty: makeElement(),
    homeNewDocBtn: makeElement(),
    homeEmptyNewDocBtn: makeElement(),
    homeErrorBanner: makeElement({ hidden: true }),
    homeLoadingState: makeElement({ hidden: true }),
    homeEmptyState: makeElement({ hidden: true }),
    homeDocList: makeElement({ hidden: true }),
    homeViewAllBtn: makeElement(),
    docsNewDocBtn: makeElement(),
    docsEmptyNewDocBtn: makeElement(),
    docsSearchInput: makeElement(),
    docsClearSearchBtn: makeElement(),
    docsSortSelect: makeElement({ value: "updated_desc" }),
    docsErrorBanner: makeElement({ hidden: true }),
    docsEmptyState: makeElement({ hidden: true }),
    docsNoResultsState: makeElement({ hidden: true }),
    docsResetSearchBtn: makeElement(),
    docsTableShell: makeElement({ hidden: true }),
    docsLibraryList: makeElement(),
    homeView: makeElement(),
    documentsView: makeElement({ hidden: true }),
    editorView: makeElement({ hidden: true })
  };

  const store = createDocumentStore({ indexedDB: idb });
  const recoveryBuffer = createRecoveryBuffer({ storage });
  let isMutating = false;
  let siteCounter = 0;

  let shell = null;
  let workspaceUi = null;
  let documentSession = null;

  const collaborationStub = {
    transportCloseCalls: 0,
    joinButtonsDisabled: false,
    detachTransport: () => ({
      close: async () => {
        collaborationStub.transportCloseCalls += 1;
      }
    }),
    clearConflictPrompt: () => {},
    clearJoinDuplicatePrompts: () => {},
    setClipboardFeedback: () => {},
    setRoomDisplay: () => {},
    setCollabPhase: () => {},
    setConnectionControlsState: () => {},
    ensureValidSiteId: () => {
      siteCounter += 1;
      return `site-test-${siteCounter}`;
    },
    setSiteId: () => {},
    setConnectionPanelOpen: () => {},
    connect: async () => {},
    setJoinButtonsDisabled: (flag) => {
      collaborationStub.joinButtonsDisabled = Boolean(flag);
    },
    setHomeJoinFeedback: () => {},
    clearPendingInvite: () => {},
    hideHomeJoinBar: () => {}
  };

  documentSession = createDocumentSessionController({
    elements,
    documentStore: store,
    recoveryBuffer,
    getCurrentView: () => shell.getCurrentView(),
    onNavigate: (view) => shell.navigateTo(view),
    onDiagnosticsSetOpen: () => {},
    onDiagnosticsUpdate: () => {},
    onWorkspaceError: (msg) => workspaceUi.setWorkspaceError(msg),
    onRefreshWorkspaceLists: (opts) => workspaceUi.refreshWorkspaceLists(opts),
    collaboration: collaborationStub
  });

  workspaceUi = createWorkspaceUiController({
    elements,
    documentStore: store,
    recoveryBuffer,
    getActiveDoc: () => documentSession.getActiveDoc(),
    getActiveAutosave: () => documentSession.getActiveAutosave(),
    getIsMutating: () => isMutating,
    setIsMutating: (next) => {
      isMutating = next;
    },
    ensureStartupRecovery: () => documentSession.ensureStartupRecovery(),
    onCreateNewDocument: () => documentSession.createNewDocument(),
    onOpenDocument: (docId) => documentSession.openDocumentById(docId),
    onOpenRenameDialog: () => {},
    onOpenDeleteDialog: () => {},
    onRenderSidebarRecentDocuments: (docs) => shell.renderSidebarRecentDocuments(docs),
    onRenderInviteBanner: () => {}
  });

  shell = createShellController({
    elements,
    getDocs: () => workspaceUi.getCachedDocuments(),
    getActiveDoc: () => documentSession.getActiveDoc(),
    isDiagnosticsOpen: () => false,
    onCloseDiagnostics: () => {},
    onWorkspaceViewEntered: () => {
      void documentSession.enterWorkspaceView();
    },
    onCreateNewDocument: () => {
      void documentSession.createNewDocument();
    },
    onOpenDocument: (docId) => {
      void documentSession.openDocumentById(docId);
    },
    onResizeEditor: () => documentSession.resizeEditorTextarea()
  });

  const teardown = async () => {
    await documentSession.disposeActiveSessionWithoutSaving();
    store.close();
    if (prevWindow === undefined) delete globalThis.window;
    else globalThis.window = prevWindow;
    if (prevDocument === undefined) delete globalThis.document;
    else globalThis.document = prevDocument;
  };

  return {
    idb,
    storage,
    store,
    recoveryBuffer,
    elements,
    shell,
    workspaceUi,
    documentSession,
    collaborationStub,
    teardown
  };
}

describe("Stage 5 Step 4.2 — Session Transition Serialization & Error Integration", () => {
  test("1. Home navigation followed immediately by reopening the same document awaits pending detach write before reading", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-race-a", title: "Race A", roomId: "room-ra" });
      await app.documentSession.openDocumentById(docA.id);

      // Edit offline inside editor before autosave debounce fires
      app.elements.textarea.value = "Committed via barrier flush";
      app.elements.textarea.dispatch("input", { isComposing: false });
      assert.ok(app.recoveryBuffer.get(docA.id));

      // Arm barrier on IDB put so Home detach write stays in-flight
      const putBarrier = app.idb.holdNextPut();
      const homePromise = app.documentSession.enterWorkspaceView();
      await putBarrier.started;

      // Immediately trigger reopen of the SAME doc while Home detach write is still paused
      const reopenPromise = app.documentSession.openDocumentById(docA.id);
      assert.strictEqual(app.documentSession.getActiveDoc(), null);

      // Release the detach write barrier cleanly and await both transitions
      putBarrier.release();
      await Promise.all([homePromise, reopenPromise]);

      // Reopened document must hold committed text & replication ops from the finished detach, with buffer cleared
      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.documentSession.getActiveDoc().id, docA.id);
      assert.strictEqual(app.elements.textarea.value, "Committed via barrier flush");
      assert.strictEqual(
        app.documentSession.getReplica().getUnacknowledgedOutbound().length,
        "Committed via barrier flush".length
      );
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);

      const stored = await app.store.getDocument(docA.id);
      assert.strictEqual(stored.charCount, "Committed via barrier flush".length);
    } finally {
      await app.teardown();
    }
  });

  test("2. Rapid switching between documents A, B, and C activates only C without leaving multiple sessions or stale overwrites", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-sw-a", title: "Switch A", roomId: "room-sa" });
      const docB = await app.store.createDocument({ id: "doc-sw-b", title: "Switch B", roomId: "room-sb" });
      const docC = await app.store.createDocument({ id: "doc-sw-c", title: "Switch C", roomId: "room-sc" });

      const repC = new ReplicaSession("site-c");
      repC.insert(0, "Content C");
      await app.store.updateContent(docC.id, {
        snapshot: repC.exportSnapshot(),
        replication: repC.exportReplicationState()
      });

      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Edited on A";
      app.elements.textarea.dispatch("input", { isComposing: false });

      // Hold A's detach flush while firing rapid switches B then C
      const barrier = app.idb.holdNextPut();
      const openB = app.documentSession.openDocumentById(docB.id);
      const openC = app.documentSession.openDocumentById(docC.id);
      await barrier.started;
      barrier.release();

      await Promise.all([openB, openC]);

      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.documentSession.getActiveDoc().id, docC.id);
      assert.strictEqual(app.elements.textarea.value, "Content C");

      // A's offline edit must still have flushed cleanly and cleared recovery buffer
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);
      const persistedA = await app.store.getDocument(docA.id);
      assert.strictEqual(persistedA.charCount, "Edited on A".length);
    } finally {
      await app.teardown();
    }
  });

  test("3. Repeated Home navigation during an existing detach does not double-flush or clear active errors", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-rep-home", title: "Repeat Home", roomId: "room-rh" });
      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Home double click";
      app.elements.textarea.dispatch("input", { isComposing: false });

      const putCountBefore = app.idb._putLog.length;
      const barrier = app.idb.holdNextPut();
      const h1 = app.documentSession.enterWorkspaceView();
      await barrier.started;

      // Dispatch second and third Home navigations while first detach write is mid-flight
      const h2 = app.documentSession.enterWorkspaceView();
      const d1 = app.documentSession.detachCurrentSession();

      barrier.release();
      const results = await Promise.all([h1, h2, d1]);

      assert.deepStrictEqual(results.map((r) => r.ok), [true, true, true]);
      assert.strictEqual(app.idb._putLog.length - putCountBefore, 1);
      assert.strictEqual(app.documentSession.getActiveDoc(), null);
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);
    } finally {
      await app.teardown();
    }
  });

  test("4. Creating a new document while previous session is detaching serializes cleanly behind detach persistence", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-before-new", title: "Old Doc", roomId: "room-bn" });
      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Saved before new doc";
      app.elements.textarea.dispatch("input", { isComposing: false });

      const barrier = app.idb.holdNextPut();
      const homeNav = app.documentSession.enterWorkspaceView();
      await barrier.started;

      // User clicks New Document while docA's detach write is suspended
      const createPromise = app.documentSession.createNewDocument();
      assert.strictEqual(app.documentSession.getActiveDoc(), null);

      barrier.release();
      await Promise.all([homeNav, createPromise]);

      const active = app.documentSession.getActiveDoc();
      assert.ok(active);
      assert.notStrictEqual(active.id, docA.id);
      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.elements.textarea.value, "");

      const persistedA = await app.store.getDocument(docA.id);
      assert.strictEqual(persistedA.charCount, "Saved before new doc".length);
    } finally {
      await app.teardown();
    }
  });

  test("5. Opening a collaboration room document while previous session is detaching preserves previous edits and activates room doc", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-before-room", title: "Pre-Room", roomId: "room-pr" });
      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Flushed before room join";
      app.elements.textarea.dispatch("input", { isComposing: false });

      const barrier = app.idb.holdNextPut();
      const homeNav = app.documentSession.enterWorkspaceView();
      await barrier.started;

      const roomPromise = app.documentSession.createAndOpenRoomDocument("shared-room-42");
      barrier.release();
      await Promise.all([homeNav, roomPromise]);

      const active = app.documentSession.getActiveDoc();
      assert.ok(active);
      assert.strictEqual(active.roomId, "shared-room-42");
      assert.strictEqual(app.shell.getCurrentView(), "editor");

      const persistedA = await app.store.getDocument(docA.id);
      assert.strictEqual(persistedA.charCount, "Flushed before room join".length);
    } finally {
      await app.teardown();
    }
  });

  test("6. Switching documents when previous document persistence fails retains previous recoveryBuffer and surfaces error cleanly", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-fail-sw-a", title: "Switch Fail A", roomId: "room-fsa" });
      const docB = await app.store.createDocument({ id: "doc-fail-sw-b", title: "Switch Fail B", roomId: "room-fsb" });

      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Unflushed offline draft A";
      app.elements.textarea.dispatch("input", { isComposing: false });

      // Fail next IDB put during switch to docB
      app.idb.setFailNextPuts(1);
      await app.documentSession.openDocumentById(docB.id);

      assert.strictEqual(app.documentSession.getActiveDoc().id, docB.id);
      const retainedA = app.recoveryBuffer.get(docA.id);
      assert.ok(retainedA);
      assert.strictEqual(retainedA.dirtyContent, true);
      assert.strictEqual(retainedA.replication.pendingEnvelopes.length, "Unflushed offline draft A".length);

      // Returning Home surfaces unresolved storage error for docA
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Could not finish saving previous document/);
    } finally {
      await app.teardown();
    }
  });

  test("7 & 8. Reopening after detach AND recovery failures preserves text/title/ops/error status, then persists cleanly once storage recovers", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.store.createDocument({ id: "doc-persist-fail", title: "Original Title", roomId: "room-pf" });
      await app.documentSession.openDocumentById(docA.id);

      // Edit BOTH title and offline text
      app.elements.documentTitleInput.value = "Renamed Draft Title";
      app.elements.documentTitleInput.dispatch("input");
      app.elements.textarea.value = "Persistent failure survival";
      app.elements.textarea.dispatch("input", { isComposing: false });

      // Enable persistent IDB put failures
      app.idb.setFailAllPuts(true);
      await app.documentSession.enterWorkspaceView();

      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.ok(app.recoveryBuffer.get(docA.id));

      // Reopen docA while IDB writes CONTINUE to fail
      await app.documentSession.openDocumentById(docA.id);

      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.documentSession.getActiveDoc().id, docA.id);
      assert.strictEqual(app.elements.textarea.value, "Persistent failure survival");
      assert.strictEqual(app.elements.documentTitleInput.value, "Renamed Draft Title");
      assert.strictEqual(
        app.documentSession.getReplica().getUnacknowledgedOutbound().length,
        "Persistent failure survival".length
      );
      const siteBefore = app.documentSession.getReplica().getSiteId();

      // Must NOT report document as saved and MUST keep recoveryBuffer intact
      assert.notStrictEqual(app.elements.saveStatusLabel.textContent, "Saved to browser");
      assert.ok(app.elements.saveStatusLabel.className.includes("save-status-error"));
      assert.ok(app.documentSession.getActiveAutosave().hasPendingChanges());
      assert.ok(app.recoveryBuffer.get(docA.id));

      // Storage becomes available again -> flush persists complete coherent state & clears recoveryBuffer
      app.idb.setFailAllPuts(false);
      const flushResult = await app.documentSession.getActiveAutosave().flush();
      assert.strictEqual(flushResult.ok, true);
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);
      assert.strictEqual(app.elements.saveStatusLabel.textContent, "Saved to browser");
      assert.ok(app.elements.saveStatusLabel.className.includes("save-status-saved"));

      // Navigating Home now shows clean workspace banner with updated docA metadata
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, true);

      const saved = await app.store.getDocument(docA.id);
      assert.strictEqual(saved.title, "Renamed Draft Title");
      assert.strictEqual(saved.charCount, "Persistent failure survival".length);
      assert.strictEqual(saved.replication.siteId, siteBefore);
      assert.strictEqual(saved.replication.pendingEnvelopes.length, "Persistent failure survival".length);
    } finally {
      await app.teardown();
    }
  });

  test("9 & 10. Real WorkspaceUi + Shell controllers preserve detach errors & corruption warnings across Home/Documents/Editor navigation", async () => {
    const app = createAppHarness();
    try {
      const healthy = await app.store.createDocument({ id: "doc-ui-ok", title: "UI Healthy", roomId: "room-uo" });
      const bad = await app.store.createDocument({ id: "doc-ui-bad", title: "UI Corrupt", roomId: "room-ub" });

      // Corrupt one IDB record and one localStorage entry before startup recovery runs
      const records = app.idb._databases.get("sync-documents").stores.get(DOCUMENTS_STORE_NAME).records;
      records.get(bad.id).schemaVersion = 999;
      app.storage.setItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-ls`, "{corrupt json");

      await app.workspaceUi.refreshWorkspaceLists();
      assert.strictEqual(app.workspaceUi.getCachedDocuments().length, 1);
      assert.strictEqual(app.workspaceUi.getCachedDocuments()[0].id, healthy.id);
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.strictEqual(app.elements.docsErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Skipped 1 corrupted local document record/);
      assert.strictEqual(app.storage.getItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-ls`), "{corrupt json");

      // Navigate into healthy doc, then return Home via Documents button: corruption warning remains discoverable
      await app.documentSession.openDocumentById(healthy.id);
      assert.strictEqual(app.shell.getCurrentView(), "editor");

      // Also edit healthy doc and fail detach on Documents click -> both detach error & corrupt count preserved!
      app.elements.textarea.value = "Healthy edit failing detach";
      app.elements.textarea.dispatch("input", { isComposing: false });
      app.idb.setFailNextPuts(1);

      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.strictEqual(app.elements.docsErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Could not finish saving previous document/);
      assert.match(app.elements.homeErrorBanner.textContent, /skipped 1 corrupted local document record/i);

      // Click actual Documents tab in shell controller without saving healthy doc -> unresolved warnings persist
      app.elements.navDocumentsBtn.dispatch("click");
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.shell.getCurrentView(), "documents");
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.strictEqual(app.elements.docsErrorBanner.hidden, false);
      assert.strictEqual(app.storage.getItem(`${SYNC_RECOVERY_KEY_PREFIX}doc-corrupt-ls`), "{corrupt json");
      assert.ok(records.has(bad.id));

      // Reopen & commit healthy doc cleanly -> detach error clears, corrupt IDB/localStorage warnings remain visible
      await app.documentSession.openDocumentById(healthy.id);
      assert.strictEqual(app.recoveryBuffer.get(healthy.id), null);
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.doesNotMatch(app.elements.homeErrorBanner.textContent, /Could not finish saving previous document/);
      assert.match(app.elements.homeErrorBanner.textContent, /skipped 1 corrupted local document record/i);

      // Even if healthy IDB corruption were resolved, corrupt localStorage warning persists across Home/Documents
      records.delete(bad.id);
      await app.documentSession.openDocumentById(healthy.id);
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /corrupted recovery data/i);
    } finally {
      await app.teardown();
    }
  });

  test("11. Transition failure during openDocumentById does not poison transition queue or block subsequent navigation", async () => {
    const app = createAppHarness();
    try {
      const docGood = await app.store.createDocument({ id: "doc-good-after-fail", title: "Good Doc", roomId: "room-gaf" });
      const repGood = new ReplicaSession("site-gaf");
      repGood.insert(0, "Good content intact");
      await app.store.updateContent(docGood.id, {
        snapshot: repGood.exportSnapshot(),
        replication: repGood.exportReplicationState()
      });

      // Force get() failure when trying to open missing/unreadable document
      app.idb.setFailNextGets(1);
      await app.documentSession.openDocumentById("doc-fails-load");
      assert.strictEqual(app.shell.getCurrentView(), "home");
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Could not open document/);

      // Subsequent navigation to valid document succeeds immediately with clean editor state
      await app.documentSession.openDocumentById(docGood.id);
      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.documentSession.getActiveDoc().id, docGood.id);
      assert.strictEqual(app.elements.textarea.value, "Good content intact");

      // Navigating Home afterwards clears the transient open error
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, true);
    } finally {
      await app.teardown();
    }
  });
});
