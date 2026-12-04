import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { createDocumentStore } from "../frontend/document-store.js";
import { createRecoveryBuffer } from "../frontend/recovery-buffer.js";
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
        },
        fail: (err) => {
          if (getGate === gate) getGate = null;
          gate.reject(err);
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
                    throw new Error("Injected IDB get failure");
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
                    throw new Error("Persistent IDB add failure");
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
                    throw new Error("Injected IDB put failure");
                  }
                  if (failPuts) {
                    throw new Error("Persistent IDB put failure");
                  }
                  const key = val[storeData.keyPath];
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

function createAppHarness({ idb = createBarrierIndexedDB(), storage = createMemoryStorage() } = {}) {
  const windowListeners = new Map();
  const documentListeners = new Map();
  const traceLog = [];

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

  const baseStore = createDocumentStore({ indexedDB: idb });
  // Wrap store methods cleanly to record exact concurrency execution order without altering semantics
  const store = {
    ...baseStore,
    async createDocument(initial) {
      traceLog.push(`store:create:start:${initial?.roomId ?? "default"}`);
      try {
        const res = await baseStore.createDocument(initial);
        traceLog.push(`store:create:end:${res.id}`);
        return res;
      } catch (err) {
        traceLog.push(`store:create:err`);
        throw err;
      }
    },
    async getDocument(id) {
      traceLog.push(`store:get:start:${id}`);
      try {
        const res = await baseStore.getDocument(id);
        traceLog.push(`store:get:end:${id}`);
        return res;
      } catch (err) {
        traceLog.push(`store:get:err:${id}`);
        throw err;
      }
    },
    async updateContent(id, payload) {
      traceLog.push(`store:updateContent:start:${id}`);
      try {
        const res = await baseStore.updateContent(id, payload);
        traceLog.push(`store:updateContent:end:${id}`);
        return res;
      } catch (err) {
        traceLog.push(`store:updateContent:err:${id}`);
        throw err;
      }
    }
  };

  const recoveryBuffer = createRecoveryBuffer({ storage });
  let isMutating = false;
  let siteCounter = 0;

  let shell = null;
  let workspaceUi = null;
  let documentSession = null;

  const collaborationStub = {
    detachTransport: () => null,
    clearConflictPrompt: () => {},
    clearJoinDuplicatePrompts: () => {},
    setClipboardFeedback: () => {},
    setRoomDisplay: () => {},
    setCollabPhase: () => {},
    setConnectionControlsState: () => {},
    ensureValidSiteId: () => {
      siteCounter += 1;
      return `site-iso-${siteCounter}`;
    },
    setSiteId: () => {},
    setConnectionPanelOpen: () => {},
    connect: async () => {},
    setJoinButtonsDisabled: () => {},
    setHomeJoinFeedback: () => {},
    clearPendingInvite: () => {},
    hideHomeJoinBar: () => {}
  };

  documentSession = createDocumentSessionController({
    elements,
    documentStore: store,
    recoveryBuffer,
    getCurrentView: () => shell.getCurrentView(),
    onNavigate: (view) => {
      traceLog.push(`nav:${view}`);
      shell.navigateTo(view);
    },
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
    getUnresolvedError: () => documentSession.getUnresolvedStorageError(),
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
      traceLog.push(`workspaceEntered:${shell.getCurrentView()}`);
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
    baseStore.close();
    if (prevWindow === undefined) delete globalThis.window;
    else globalThis.window = prevWindow;
    if (prevDocument === undefined) delete globalThis.document;
    else globalThis.document = prevDocument;
  };

  return {
    idb,
    storage,
    baseStore,
    store,
    recoveryBuffer,
    elements,
    shell,
    workspaceUi,
    documentSession,
    traceLog,
    teardown
  };
}

describe("Stage 5 Step 4.3 — Transition Reentrancy & Per-Doc Error Isolation", () => {
  test("1. external navigation arriving while earlier transition is suspended in getDocument() waits strictly in FIFO queue", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-q-a", title: "Q A", roomId: "room-qa" });
      const docB = await app.baseStore.createDocument({ id: "doc-q-b", title: "Q B", roomId: "room-qb" });

      const repB = new ReplicaSession("site-qb");
      repB.insert(0, "Body B");
      await app.baseStore.updateContent(docB.id, {
        snapshot: repB.exportSnapshot(),
        replication: repB.exportReplicationState()
      });

      await app.documentSession.ensureStartupRecovery();
      app.traceLog.length = 0;

      // Suspend openDocumentById(docA) inside getDocument(docA)
      const getBarrierA = app.idb.holdNextGet();
      const openAPromise = app.documentSession.openDocumentById(docA.id);
      await getBarrierA.started;

      // Now arrive in a fresh async turn while openA is suspended in getDocument()!
      // Previously activeTransitionDepth === 1 caused openB to BYPASS transitionChain and call get(docB) concurrently.
      const openBPromise = app.documentSession.openDocumentById(docB.id);

      // Verify getDocument(docB) has NOT started while getDocument(docA) is still suspended!
      await Promise.resolve();
      await Promise.resolve();
      assert.strictEqual(app.traceLog.includes("store:get:start:doc-q-b"), false);

      getBarrierA.release();
      await Promise.all([openAPromise, openBPromise]);

      // Verify strict FIFO order: get(docA) ended BEFORE get(docB) started, and docA never navigated editor!
      const endAIdx = app.traceLog.indexOf("store:get:end:doc-q-a");
      const startBIdx = app.traceLog.indexOf("store:get:start:doc-q-b");
      assert.ok(endAIdx >= 0 && startBIdx > endAIdx, `Expected end(A) before start(B), got: ${app.traceLog.join(",")}`);
      assert.strictEqual(app.traceLog.filter((e) => e === "nav:editor").length, 1);
      assert.strictEqual(app.documentSession.getActiveDoc().id, docB.id);
      assert.strictEqual(app.elements.textarea.value, "Body B");
    } finally {
      await app.teardown();
    }
  });

  test("2. external navigation arriving during recovery-buffer updateContent() waits for durable commit before opening next doc", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-rec-a", title: "Rec A", roomId: "room-ra" });
      const docB = await app.baseStore.createDocument({ id: "doc-rec-b", title: "Rec B", roomId: "room-rb" });

      const repB = new ReplicaSession("site-rb");
      repB.insert(0, "Doc B text");
      await app.baseStore.updateContent(docB.id, {
        snapshot: repB.exportSnapshot(),
        replication: repB.exportReplicationState()
      });

      await app.documentSession.ensureStartupRecovery();
      app.traceLog.length = 0;

      // Simulate recovery entry retained from an earlier failed detach after startup recovery ran
      const repA = new ReplicaSession("site-ra");
      repA.insert(0, "Recovered A draft");
      app.recoveryBuffer.save({
        docId: docA.id,
        baseUpdatedAt: docA.updatedAt,
        dirtyContent: true,
        snapshot: repA.exportSnapshot(),
        replication: repA.exportReplicationState(),
        title: docA.title,
        roomId: docA.roomId
      });

      // Pause openDocumentById(docA) during recovery updateContent()
      const putBarrier = app.idb.holdNextPut();
      const openAPromise = app.documentSession.openDocumentById(docA.id);
      await putBarrier.started;

      // External switch to docB arrives while docA recovery commit is still running
      const openBPromise = app.documentSession.openDocumentById(docB.id);

      await Promise.resolve();
      await Promise.resolve();
      assert.strictEqual(app.traceLog.includes("store:get:start:doc-rec-b"), false);

      putBarrier.release();
      await Promise.all([openAPromise, openBPromise]);

      // Assert exact ordering: updateContent(docA) completed BEFORE get(docB) started; docB active cleanly
      const endRecA = app.traceLog.indexOf("store:updateContent:end:doc-rec-a");
      const startGetB = app.traceLog.indexOf("store:get:start:doc-rec-b");
      assert.ok(endRecA >= 0 && startGetB > endRecA);
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);
      assert.strictEqual(app.documentSession.getActiveDoc().id, docB.id);
      assert.strictEqual(app.elements.textarea.value, "Doc B text");

      const persistedA = await app.baseStore.getDocument(docA.id);
      assert.strictEqual(persistedA.charCount, "Recovered A draft".length);
    } finally {
      await app.teardown();
    }
  });

  test("3. multiple independent transitions across separate async turns execute in strict FIFO order without bypassing queue", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-m-a", title: "M A", roomId: "room-ma" });
      await app.documentSession.ensureStartupRecovery();
      app.traceLog.length = 0;

      const gateA = app.idb.holdNextGet();
      const p1 = app.documentSession.openDocumentById(docA.id);
      await gateA.started;

      // Separate async turn: createNewDocument + joinRoom queued behind p1
      const p2 = app.documentSession.createNewDocument();
      await Promise.resolve();
      const p3 = app.documentSession.enterWorkspaceView();

      assert.strictEqual(app.traceLog.some((e) => e.startsWith("store:create:start")), false);
      gateA.release();
      await Promise.all([p1, p2, p3]);

      const endA = app.traceLog.indexOf("store:get:end:doc-m-a");
      const navHome = app.traceLog.indexOf("nav:home");
      assert.ok(endA >= 0);
      assert.strictEqual(app.traceLog.some((e) => e.startsWith("store:create:start")), false);
      assert.ok(navHome === -1 || navHome > endA);
      assert.strictEqual(app.documentSession.getActiveDoc(), null);
      assert.strictEqual(app.shell.getCurrentView(), "home");
    } finally {
      await app.teardown();
    }
  });

  test("4. genuine internal navigation callbacks on failure complete without deadlock and preserve error banner", async () => {
    const app = createAppHarness();
    try {
      await app.documentSession.ensureStartupRecovery();
      app.traceLog.length = 0;

      // Trigger get() failure inside openDocumentById -> internally calls runInternalWorkspaceRedirect("home")
      app.idb.setFailNextGets(1);
      await app.documentSession.openDocumentById("doc-missing-err");

      assert.strictEqual(app.shell.getCurrentView(), "home");
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Could not open document/);

      // Trigger add() failure inside createNewDocument -> internally calls runInternalWorkspaceRedirect("home")
      app.idb.setFailNextPuts(1);
      await app.documentSession.createNewDocument();

      assert.strictEqual(app.shell.getCurrentView(), "home");
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /Could not create document/);
    } finally {
      await app.teardown();
    }
  });

  test("5. superseded transitions cancel before activating intermediate stale documents", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-sup-a", title: "Sup A", roomId: "room-sa" });
      const docB = await app.baseStore.createDocument({ id: "doc-sup-b", title: "Sup B", roomId: "room-sb" });
      const docC = await app.baseStore.createDocument({ id: "doc-sup-c", title: "Sup C", roomId: "room-sc" });

      const repC = new ReplicaSession("site-sup-c");
      repC.insert(0, "Final C");
      await app.baseStore.updateContent(docC.id, {
        snapshot: repC.exportSnapshot(),
        replication: repC.exportReplicationState()
      });

      await app.documentSession.ensureStartupRecovery();
      app.traceLog.length = 0;

      const gateA = app.idb.holdNextGet();
      const pA = app.documentSession.openDocumentById(docA.id);
      await gateA.started;

      const pB = app.documentSession.openDocumentById(docB.id);
      const pC = app.documentSession.openDocumentById(docC.id);

      gateA.release();
      await Promise.all([pA, pB, pC]);

      // Only one nav:editor happened (for C); B didn't even call get(B) because it checked mySeq before getDocument
      assert.strictEqual(app.traceLog.filter((e) => e === "nav:editor").length, 1);
      assert.strictEqual(app.traceLog.includes("store:get:start:doc-sup-b"), false);
      assert.strictEqual(app.documentSession.getActiveDoc().id, docC.id);
      assert.strictEqual(app.elements.textarea.value, "Final C");
    } finally {
      await app.teardown();
    }
  });

  test("6. failed transition does not poison queue and subsequent transition succeeds cleanly", async () => {
    const app = createAppHarness();
    try {
      const docOk = await app.baseStore.createDocument({ id: "doc-after-err", title: "After Err", roomId: "room-ae" });
      const repOk = new ReplicaSession("site-ae");
      repOk.insert(0, "Intact after queue error");
      await app.baseStore.updateContent(docOk.id, {
        snapshot: repOk.exportSnapshot(),
        replication: repOk.exportReplicationState()
      });

      const gateErr = app.idb.holdNextGet();
      app.idb.setFailNextGets(1);
      const pFail = app.documentSession.openDocumentById("doc-broken");
      await gateErr.started;

      const pNext = app.documentSession.openDocumentById(docOk.id);
      gateErr.release();
      await Promise.all([pFail, pNext]);

      assert.strictEqual(app.shell.getCurrentView(), "editor");
      assert.strictEqual(app.documentSession.getActiveDoc().id, docOk.id);
      assert.strictEqual(app.elements.textarea.value, "Intact after queue error");
    } finally {
      await app.teardown();
    }
  });

  test("7 & 8. Doc A and Doc B both fail persistence, saving B clears ONLY B's error while A remains visible until A saves", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-err-a", title: "Err A", roomId: "room-ea" });
      const docB = await app.baseStore.createDocument({ id: "doc-err-b", title: "Err B", roomId: "room-eb" });

      // Fail detach persistence on Doc A
      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Offline draft A";
      app.elements.textarea.dispatch("input", { isComposing: false });
      app.idb.setFailNextPuts(1);
      await app.documentSession.enterWorkspaceView();

      assert.ok(app.recoveryBuffer.get(docA.id));
      assert.match(app.documentSession.getUnresolvedStorageError(), /doc-err-a/);

      // Now open and fail detach persistence on Doc B too
      await app.documentSession.openDocumentById(docB.id);
      app.elements.textarea.value = "Offline draft B";
      app.elements.textarea.dispatch("input", { isComposing: false });
      app.idb.setFailNextPuts(1);
      await app.documentSession.enterWorkspaceView();

      // BOTH recovery entries exist AND unresolved error banner preserves BOTH Doc A and Doc B errors
      assert.ok(app.recoveryBuffer.get(docA.id));
      assert.ok(app.recoveryBuffer.get(docB.id));
      const bothErr = app.documentSession.getUnresolvedStorageError();
      assert.match(bothErr, /doc-err-a/);
      assert.match(bothErr, /doc-err-b/);
      assert.match(app.elements.homeErrorBanner.textContent, /doc-err-a/);
      assert.match(app.elements.homeErrorBanner.textContent, /doc-err-b/);

      // Reopen & persist Doc B cleanly -> clears ONLY Doc B's error and buffer!
      await app.documentSession.openDocumentById(docB.id);
      assert.strictEqual(app.recoveryBuffer.get(docB.id), null);
      assert.ok(app.recoveryBuffer.get(docA.id));

      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.documentSession.getUnresolvedStorageError(), /doc-err-a/);
      assert.doesNotMatch(app.documentSession.getUnresolvedStorageError(), /doc-err-b/);
      assert.match(app.elements.homeErrorBanner.textContent, /doc-err-a/);
      assert.doesNotMatch(app.elements.homeErrorBanner.textContent, /doc-err-b/);

      // Workspace refresh still preserves Doc A's unresolved error!
      await app.workspaceUi.refreshWorkspaceLists();
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /doc-err-a/);

      // Finally reopen & persist Doc A -> Doc A error clears cleanly and workspace banner hides
      await app.documentSession.openDocumentById(docA.id);
      assert.strictEqual(app.recoveryBuffer.get(docA.id), null);
      await app.documentSession.enterWorkspaceView();
      assert.strictEqual(app.documentSession.getUnresolvedStorageError(), "");
      assert.strictEqual(app.elements.homeErrorBanner.hidden, true);
      assert.strictEqual(app.elements.docsErrorBanner.hidden, true);

      const savedA = await app.baseStore.getDocument(docA.id);
      const savedB = await app.baseStore.getDocument(docB.id);
      assert.strictEqual(savedA.charCount, "Offline draft A".length);
      assert.strictEqual(savedB.charCount, "Offline draft B".length);
    } finally {
      await app.teardown();
    }
  });

  test("9. intentional document deletion removes only that document's recovery and error without clearing others", async () => {
    const app = createAppHarness();
    try {
      const docA = await app.baseStore.createDocument({ id: "doc-del-keep-a", title: "Keep A", roomId: "room-dka" });
      const docB = await app.baseStore.createDocument({ id: "doc-del-rem-b", title: "Remove B", roomId: "room-drb" });

      await app.documentSession.openDocumentById(docA.id);
      app.elements.textarea.value = "Draft A preserved";
      app.elements.textarea.dispatch("input", { isComposing: false });
      app.idb.setFailNextPuts(1);
      await app.documentSession.enterWorkspaceView();

      await app.documentSession.openDocumentById(docB.id);
      app.elements.textarea.value = "Draft B deleted";
      app.elements.textarea.dispatch("input", { isComposing: false });
      app.idb.setFailNextPuts(1);
      await app.documentSession.enterWorkspaceView();

      // Simulate intentional deletion of docB (as modals.confirmDeleteDialog does)
      await app.baseStore.deleteDocument(docB.id);
      app.documentSession.clearRecoveryStateForDoc(docB.id);
      await app.workspaceUi.refreshWorkspaceLists();

      assert.strictEqual(app.recoveryBuffer.get(docB.id), null);
      assert.ok(app.recoveryBuffer.get(docA.id));
      assert.doesNotMatch(app.documentSession.getUnresolvedStorageError(), /doc-del-rem-b/);
      assert.match(app.documentSession.getUnresolvedStorageError(), /doc-del-keep-a/);
      assert.strictEqual(app.elements.homeErrorBanner.hidden, false);
      assert.match(app.elements.homeErrorBanner.textContent, /doc-del-keep-a/);
    } finally {
      await app.teardown();
    }
  });

  test("10. completed older autosave write never clears a newer local edit's recovery-buffer entry", async () => {
    const app = createAppHarness();
    try {
      const doc = await app.baseStore.createDocument({ id: "doc-rev-order", title: "Rev Order", roomId: "room-ro" });
      await app.documentSession.openDocumentById(doc.id);

      // Edit v1 and start flush while put() is paused at barrier
      app.elements.textarea.value = "Edit v1";
      app.elements.textarea.dispatch("input", { isComposing: false });

      const putV1 = app.idb.holdNextPut();
      const flushV1 = app.documentSession.getActiveAutosave().flush();
      await putV1.started;

      // While v1 put is still suspended in IDB, type Edit v2!
      app.elements.textarea.value = "Edit v1 + v2";
      app.elements.textarea.dispatch("input", { isComposing: false });
      const bufAfterV2 = app.recoveryBuffer.get(doc.id);
      assert.ok(bufAfterV2);
      assert.strictEqual(bufAfterV2.replication.pendingEnvelopes.length, "Edit v1 + v2".length);

      // Release v1 put ONLY (pause v2 put cleanly so loop pauses before committing v2)
      const putV2 = app.idb.holdNextPut();
      putV1.release();
      await putV2.started;

      // Crucial check: v1 completion triggered onSaved, yet recoveryBuffer MUST STILL hold v2!
      const bufWhileV2Pending = app.recoveryBuffer.get(doc.id);
      assert.ok(bufWhileV2Pending);
      assert.strictEqual(bufWhileV2Pending.replication.pendingEnvelopes.length, "Edit v1 + v2".length);
      assert.strictEqual(app.documentSession.getActiveAutosave().hasPendingChanges(), true);
      assert.notStrictEqual(app.elements.saveStatusLabel.textContent, "Saved to browser");

      // Release v2 put -> now full latest edit is durable and buffer clears!
      putV2.release();
      const finalFlush = await flushV1;
      assert.strictEqual(finalFlush.ok, true);
      assert.strictEqual(app.recoveryBuffer.get(doc.id), null);
      assert.strictEqual(app.elements.saveStatusLabel.textContent, "Saved to browser");
    } finally {
      await app.teardown();
    }
  });
});
