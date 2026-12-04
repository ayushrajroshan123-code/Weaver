import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ReplicaSession, validateAndNormalizeReplicationState } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { createFileRoomStore } from "../server/room-store.js";
import {
  createDocumentStore,
  DOCUMENTS_STORE_NAME,
  DOCUMENT_SCHEMA_VERSION
} from "../frontend/document-store.js";
import { DocumentAutosaveController } from "../frontend/autosave.js";
import { createRecoveryBuffer, recoverPendingDrafts } from "../frontend/recovery-buffer.js";
import { checkSnapshotCompatibility } from "../frontend/collaboration.js";

async function waitUntil(predicate, timeoutMs = 4000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function withTempDir(fn) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "weaver-durable-rec-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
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
 * Persistent transactional IDBFactory shim surviving store close/reopen cycles.
 */
function createPersistentIndexedDB() {
  const databases = new Map();
  let failNextPut = false;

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
            const storeState = { keyPath: opts.keyPath ?? "id", records: new Map(), indexes: new Set() };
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
          transaction() {
            let aborted = false;
            let pendingOps = 0;
            const tx = {
              error: null,
              oncomplete: null,
              onabort: null,
              onerror: null,
              abort() {
                if (!aborted) {
                  aborted = true;
                  queueMicrotask(() => tx.onabort?.());
                }
              },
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
                  createIndex(i) {
                    storeState.indexes.add(i);
                  },
                  add(rec) {
                    return runOp(() => {
                      storeState.records.set(rec[storeState.keyPath], structuredClone(rec));
                      return rec[storeState.keyPath];
                    });
                  },
                  put(rec) {
                    return runOp(() => {
                      if (failNextPut) {
                        throw new Error("QuotaExceededError: simulated IDB write failure");
                      }
                      storeState.records.set(rec[storeState.keyPath], structuredClone(rec));
                      return rec[storeState.keyPath];
                    });
                  },
                  get(k) {
                    return runOp(() => structuredClone(storeState.records.get(k)));
                  },
                  getAll() {
                    return runOp(() => Array.from(storeState.records.values()).map((r) => structuredClone(r)));
                  },
                  delete(k) {
                    return runOp(() => {
                      storeState.records.delete(k);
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
          request.transaction = connection.transaction();
          request.onupgradeneeded?.();
          request.transaction = null;
        }
        request.onsuccess?.();
      });

      return request;
    }
  };
}

describe("Stage 5 Step 4 — Durable Offline Operation Recovery", () => {
  test("1 & 2. Offline insert and delete survive page reload / browser restart and reconcile cleanly", async () => {
    await withTempDir(async (dir) => {
      const serverStore = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: serverStore });
      const { url } = await server.start();
      const idb = createPersistentIndexedDB();

      try {
        // Peer B online with initial text
        const peerB = new ReplicaSession("siteB");
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-reload", replica: peerB });
        await tB.connect();

        // Client A syncs "Hello!", goes offline
        const store1 = createDocumentStore({ indexedDB: idb });
        const doc = await store1.createDocument({ id: "doc-1", roomId: "room-reload", title: "Draft" });
        const a1 = new ReplicaSession("siteA");
        const tA1 = new WebSocketTransportAdapter({ url, roomId: "room-reload", replica: a1 });
        await tA1.connect();
        a1.insert(0, "Hello!");
        await waitUntil(() => a1.getUnacknowledgedCount() === 0 && peerB.getText() === "Hello!");
        await tA1.close();

        // Peer B continues online while A edits offline (inserts + deletes 'H')
        peerB.insert(6, " [PeerB]");
        await waitUntil(() => peerB.getUnacknowledgedCount() === 0);

        a1.insert(6, " [OfflineA]");
        a1.delete(0); // delete 'H'
        assert.strictEqual(a1.getText(), "ello! [OfflineA]");
        assert.strictEqual(a1.getPendingOutboundCount(), 12);

        // Save atomically in IndexedDB and close store ("browser restart")
        await store1.updateContent("doc-1", {
          snapshot: a1.exportSnapshot(),
          replication: a1.exportReplicationState()
        });
        store1.close();

        // New store & fresh ReplicaSession after restart
        const store2 = createDocumentStore({ indexedDB: idb });
        const loaded = await store2.getDocument("doc-1");
        assert.strictEqual(loaded.replication.siteId, "siteA");
        assert.strictEqual(loaded.replication.pendingEnvelopes.length, 12);

        const a2 = new ReplicaSession(loaded.replication.siteId);
        a2.restorePersistedState(loaded.snapshot, loaded.replication);
        assert.strictEqual(a2.getText(), "ello! [OfflineA]");
        assert.strictEqual(a2.getPendingOutboundCount(), 12);

        const tA2 = new WebSocketTransportAdapter({
          url,
          roomId: loaded.roomId,
          replica: a2,
          reconcileOnSync: true,
          checkSyncCompatibility: ({ localSnapshot, remoteSnapshot, unacknowledgedOps }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot, { unacknowledgedOps }),
          onOperationAck: () => {
            void store2.updateReplicationState("doc-1", a2.exportReplicationState());
          }
        });
        await tA2.connect();

        await waitUntil(() => a2.getUnacknowledgedCount() === 0 && a2.getText() === peerB.getText());
        assert.ok(peerB.getText().includes("[OfflineA]"));
        assert.ok(peerB.getText().includes("[PeerB]"));
        assert.strictEqual(peerB.getText().startsWith("H"), false);

        // Verify ACK cleanup persisted to IndexedDB
        await store2.waitForIdle();
        const reloadedClean = await store2.getDocument("doc-1");
        assert.strictEqual(reloadedClean.replication.pendingEnvelopes.length, 0);
        assert.strictEqual(reloadedClean.replication.ackedOpIds.length, 18); // 6 prior + 12 offline

        await tA2.close();
        await tB.close();
        store2.close();
      } finally {
        await server.close();
      }
    });
  });

  test("3 & 4. Multiple offline sessions preserve monotonic seq and reconcile when server is behind", async () => {
    await withTempDir(async (dir) => {
      const serverStore = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: serverStore });
      const { url } = await server.start();
      const idb = createPersistentIndexedDB();

      try {
        const store1 = createDocumentStore({ indexedDB: idb });
        await store1.createDocument({ id: "doc-multi", roomId: "room-multi-off" });

        // Offline session 1
        const s1 = new ReplicaSession("site-off");
        s1.insert(0, "One ");
        await store1.updateContent("doc-multi", {
          snapshot: s1.exportSnapshot(),
          replication: s1.exportReplicationState()
        });
        store1.close();

        // Reload -> Offline session 2 (server still behind/empty on room!)
        const store2 = createDocumentStore({ indexedDB: idb });
        const rec2 = await store2.getDocument("doc-multi");
        const s2 = new ReplicaSession(rec2.replication.siteId);
        s2.restorePersistedState(rec2.snapshot, rec2.replication);
        s2.insert(4, "Two ");
        assert.deepStrictEqual(
          s2.getPendingOutbound().map((e) => e.seq),
          [1, 2, 3, 4, 5, 6, 7, 8]
        );
        await store2.updateContent("doc-multi", {
          snapshot: s2.exportSnapshot(),
          replication: s2.exportReplicationState()
        });
        store2.close();

        // Reload -> Offline session 3 + Connect while peer holds nothing yet (server behind)
        const store3 = createDocumentStore({ indexedDB: idb });
        const rec3 = await store3.getDocument("doc-multi");
        const s3 = new ReplicaSession(rec3.replication.siteId);
        s3.restorePersistedState(rec3.snapshot, rec3.replication);
        s3.insert(8, "Three");

        const t3 = new WebSocketTransportAdapter({
          url,
          roomId: "room-multi-off",
          replica: s3,
          seedRoomOnSoloJoin: true
        });
        await t3.connect();
        await waitUntil(() => s3.getUnacknowledgedCount() === 0);

        const late = new ReplicaSession("site-late");
        const tLate = new WebSocketTransportAdapter({ url, roomId: "room-multi-off", replica: late });
        await tLate.connect();
        assert.strictEqual(late.getText(), "One Two Three");

        await t3.close();
        await tLate.close();
        store3.close();
      } finally {
        await server.close();
      }
    });
  });

  test("5 & 8. Crash after server acceptance/ACK but before local cleanup reconciles without duplicates", async () => {
    await withTempDir(async (dir) => {
      const serverStore = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: serverStore });
      const { url } = await server.start();
      const idb = createPersistentIndexedDB();

      try {
        const store1 = createDocumentStore({ indexedDB: idb });
        await store1.createDocument({ id: "doc-crash-ack", roomId: "room-crash-ack" });

        const s1 = new ReplicaSession("siteA");
        const t1 = new WebSocketTransportAdapter({ url, roomId: "room-crash-ack", replica: s1 });
        await t1.connect();

        // Simulate saving pre-ACK offline/in-flight state to IndexedDB, then server ACKs,
        // BEFORE local cleanup writes back to IndexedDB (crash boundary #8!)
        s1.insert(0, "AcceptedBeforeCrash");
        await waitUntil(() => s1.getUnacknowledgedCount() === 0);
        // Write stale pre-cleanup state (simulating crash right after server ACKed but before IDB updated)
        const preAckEnvs = s1.getOutboundLog();
        await store1.updateContent("doc-crash-ack", {
          snapshot: s1.exportSnapshot(),
          replication: {
            version: 1,
            siteId: "siteA",
            outboundSeq: preAckEnvs.length,
            pendingEnvelopes: preAckEnvs,
            rejectedOps: [],
            ackedOpIds: []
          }
        });
        await t1.close();
        store1.close();

        // Restart: IDB still lists all 19 ops as pending even though server already committed them!
        const store2 = createDocumentStore({ indexedDB: idb });
        const loaded = await store2.getDocument("doc-crash-ack");
        const s2 = new ReplicaSession(loaded.replication.siteId);
        s2.restorePersistedState(loaded.snapshot, loaded.replication);
        assert.strictEqual(s2.getPendingOutboundCount(), 19);

        const t2 = new WebSocketTransportAdapter({
          url,
          roomId: "room-crash-ack",
          replica: s2
        });
        await t2.connect();
        await waitUntil(() => s2.getUnacknowledgedCount() === 0);
        assert.strictEqual(s2.getText(), "AcceptedBeforeCrash");

        const saved = await serverStore.loadRoom("room-crash-ack");
        const checker = new ReplicaSession("checker");
        checker.importSnapshot(saved.snapshot);
        assert.strictEqual(checker.getText(), "AcceptedBeforeCrash");

        await t2.close();
        store2.close();
      } finally {
        await server.close();
      }
    });
  });

  test("6 & 7. Crash after sending (while ops are in-flight) restores multi-batch ops cleanly after restart", async () => {
    await withTempDir(async (dir) => {
      const serverStore = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: serverStore,
        maxBatchOps: 40,
        rateLimitMaxMessages: 60
      });
      const { url } = await server.start();
      const idb = createPersistentIndexedDB();

      try {
        const store1 = createDocumentStore({ indexedDB: idb });
        await store1.createDocument({ id: "doc-inflight", roomId: "room-inflight" });

        // Simulate transport that accepted sendBatch (moving ops into _inFlightOps) and crashed before ACK
        const s1 = new ReplicaSession("siteA", {
          requiresAck: true,
          maxBatchOps: 40,
          sendBatch() {
            return true;
          }
        });
        const text = "B".repeat(130); // > 3 batches of 40
        s1.insert(0, text);
        assert.strictEqual(s1.getPendingOutboundCount(), 0);
        assert.strictEqual(s1.getInFlightCount(), 130);

        // Crash right here: exportReplicationState MUST include all in-flight ops!
        await store1.updateContent("doc-inflight", {
          snapshot: s1.exportSnapshot(),
          replication: s1.exportReplicationState()
        });
        store1.close();

        // Reload & reconnect with real server -> delivers all 130 ops across multiple batches
        const store2 = createDocumentStore({ indexedDB: idb });
        const loaded = await store2.getDocument("doc-inflight");
        assert.strictEqual(loaded.replication.pendingEnvelopes.length, 130);

        const s2 = new ReplicaSession(loaded.replication.siteId, null, { maxBatchOps: 40 });
        s2.restorePersistedState(loaded.snapshot, loaded.replication);
        assert.strictEqual(s2.getPendingOutboundCount(), 130);
        assert.strictEqual(s2.getInFlightCount(), 0);

        const t2 = new WebSocketTransportAdapter({
          url,
          roomId: "room-inflight",
          replica: s2,
          maxBatchOps: 40,
          seedRoomOnSoloJoin: true
        });
        await t2.connect();
        await waitUntil(() => s2.getUnacknowledgedCount() === 0);

        const saved = await serverStore.loadRoom("room-inflight");
        const checker = new ReplicaSession("check");
        checker.importSnapshot(saved.snapshot);
        assert.strictEqual(checker.getText(), text);

        await t2.close();
        store2.close();
      } finally {
        await server.close();
      }
    });
  });

  test("9. Persistence failure during local recording preserves previous durable state, emergency buffer, and memory queue", async () => {
    const idb = createPersistentIndexedDB();
    const storage = createMemoryStorage();
    const buffer = createRecoveryBuffer({ storage, now: () => 2000 });
    const store1 = createDocumentStore({ indexedDB: idb, now: () => 1000 });

    const initialDoc = await store1.createDocument({ id: "doc-fail", roomId: "room-fail" });
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "Committed");

    const autosave = new DocumentAutosaveController({
      docId: "doc-fail",
      store: store1,
      debounceMs: 5,
      captureState: () => ({
        title: "Doc",
        roomId: "room-fail",
        snapshot: replica.exportSnapshot(),
        replication: replica.exportReplicationState()
      })
    });
    autosave.markDirty({ content: true });
    await autosave.flush();

    // Inject IDB failure on subsequent offline edit + save emergency buffer synchronously
    idb.setFailOnPut(true);
    replica.insert(9, " + UnsavedFail");
    autosave.markDirty({ content: true });
    const flushRes = await autosave.flush();
    assert.strictEqual(flushRes.ok, false);
    assert.strictEqual(autosave.hasPendingChanges(), true);

    buffer.save({
      docId: "doc-fail",
      title: "Doc",
      roomId: "room-fail",
      baseUpdatedAt: initialDoc.updatedAt,
      dirtyContent: true,
      dirtyMetadata: false,
      snapshot: replica.exportSnapshot(),
      replication: replica.exportReplicationState()
    });

    // Existing IDB record still cleanly holds "Committed" + its 9 envelopes (not partially corrupted!)
    const persisted = await store1.getDocument("doc-fail");
    const checkPrev = new ReplicaSession("siteA");
    checkPrev.restorePersistedState(persisted.snapshot, persisted.replication);
    assert.strictEqual(checkPrev.getText(), "Committed");
    assert.strictEqual(checkPrev.getPendingOutboundCount(), 9);

    // Recover storage & run startup emergency recovery -> commits both snapshot & all 23 pending envelopes
    idb.setFailOnPut(false);
    const recovery = await recoverPendingDrafts({ documentStore: store1, recoveryBuffer: buffer });
    assert.deepStrictEqual(recovery.recoveredIds, ["doc-fail"]);
    assert.strictEqual(buffer.get("doc-fail"), null);

    const recoveredDoc = await store1.getDocument("doc-fail");
    const restored = new ReplicaSession("siteA");
    restored.restorePersistedState(recoveredDoc.snapshot, recoveredDoc.replication);
    assert.strictEqual(restored.getText(), "Committed + UnsavedFail");
    assert.strictEqual(restored.getPendingOutboundCount(), 23);

    autosave.dispose();
    store1.close();
  });

  test("10. Corrupt recovery record fails explicitly without discarding or overwriting original record", async () => {
    const idb = createPersistentIndexedDB();
    const store = createDocumentStore({ indexedDB: idb });
    await store.createDocument({ id: "doc-corrupt", roomId: "room-corrupt" });

    const rep = new ReplicaSession("siteA");
    rep.insert(0, "Val");
    await store.updateContent("doc-corrupt", {
      snapshot: rep.exportSnapshot(),
      replication: rep.exportReplicationState()
    });

    // Corrupt stored replication field (pending insert conflicts with snapshot value 'V' != 'X')
    const rawMap = idb._databases.get("sync-documents").stores.get(DOCUMENTS_STORE_NAME).records;
    const rawRec = rawMap.get("doc-corrupt");
    rawRec.replication.pendingEnvelopes[0].op.value = "X";

    await assert.rejects(
      () => store.getDocument("doc-corrupt"),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    // Verify original record in IndexedDB was NOT silently deleted or overwritten
    assert.ok(rawMap.has("doc-corrupt"));
    assert.strictEqual(rawMap.get("doc-corrupt").replication.pendingEnvelopes[0].op.value, "X");

    // Verify ReplicaSession.restorePersistedState also preserves prior session state on corrupt input
    const safeSession = new ReplicaSession("siteA");
    safeSession.insert(0, "Keep");
    assert.throws(
      () =>
        safeSession.restorePersistedState(rep.exportSnapshot(), {
          version: 1,
          siteId: "site-OTHER",
          outboundSeq: 3,
          pendingEnvelopes: rep.getOutboundLog()
        }),
      /CORRUPTED_RECOVERY_STATE|invalid|does not match/i
    );
    assert.strictEqual(safeSession.getText(), "Keep");

    assert.throws(
      () => validateAndNormalizeReplicationState({ version: 99, siteId: "a", outboundSeq: 0, pendingEnvelopes: [] }),
      (err) => err.code === "CORRUPTED_RECOVERY_STATE"
    );

    store.close();
  });

  test("11. Existing v1 IndexedDB documents without replication field migrate seamlessly", async () => {
    const idb = createPersistentIndexedDB();
    const store1 = createDocumentStore({ indexedDB: idb });
    await store1.createDocument({ id: "doc-legacy", roomId: "room-legacy" });
    const legacyRep = new ReplicaSession("site-old");
    legacyRep.insert(0, "Legacy Text");
    await store1.updateContent("doc-legacy", { snapshot: legacyRep.exportSnapshot() });

    // Strip `replication` key to emulate pre-Step-4 v1 record on disk
    const rawRec = idb._databases.get("sync-documents").stores.get(DOCUMENTS_STORE_NAME).records.get("doc-legacy");
    delete rawRec.replication;
    assert.strictEqual(rawRec.schemaVersion, DOCUMENT_SCHEMA_VERSION);
    store1.close();

    const store2 = createDocumentStore({ indexedDB: idb });
    const loaded = await store2.getDocument("doc-legacy");
    assert.strictEqual(loaded.replication, null);

    const restored = new ReplicaSession("site-migrated");
    const info = restored.restorePersistedState(loaded.snapshot, loaded.replication);
    assert.deepStrictEqual(info, {
      restoredPendingCount: 0,
      restoredRejectedCount: 0,
      restoredAckedCount: 0
    });
    assert.strictEqual(restored.getText(), "Legacy Text");
    store2.close();
  });

  test("12 & 13. Independent documents/rooms stay isolated and permanent rejections never retry after reload", async () => {
    const idb = createPersistentIndexedDB();
    const store1 = createDocumentStore({ indexedDB: idb });

    await store1.createDocument({ id: "doc-A", roomId: "room-A", title: "Doc A" });
    await store1.createDocument({ id: "doc-B", roomId: "room-B", title: "Doc B" });

    const rA = new ReplicaSession("site-A");
    const rB = new ReplicaSession("site-B");
    rA.insert(0, "Alpha");
    rB.insert(0, "Beta");

    // Mark first op on rA permanently rejected -> must stay in rejectedOps, never retried after reload
    const rejectedOpId = rA.getOutboundLog()[0].opId;
    const rejErr = new Error("ROOM_CAPACITY_EXCEEDED");
    rejErr.code = "ROOM_CAPACITY_EXCEEDED";
    rA.markOperationsRejected([rejectedOpId], rejErr);

    await store1.updateContent("doc-A", {
      snapshot: rA.exportSnapshot(),
      replication: rA.exportReplicationState()
    });
    await store1.updateContent("doc-B", {
      snapshot: rB.exportSnapshot(),
      replication: rB.exportReplicationState()
    });
    store1.close();

    const store2 = createDocumentStore({ indexedDB: idb });
    const docA = await store2.getDocument("doc-A");
    const docB = await store2.getDocument("doc-B");

    const restoredA = new ReplicaSession("site-A");
    const restoredB = new ReplicaSession("site-B");
    restoredA.restorePersistedState(docA.snapshot, docA.replication);
    restoredB.restorePersistedState(docB.snapshot, docB.replication);

    assert.strictEqual(restoredA.getText(), "Alpha");
    assert.strictEqual(restoredA.getPendingOutboundCount(), 4);
    assert.strictEqual(restoredA.getRejectedOutbound().length, 1);
    assert.strictEqual(restoredA.getRejectedOutbound()[0].envelope.opId, rejectedOpId);

    assert.strictEqual(restoredB.getText(), "Beta");
    assert.strictEqual(restoredB.getPendingOutboundCount(), 4);
    assert.strictEqual(restoredB.getRejectedOutbound().length, 0);

    store2.close();
  });
});
