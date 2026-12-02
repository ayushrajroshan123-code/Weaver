import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { createFileRoomStore, getRoomStorageFileName } from "../server/room-store.js";
import { checkSnapshotCompatibility } from "../frontend/collaboration.js";

async function waitUntil(predicate, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function withTempDir(fn) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "sync-phase6-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

describe("Phase 6: FileRoomStore Durability & Validation", () => {
  test("1. atomic save, isolated room filenames, and interrupted write preserves prior valid state", async () => {
    await withTempDir(async (dir) => {
      let currentFs = fs;
      const store = createFileRoomStore({ dir });

      const doc1 = new RGADocument("s1");
      doc1.insert(0, "ValidState");
      await store.saveRoom("RoomA", doc1.exportSnapshot());

      // Case-variant and path-like room IDs stay strictly inside dir & never collide
      const doc2 = new RGADocument("s2");
      doc2.insert(0, "LowercaseRoom");
      await store.saveRoom("rooma", doc2.exportSnapshot());

      const traversalName = "../escaped/../../secret";
      const doc3 = new RGADocument("s3");
      doc3.insert(0, "TraversalSafe");
      await store.saveRoom(traversalName, doc3.exportSnapshot());

      const loadedUpper = await store.loadRoom("RoomA");
      const loadedLower = await store.loadRoom("rooma");
      const loadedTraversal = await store.loadRoom(traversalName);

      const chk1 = new RGADocument("c1");
      chk1.importSnapshot(loadedUpper.snapshot);
      const chk2 = new RGADocument("c2");
      chk2.importSnapshot(loadedLower.snapshot);
      const chk3 = new RGADocument("c3");
      chk3.importSnapshot(loadedTraversal.snapshot);

      assert.strictEqual(chk1.getText(), "ValidState");
      assert.strictEqual(chk2.getText(), "LowercaseRoom");
      assert.strictEqual(chk3.getText(), "TraversalSafe");

      // Simulate crash / failure mid-write during temp write before rename
      const flakyFs = {
        mkdir: (...args) => currentFs.mkdir(...args),
        readFile: (...args) => currentFs.readFile(...args),
        rename: (...args) => currentFs.rename(...args),
        unlink: (...args) => currentFs.unlink(...args),
        open: async (p, flags) => {
          const h = await currentFs.open(p, flags);
          return {
            async writeFile() {
              throw new Error("Simulated disk full during temp write");
            },
            sync: () => h.sync(),
            close: () => h.close()
          };
        }
      };

      const failingStore = createFileRoomStore({ dir, fsImpl: flakyFs });
      const docNext = new RGADocument("s1-next");
      docNext.insert(0, "OverwriteAttempt");
      await assert.rejects(() => failingStore.saveRoom("RoomA", docNext.exportSnapshot()), (err) => err.code === "STORAGE_ERROR");

      // Previously valid state must remain untouched & no leftover .tmp files
      const afterCrash = await store.loadRoom("RoomA");
      const chkAfter = new RGADocument("c-after");
      chkAfter.importSnapshot(afterCrash.snapshot);
      assert.strictEqual(chkAfter.getText(), "ValidState");

      const files = await fs.readdir(dir);
      assert.ok(!files.some((f) => f.endsWith(".tmp")), `Leftover tmp files: ${files.join(", ")}`);
    });
  });

  test("2. corrupted, mismatched-room, or invariant-violating files reject safely without overwriting", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });

      // Missing room returns null
      assert.strictEqual(await store.loadRoom("missing-room"), null);

      // Corrupt JSON
      const badJsonPath = path.join(dir, getRoomStorageFileName("bad-json"));
      await fs.writeFile(badJsonPath, "{corrupt json", "utf8");
      await assert.rejects(() => store.loadRoom("bad-json"), (err) => err.code === "CORRUPTED_ROOM_DATA");

      // Room ID mismatch inside file
      const validDoc = new RGADocument("x");
      validDoc.insert(0, "Ok");
      await store.saveRoom("actual-room", validDoc.exportSnapshot());
      const spoofPath = path.join(dir, getRoomStorageFileName("wrong-room"));
      await fs.writeFile(
        spoofPath,
        JSON.stringify({
          schemaVersion: 1,
          roomId: "actual-room",
          updatedAt: Date.now(),
          snapshot: validDoc.exportSnapshot()
        }),
        "utf8"
      );
      await assert.rejects(() => store.loadRoom("wrong-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");

      // Invariant-violating CRDT snapshot (missing parent origin)
      const invalidSnapPath = path.join(dir, getRoomStorageFileName("bad-crdt"));
      await fs.writeFile(
        invalidSnapPath,
        JSON.stringify({
          schemaVersion: 1,
          roomId: "bad-crdt",
          updatedAt: Date.now(),
          snapshot: {
            version: 1,
            counter: 2,
            nodes: [{ id: { counter: 2, siteId: "a" }, originId: "1:missing", value: "Z", deleted: false }],
            pendingDeletions: [],
            pendingOperations: []
          }
        }),
        "utf8"
      );
      await assert.rejects(() => store.loadRoom("bad-crdt"), (err) => err.code === "CORRUPTED_ROOM_DATA");
    });
  });
});

describe("Phase 6: Server Integration, Restarts, Failure Safety & Concurrency", () => {
  test("3. persists room across full disconnect AND server restart, supporting solo reopen + late-join", async () => {
    await withTempDir(async (storageDir) => {
      // Boot Server 1
      let server = createSyncWebSocketServer({ port: 0, storageDir });
      let { url } = await server.start();

      const acksA = [];
      const a = new ReplicaSession("siteA");
      const tA = new WebSocketTransportAdapter({
        url,
        roomId: "room-durable",
        replica: a,
        onOperationAck: (ack) => acksA.push(ack)
      });

      const b = new ReplicaSession("siteB");
      const tB = new WebSocketTransportAdapter({ url, roomId: "room-durable", replica: b });

      await Promise.all([tA.connect(), tB.connect()]);

      a.insert(0, "Hello World");
      await waitUntil(() => b.getText() === "Hello World" && acksA.length === 11);
      assert.ok(acksA.every((ack) => ack.durable === true));

      b.delete(5); // tombstone space -> "HelloWorld"
      b.insert(5, "-"); // "Hello-World"
      await waitUntil(() => a.getText() === "Hello-World");

      // Disconnect ALL participants (room count drops to 0 in memory)
      await Promise.all([tA.close(), tB.close()]);
      await waitUntil(() => server.getRoomCount() === 0);

      // Reopen same room while server is still running (nobody online!) -> server restores persisted state
      const reopenedBeforeRestart = new ReplicaSession("siteC");
      const tC = new WebSocketTransportAdapter({
        url,
        roomId: "room-durable",
        replica: reopenedBeforeRestart
      });
      await tC.connect();
      assert.strictEqual(reopenedBeforeRestart.getText(), "Hello-World");
      assert.strictEqual(reopenedBeforeRestart.getNode("6:siteA").deleted, true);

      reopenedBeforeRestart.insert(11, "!");
      await waitUntil(() => server.getRoomCount() === 1);
      await tC.close();

      // Simulate complete server shutdown and restart on the same storageDir
      await server.close();

      server = createSyncWebSocketServer({ port: 0, storageDir });
      ({ url } = await server.start());

      try {
        // Reopen room after server restart with zero online peers
        const afterRestart1 = new ReplicaSession("siteD");
        const tD = new WebSocketTransportAdapter({
          url,
          roomId: "room-durable",
          replica: afterRestart1
        });
        await tD.connect();
        assert.strictEqual(tD.getSyncState(), "synchronized");
        assert.strictEqual(afterRestart1.getText(), "Hello-World!");
        assert.strictEqual(afterRestart1.getNode("6:siteA").deleted, true);

        // Second participant late-joins after restart and both converge cleanly
        const afterRestart2 = new ReplicaSession("siteE");
        const tE = new WebSocketTransportAdapter({
          url,
          roomId: "room-durable",
          replica: afterRestart2
        });
        await tE.connect();
        assert.strictEqual(afterRestart2.getText(), "Hello-World!");

        afterRestart2.insert(0, "Sync: ");
        await waitUntil(() => afterRestart1.getText() === "Sync: Hello-World!");

        await Promise.all([tD.close(), tE.close()]);
      } finally {
        await server.close();
      }
    });
  });

  test("4. seeds initial local state on solo join and survives immediate disconnect + restart", async () => {
    await withTempDir(async (storageDir) => {
      let server = createSyncWebSocketServer({ port: 0, storageDir });
      let { url } = await server.start();

      // Offline edits created before first connection
      const solo = new ReplicaSession("site-offline");
      solo.insert(0, "Created Offline");
      const tSolo = new WebSocketTransportAdapter({
        url,
        roomId: "room-seeded",
        replica: solo,
        seedRoomOnSoloJoin: true
      });
      await tSolo.connect();
      assert.strictEqual(tSolo.getSyncState(), "synchronized");
      await tSolo.close();
      await server.close();

      // Server restarts -> new peer joins empty room and receives seeded state
      server = createSyncWebSocketServer({ port: 0, storageDir });
      ({ url } = await server.start());
      try {
        const newcomer = new ReplicaSession("site-newcomer");
        const tNew = new WebSocketTransportAdapter({ url, roomId: "room-seeded", replica: newcomer });
        await tNew.connect();
        assert.strictEqual(newcomer.getText(), "Created Offline");
        await tNew.close();
      } finally {
        await server.close();
      }
    });
  });

  test("5. concurrent operations across two rooms serialize safely without cross-room leaks", async () => {
    await withTempDir(async (storageDir) => {
      let server = createSyncWebSocketServer({ port: 0, storageDir });
      let { url } = await server.start();

      const r1a = new ReplicaSession("r1-a");
      const r1b = new ReplicaSession("r1-b");
      const r2a = new ReplicaSession("r2-a");

      const t1a = new WebSocketTransportAdapter({ url, roomId: "room-iso-1", replica: r1a });
      const t1b = new WebSocketTransportAdapter({ url, roomId: "room-iso-1", replica: r1b });
      const t2a = new WebSocketTransportAdapter({ url, roomId: "room-iso-2", replica: r2a });

      await Promise.all([t1a.connect(), t1b.connect(), t2a.connect()]);

      // Concurrent bursts in room 1 + independent writes in room 2
      r1a.insert(0, "AAAA");
      r1b.insert(0, "BBBB");
      r2a.insert(0, "SecretRoom2");

      await waitUntil(() => r1a.getText() === r1b.getText() && r1a.getText().length === 8);
      const expectedRoom1Text = r1a.getText();
      const expectedRoom1Nodes = r1a.getVisibleNodes();

      await Promise.all([t1a.close(), t1b.close(), t2a.close()]);
      await server.close();

      // Restart and verify exact deterministic persisted state for both isolated rooms
      server = createSyncWebSocketServer({ port: 0, storageDir });
      ({ url } = await server.start());
      try {
        const check1 = new ReplicaSession("chk-1");
        const check2 = new ReplicaSession("chk-2");
        const tc1 = new WebSocketTransportAdapter({ url, roomId: "room-iso-1", replica: check1 });
        const tc2 = new WebSocketTransportAdapter({ url, roomId: "room-iso-2", replica: check2 });
        await Promise.all([tc1.connect(), tc2.connect()]);

        assert.strictEqual(check1.getText(), expectedRoom1Text);
        assert.deepStrictEqual(check1.getVisibleNodes(), expectedRoom1Nodes);
        assert.strictEqual(check2.getText(), "SecretRoom2");

        await Promise.all([tc1.close(), tc2.close()]);
      } finally {
        await server.close();
      }
    });
  });

  test("6. persistence failure refuses durable ack, blocks relay, preserves prior valid state, and surfaces error", async () => {
    await withTempDir(async (dir) => {
      const baseStore = createFileRoomStore({ dir });
      let failNextSave = false;

      const faultStore = {
        loadRoom: (roomId) => baseStore.loadRoom(roomId),
        async saveRoom(roomId, snapshot) {
          if (failNextSave) {
            throw new Error("Simulated write failure");
          }
          return baseStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: faultStore });
      const { url } = await server.start();

      const a = new ReplicaSession("siteA");
      const b = new ReplicaSession("siteB");
      const acks = [];
      const errors = [];

      const tA = new WebSocketTransportAdapter({
        url,
        roomId: "room-fail-test",
        replica: a,
        onOperationAck: (ack) => acks.push(ack),
        onError: (err) => errors.push(err)
      });
      const tB = new WebSocketTransportAdapter({ url, roomId: "room-fail-test", replica: b });

      try {
        await Promise.all([tA.connect(), tB.connect()]);

        // First write succeeds durably
        a.insert(0, "Good");
        await waitUntil(() => b.getText() === "Good" && acks.length === 4);

        // Next write fails on storage -> MUST NOT emit durable ack, MUST NOT relay to B, MUST NOT overwrite "Good"
        failNextSave = true;
        a.insert(4, "X");
        await waitUntil(() => errors.some((e) => e.code === "PERSISTENCE_FAILED"));
        await new Promise((r) => setTimeout(r, 40));

        assert.strictEqual(acks.length, 4);
        assert.strictEqual(b.getText(), "Good");

        const persistedOnDisk = await baseStore.loadRoom("room-fail-test");
        const verifyDoc = new RGADocument("verify-disk");
        verifyDoc.importSnapshot(persistedOnDisk.snapshot);
        assert.strictEqual(verifyDoc.getText(), "Good");

        // Next client joining when A & B close gets clean "Good" from disk (after failNextSave resets)
        failNextSave = false;
        await Promise.all([tA.close(), tB.close()]);

        const c = new ReplicaSession("siteC");
        const tC = new WebSocketTransportAdapter({ url, roomId: "room-fail-test", replica: c });
        await tC.connect();
        assert.strictEqual(c.getText(), "Good");
        await tC.close();
      } finally {
        await server.close();
      }
    });
  });

  test("7. corrupted persisted room rejects join with ROOM_LOAD_FAILED and divergence safeguard stays intact across restart", async () => {
    await withTempDir(async (storageDir) => {
      let server = createSyncWebSocketServer({ port: 0, storageDir });
      let { url } = await server.start();

      // Seed valid room then shut down
      const a = new ReplicaSession("siteA");
      const tA = new WebSocketTransportAdapter({ url, roomId: "room-conflict-restart", replica: a });
      await tA.connect();
      a.insert(0, "Base");
      await waitUntil(() => server.getRoomCount() === 1);
      await new Promise((r) => setTimeout(r, 30));
      await tA.close();
      await server.close();

      // Corrupt another room's file explicitly
      await fs.writeFile(
        path.join(storageDir, getRoomStorageFileName("room-corrupted")),
        "{broken",
        "utf8"
      );

      // Restart server
      server = createSyncWebSocketServer({ port: 0, storageDir });
      ({ url } = await server.start());

      try {
        // Joining corrupted room fails explicitly without claiming synchronized
        const badClient = new ReplicaSession("site-bad");
        const tBad = new WebSocketTransportAdapter({ url, roomId: "room-corrupted", replica: badClient });
        await assert.rejects(() => tBad.connect(), /ROOM_LOAD_FAILED/);
        assert.strictEqual(tBad.isJoined(), false);

        // Corrupted file on disk was NOT overwritten
        const rawStill = await fs.readFile(path.join(storageDir, getRoomStorageFileName("room-corrupted")), "utf8");
        assert.strictEqual(rawStill, "{broken");

        // Offline client with divergent local edits connecting to restored room triggers SYNC_DIVERGENCE_CONFLICT safely
        const offline = new ReplicaSession("site-offline");
        offline.insert(0, "Completely Divergent Offline");
        const tDiv = new WebSocketTransportAdapter({
          url,
          roomId: "room-conflict-restart",
          replica: offline,
          checkSyncCompatibility: ({ localSnapshot, remoteSnapshot }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot),
          replaceReplicaForSync: (sid) => new ReplicaSession(sid)
        });

        await assert.rejects(() => tDiv.connect(), (err) => err.code === "SYNC_DIVERGENCE_CONFLICT");
        assert.strictEqual(offline.getText(), "Completely Divergent Offline");

        // Valid clean client still restores "Base" from restarted server
        const clean = new ReplicaSession("site-clean");
        const tClean = new WebSocketTransportAdapter({ url, roomId: "room-conflict-restart", replica: clean });
        await tClean.connect();
        assert.strictEqual(clean.getText(), "Base");
        await tClean.close();
      } finally {
        await server.close();
      }
    });
  });
});
