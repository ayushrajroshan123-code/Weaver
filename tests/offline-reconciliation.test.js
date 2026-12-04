import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { createFileRoomStore } from "../server/room-store.js";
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
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "weaver-reconcile-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

describe("Stage 5 Step 3 — Offline Reconnection & Safe CRDT Reconciliation", () => {
  test("1. Local preservation: disconnect, make several local edits, reconnect without overwriting local state", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const tA1 = new WebSocketTransportAdapter({
          url,
          roomId: "room-local-pres",
          replica: a,
          seedRoomOnSoloJoin: true
        });
        await tA1.connect();

        a.insert(0, "Base line");
        await waitUntil(() => a.getUnacknowledgedCount() === 0);
        await tA1.close();

        // Offline edits after clean disconnect
        a.insert(9, " + offline1");
        a.insert(20, " + offline2");
        a.delete(0); // delete 'B' -> "ase line + offline1 + offline2"
        const expected = "ase line + offline1 + offline2";
        assert.strictEqual(a.getText(), expected);
        assert.strictEqual(a.getPendingOutboundCount(), 23);

        // Reconnect solo against persisted room snapshot ("Base line")
        const tA2 = new WebSocketTransportAdapter({
          url,
          roomId: "room-local-pres",
          replica: a,
          seedRoomOnSoloJoin: true
        });
        await tA2.connect();

        await waitUntil(() => a.getUnacknowledgedCount() === 0);
        assert.strictEqual(a.getText(), expected);

        const persisted = await store.loadRoom("room-local-pres");
        const check = new ReplicaSession("check");
        check.importSnapshot(persisted.snapshot);
        assert.strictEqual(check.getText(), expected);

        await tA2.close();
      } finally {
        await server.close();
      }
    });
  });

  test("2. Server preservation: offline client and active peer concurrent edits both survive and converge", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA1 = new WebSocketTransportAdapter({
          url,
          roomId: "room-server-pres",
          replica: a,
          reconcileOnSync: true,
          checkSyncCompatibility: ({ localSnapshot, remoteSnapshot, unacknowledgedOps }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot, { unacknowledgedOps }),
          replaceReplicaForSync: (sid) => new ReplicaSession(sid)
        });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-server-pres", replica: b });

        await tA1.connect();
        a.insert(0, "Shared Header\n");
        await waitUntil(() => a.getUnacknowledgedCount() === 0);
        await tB.connect();
        assert.strictEqual(b.getText(), "Shared Header\n");

        // Disconnect A while B continues editing online
        await tA1.close();
        b.insert(14, "[From Peer B]");
        await waitUntil(() => b.getUnacknowledgedCount() === 0);

        // Meanwhile A edits offline (both inserts and deleting 'Shared ' prefix)
        a.insert(14, "[Offline A]");
        a.delete(0); // 'S'
        assert.strictEqual(a.getText(), "hared Header\n[Offline A]");

        // Reconnect A with full UI-style checkSyncCompatibility + reconcileOnSync
        const ackedAfterReconnect = [];
        const tA2 = new WebSocketTransportAdapter({
          url,
          roomId: "room-server-pres",
          replica: a,
          reconcileOnSync: true,
          checkSyncCompatibility: ({ localSnapshot, remoteSnapshot, unacknowledgedOps }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot, { unacknowledgedOps }),
          replaceReplicaForSync: (sid) => new ReplicaSession(sid),
          onOperationAck: (ack) => ackedAfterReconnect.push(ack.opId)
        });
        await tA2.connect();

        await waitUntil(
          () =>
            a.getUnacknowledgedCount() === 0 &&
            b.getText().includes("[Offline A]") &&
            b.getText().includes("[From Peer B]") &&
            !b.getText().startsWith("S")
        );

        assert.strictEqual(a.getText(), b.getText());
        assert.strictEqual(ackedAfterReconnect.length, 12);

        const persisted = await store.loadRoom("room-server-pres");
        const check = new ReplicaSession("check");
        check.importSnapshot(persisted.snapshot);
        assert.strictEqual(check.getText(), a.getText());

        await tA2.close();
        await tB.close();
      } finally {
        await server.close();
      }
    });
  });

  test("3. Lost acknowledgement: already-accepted ops are pruned cleanly against server snapshot without duplicate text", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-lost-ack", replica: b });
        await tB.connect();

        const capturedBatches = [];
        a.setTransport({
          requiresAck: true,
          maxBatchOps: 10,
          sendBatch(envs) {
            capturedBatches.push(envs);
            return true;
          }
        });
        a.insert(0, "ConfirmedOnServer"); // 17 ops
        assert.strictEqual(a.getUnacknowledgedCount(), 17);

        // Deliver directly to server as siteA, never feeding ACK back to `a`
        const rawWs = new WebSocket(url);
        const rawMsgs = [];
        rawWs.addEventListener("message", (evt) => rawMsgs.push(JSON.parse(String(evt.data))));
        await new Promise((resolve) => rawWs.addEventListener("open", resolve, { once: true }));
        rawWs.send(JSON.stringify({ type: "join", roomId: "room-lost-ack", siteId: "siteA" }));
        await waitUntil(() => rawMsgs.some((m) => m.type === "joined"));
        for (const batch of capturedBatches) {
          rawWs.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-lost-ack",
              envelopes: batch
            })
          );
        }
        await waitUntil(() => b.getText() === "ConfirmedOnServer");
        rawWs.close();
        await new Promise((r) => setTimeout(r, 40));

        // Now A edits one more suffix offline before reconnecting
        a.insert(17, "!");
        assert.strictEqual(a.getUnacknowledgedCount(), 18);

        // Spy on outbound frames sent by A on reconnect: should send ONLY "!" (1 op), not the 17 already on server!
        class SpyWs extends WebSocket {
          static sentFrames = [];
          send(data) {
            const parsed = JSON.parse(String(data));
            if (parsed.type === "operation_batch" || parsed.type === "operation") {
              SpyWs.sentFrames.push(parsed);
            }
            return super.send(data);
          }
        }
        SpyWs.sentFrames = [];

        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-lost-ack",
          replica: a,
          WebSocketImpl: SpyWs
        });
        await tA.connect();

        await waitUntil(() => a.getUnacknowledgedCount() === 0 && b.getText() === "ConfirmedOnServer!");
        const reSentOpCount = SpyWs.sentFrames.reduce(
          (sum, f) => sum + (f.envelopes ? f.envelopes.length : 1),
          0
        );
        assert.strictEqual(reSentOpCount, 1, "only missing op '!' should be transmitted after snapshot reconciliation");
        assert.strictEqual(a.getText(), "ConfirmedOnServer!");
        assert.strictEqual(b.getText(), "ConfirmedOnServer!");

        await tA.close();
        await tB.close();
      } finally {
        await server.close();
      }
    });
  });

  test("4. Causal ordering & multi-batch reconciliation preserve dependencies across >1 batch", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: store,
        maxBatchOps: 50,
        rateLimitMaxMessages: 60
      });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA", null, { maxBatchOps: 50 });
        const b = new ReplicaSession("siteB");
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-multi", replica: b });
        await tB.connect();

        b.insert(0, "PeerStart.");
        await waitUntil(() => b.getUnacknowledgedCount() === 0);

        // A starts from "PeerStart." via temp peer snapshot? Simulate prior sync by starting fresh offline + concurrent peer:
        // Also verify causal chain where A inserts 140 chars offline, inserts in the middle, deletes one of its own offline chars
        a.insert(0, "A".repeat(140)); // causal chain of 140 chars (> 3 batches of 50)
        a.insert(70, "-MID-");      // depends on node 70:siteA inside the offline chain
        a.delete(0);                  // deletes 1:siteA inside the offline chain
        const expectedLocal = `${"A".repeat(69)}-MID-${"A".repeat(70)}`;
        assert.strictEqual(a.getText(), expectedLocal);
        assert.strictEqual(a.getPendingOutboundCount(), 146);

        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-multi",
          replica: a,
          maxBatchOps: 50
        });
        await tA.connect();

        await waitUntil(
          () => a.getUnacknowledgedCount() === 0 && a.getText() === b.getText(),
          5000
        );
        assert.ok(a.getText().includes("PeerStart."));
        assert.ok(a.getText().includes(expectedLocal));

        await tA.close();
        await tB.close();
      } finally {
        await server.close();
      }
    });
  });

  test("5. Persistence failure during reconciliation preserves pending ops, blocks peers/ack, and succeeds cleanly on retry", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let failSave = false;
      const flakyStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          if (failSave) {
            throw new Error("Simulated storage failure");
          }
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: flakyStore });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA1 = new WebSocketTransportAdapter({ url, roomId: "room-persist-fail", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-persist-fail", replica: b });

        await tA1.connect();
        a.insert(0, "Base");
        await waitUntil(() => a.getUnacknowledgedCount() === 0);
        await tB.connect();
        await tA1.close();

        // A edits offline while persistence will fail on reconnect flush
        a.insert(4, "+OfflineEdit");
        failSave = true;

        const errorsA = [];
        const acksA = [];
        const tA2 = new WebSocketTransportAdapter({
          url,
          roomId: "room-persist-fail",
          replica: a,
          onOperationAck: (ack) => acksA.push(ack.opId),
          onError: (err) => errorsA.push(err)
        });
        await tA2.connect();

        await waitUntil(() => errorsA.some((e) => e.code === "PERSISTENCE_FAILED"));
        await new Promise((r) => setTimeout(r, 60));

        assert.strictEqual(acksA.length, 0, "failed persistence must emit zero acks");
        assert.strictEqual(a.getUnacknowledgedCount(), 12, "pending ops must remain for retry");
        assert.strictEqual(b.getText(), "Base", "peer must not observe uncommitted reconciled ops");

        // Recover persistence and retry flush -> converges without duplicates
        failSave = false;
        a.flushOutbound();
        await waitUntil(() => a.getUnacknowledgedCount() === 0 && b.getText() === "Base+OfflineEdit");
        assert.strictEqual(acksA.length, 12);
        assert.strictEqual(a.getText(), "Base+OfflineEdit");

        await tA2.close();
        await tB.close();
      } finally {
        await server.close();
      }
    });
  });

  test("6. Room isolation and late-joiner synchronization after reconciliation", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const otherRoom = new ReplicaSession("siteOther");

        const tB = new WebSocketTransportAdapter({ url, roomId: "room-r1", replica: b });
        const tOther = new WebSocketTransportAdapter({ url, roomId: "room-r2", replica: otherRoom });
        await Promise.all([tB.connect(), tOther.connect()]);

        b.insert(0, "RoomOne");
        otherRoom.insert(0, "RoomTwo");
        await waitUntil(() => b.getUnacknowledgedCount() === 0 && otherRoom.getUnacknowledgedCount() === 0);

        a.insert(0, "OfflineJoin ");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-r1", replica: a });
        await tA.connect();
        await waitUntil(() => a.getUnacknowledgedCount() === 0 && a.getText() === b.getText());

        // Room 2 remains untouched
        await new Promise((r) => setTimeout(r, 40));
        assert.strictEqual(otherRoom.getText(), "RoomTwo");

        // Late joiner C receives complete reconciled document
        const c = new ReplicaSession("siteC");
        const tC = new WebSocketTransportAdapter({ url, roomId: "room-r1", replica: c });
        await tC.connect();
        assert.strictEqual(c.getText(), a.getText());

        await Promise.all([tA.close(), tB.close(), tC.close(), tOther.close()]);
      } finally {
        await server.close();
      }
    });
  });

  test("7. Incompatible document lineage and invalid snapshots reject safely while preserving local content", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        // Case A: Local replica has unshared edits imported from an unrelated saved doc (U = [])
        const unrelatedBase = new ReplicaSession("siteA");
        unrelatedBase.insert(0, "Unrelated Saved Doc");
        const unrelatedSnap = unrelatedBase.exportSnapshot();

        const b = new ReplicaSession("siteB");
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-incompat", replica: b });
        await tB.connect();
        b.insert(0, "Server Room Doc");
        await waitUntil(() => b.getUnacknowledgedCount() === 0);

        const localReloaded = new ReplicaSession("siteLocalReload");
        localReloaded.importSnapshot(unrelatedSnap); // U is empty => cannot safely replay missing ops
        const tIncompat = new WebSocketTransportAdapter({
          url,
          roomId: "room-incompat",
          replica: localReloaded,
          reconcileOnSync: true,
          checkSyncCompatibility: ({ localSnapshot, remoteSnapshot, unacknowledgedOps }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot, { unacknowledgedOps })
        });
        await assert.rejects(() => tIncompat.connect(), (err) => err.code === "SYNC_DIVERGENCE_CONFLICT");
        assert.strictEqual(localReloaded.getText(), "Unrelated Saved Doc");
        assert.strictEqual(b.getText(), "Server Room Doc");
        await tIncompat.close();

        // Case B: Conflicting node ID/value (siteId reuse collision against persisted snapshot) preserves local state & pending queue
        await tB.close();
        const reusedSiteOffline = new ReplicaSession("siteB");
        reusedSiteOffline.insert(0, "X"); // counter 1:siteB='X' conflicts with remote 1:siteB='S'
        const tConflict = new WebSocketTransportAdapter({
          url,
          roomId: "room-incompat",
          replica: reusedSiteOffline,
          reconcileOnSync: true
        });
        await assert.rejects(() => tConflict.connect(), (err) => err.code === "SYNC_DIVERGENCE_CONFLICT");
        assert.strictEqual(reusedSiteOffline.getText(), "X");
        assert.strictEqual(reusedSiteOffline.getPendingOutboundCount(), 1);
        await tConflict.close();

        // Case C: Corrupted snapshot rejected cleanly via reconcileWithRemoteSnapshot
        assert.throws(
          () => reusedSiteOffline.reconcileWithRemoteSnapshot({ version: 999, nodes: [] }),
          /Unsupported snapshot version/
        );
        assert.strictEqual(reusedSiteOffline.getText(), "X");
        assert.strictEqual(reusedSiteOffline.getPendingOutboundCount(), 1);
      } finally {
        await server.close();
      }
    });
  });
});
