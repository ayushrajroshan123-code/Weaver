import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { createFileRoomStore } from "../server/room-store.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";

async function waitUntil(predicate, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function openRawSocket(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const messages = [];
    ws.addEventListener("message", (event) => {
      messages.push(JSON.parse(String(event.data)));
    });
    ws.addEventListener("open", () => resolve({ ws, messages }), { once: true });
    ws.addEventListener("error", () => reject(new Error("Raw WebSocket error")), { once: true });
  });
}

async function withTempDir(fn) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "sync-p8a3-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

describe("Phase 8A.3 — Peer Snapshot Integrity Against Authoritative Server State", () => {
  test("1. rejects omitted nodes, omitted tombstones, fabricated nodes, modified values, and altered origins without relaying or mutating state", async () => {
    await withTempDir(async (storageDir) => {
      const store = createFileRoomStore({ dir: storageDir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        // Authoritative state: insert "ABC", delete 'B' (2:siteA) -> visible "AC", tombstone 2:siteA, 3:siteA has originId "2:siteA"
        const a = new ReplicaSession("siteA");
        const acks = [];
        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-integrity",
          replica: a,
          onOperationAck: (ack) => acks.push(ack)
        });
        await tA.connect();
        a.insert(0, "ABC");
        a.delete(1);
        await waitUntil(() => acks.length === 4);
        const authoritativeSnapshot = a.exportSnapshot();

        // Join raw provider P and wait for it to finish initial sync, then disconnect A
        const { ws: rawP, messages: msgsP } = await openRawSocket(url);
        rawP.send(JSON.stringify({ type: "join", roomId: "room-integrity", siteId: "peerP", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_snapshot"));
        const pStart = msgsP.find((m) => m.type === "sync_start");
        rawP.send(JSON.stringify({ type: "sync_ack", roomId: "room-integrity", syncId: pStart.syncId }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_complete"));
        await tA.close();

        // Connect late joiner L via raw socket so we can inspect exact relayed messages
        const { ws: rawL, messages: msgsL } = await openRawSocket(url);
        rawL.send(JSON.stringify({ type: "join", roomId: "room-integrity", siteId: "lateL", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_request" && m.targetSiteId === "lateL"));
        const req = msgsP.find((m) => m.type === "sync_request" && m.targetSiteId === "lateL");

        const sendPeerSnapshot = (snapshot) => {
          rawP.send(
            JSON.stringify({
              type: "sync_snapshot",
              roomId: "room-integrity",
              syncId: req.syncId,
              targetSiteId: "lateL",
              fromSiteId: "peerP",
              snapshot
            })
          );
        };

        // 1a. Omit an authoritative node (drop 3:siteA while keeping 1:siteA and tombstone 2:siteA)
        const omittedNode = structuredClone(authoritativeSnapshot);
        omittedNode.nodes = omittedNode.nodes.filter((n) => !(n.id.counter === 3 && n.id.siteId === "siteA"));
        sendPeerSnapshot(omittedNode);

        // 1b. Omit an authoritative tombstone (flip 2:siteA.deleted back to false)
        const omittedTombstone = structuredClone(authoritativeSnapshot);
        omittedTombstone.nodes.find((n) => n.id.counter === 2).deleted = false;
        sendPeerSnapshot(omittedTombstone);

        // 1c. Introduce an unknown / fabricated node (4:evil = "!")
        const fabricatedNode = structuredClone(authoritativeSnapshot);
        fabricatedNode.counter = 4;
        fabricatedNode.nodes.push({
          id: { counter: 4, siteId: "evil" },
          originId: "3:siteA",
          value: "!",
          deleted: false
        });
        sendPeerSnapshot(fabricatedNode);

        // 1d. Modify an existing node value (1:siteA "A" -> "Z")
        const modifiedValue = structuredClone(authoritativeSnapshot);
        modifiedValue.nodes.find((n) => n.id.counter === 1).value = "Z";
        sendPeerSnapshot(modifiedValue);

        // 1e. Alter an existing node's originId (3:siteA originId "2:siteA" -> "1:siteA")
        const alteredOrigin = structuredClone(authoritativeSnapshot);
        alteredOrigin.nodes.find((n) => n.id.counter === 3).originId = "1:siteA";
        sendPeerSnapshot(alteredOrigin);

        // 1f. Fabricate an unpersisted pendingDeletion
        const fabricatedPendingDel = structuredClone(authoritativeSnapshot);
        fabricatedPendingDel.pendingDeletions.push("99:fake");
        sendPeerSnapshot(fabricatedPendingDel);

        await waitUntil(() => msgsP.filter((m) => m.code === "INVALID_SNAPSHOT").length === 6);

        // Confirm ZERO snapshots were relayed to lateL and server persisted state stayed untouched
        await new Promise((r) => setTimeout(r, 40));
        assert.strictEqual(msgsL.some((m) => m.type === "sync_snapshot"), false);
        const persisted = await store.loadRoom("room-integrity");
        assert.deepStrictEqual(persisted.snapshot, authoritativeSnapshot);

        // 1g. Valid authoritative snapshot IS accepted, relayed to lateL, and restores exact state
        sendPeerSnapshot(structuredClone(authoritativeSnapshot));
        await waitUntil(() => msgsL.some((m) => m.type === "sync_snapshot"));
        const relayed = msgsL.find((m) => m.type === "sync_snapshot").snapshot;
        assert.deepStrictEqual(relayed, authoritativeSnapshot);

        rawL.send(JSON.stringify({ type: "sync_ack", roomId: "room-integrity", syncId: req.syncId }));
        await waitUntil(() => msgsL.some((m) => m.type === "sync_complete"));

        const checkDoc = new RGADocument("verify-lateL");
        checkDoc.importSnapshot(relayed);
        assert.strictEqual(checkDoc.getText(), "AC");
        assert.strictEqual(checkDoc.getNode("2:siteA").deleted, true);

        rawP.close();
        rawL.close();
      } finally {
        await server.close();
      }
    });
  });

  test("2. legitimate live late joining & concurrent operations in durable rooms continue to converge cleanly", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({ port: 0, storageDir });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-live-durable", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-live-durable", replica: b });

        await Promise.all([tA.connect(), tB.connect()]);
        a.insert(0, "Hello World");
        await waitUntil(() => b.getText() === "Hello World");
        b.delete(5); // tombstone space -> "HelloWorld"
        await waitUntil(() => a.getText() === "HelloWorld");

        // Late joiner C connects while both A and B are active
        const c = new ReplicaSession("siteC");
        const tC = new WebSocketTransportAdapter({ url, roomId: "room-live-durable", replica: c });
        await tC.connect();

        assert.strictEqual(c.getText(), "HelloWorld");
        assert.strictEqual(c.getNode("6:siteA").deleted, true);

        // Concurrent edits across A and C converge cleanly and persist
        a.insert(5, "-");
        c.insert(10, "!");
        await waitUntil(() => a.getText() === b.getText() && b.getText() === c.getText() && a.getText() === "Hello-World!");

        await Promise.all([tA.close(), tB.close(), tC.close()]);
        await waitUntil(() => server.getRoomCount() === 0);

        // Solo reopen after disconnect still restores persisted state accurately
        const d = new ReplicaSession("siteD");
        const tD = new WebSocketTransportAdapter({ url, roomId: "room-live-durable", replica: d });
        await tD.connect();
        assert.strictEqual(d.getText(), "Hello-World!");
        await tD.close();
      } finally {
        await server.close();
      }
    });
  });

  test("A. accepts peer snapshot with pending operation that concurrently integrated into authoritative upper state", async () => {
    await withTempDir(async (storageDir) => {
      const store = createFileRoomStore({ dir: storageDir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        // 1. Helper joins (sync: false so peerP syncs cleanly as sole provider for lateL) and inserts out-of-order op 10:helper
        const { ws: rawHelper, messages: msgsHelper } = await openRawSocket(url);
        rawHelper.send(JSON.stringify({ type: "join", roomId: "room-pending-res", siteId: "helper", sync: false }));
        await waitUntil(() => msgsHelper.some((m) => m.type === "joined"));

        rawHelper.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-pending-res",
            envelope: {
              opId: "ins:10:helper",
              fromSiteId: "helper",
              seq: 1,
              op: {
                type: "insert",
                id: { counter: 10, siteId: "helper" },
                originId: "9:helper",
                value: "Q"
              }
            }
          })
        );
        await waitUntil(() => msgsHelper.some((m) => m.type === "operation_ack" && m.opId === "ins:10:helper"));

        // 2. Peer P syncs cleanly and holds snapshot while 10:helper is still pending (lower snapshot)
        const { ws: rawP, messages: msgsP } = await openRawSocket(url);
        rawP.send(JSON.stringify({ type: "join", roomId: "room-pending-res", siteId: "peerP", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_snapshot"));
        const peerLowerSnap = structuredClone(msgsP.find((m) => m.type === "sync_snapshot").snapshot);
        assert.strictEqual(peerLowerSnap.nodes.length, 0);
        assert.strictEqual(peerLowerSnap.pendingOperations.length, 1);

        const pStart = msgsP.find((m) => m.type === "sync_start");
        rawP.send(JSON.stringify({ type: "sync_ack", roomId: "room-pending-res", syncId: pStart.syncId }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_complete"));

        // 3. Late joiner L requests synchronization -> server captures lowerSnapshot with 10:helper pending
        const lateRep = new ReplicaSession("lateL");
        const tLate = new WebSocketTransportAdapter({ url, roomId: "room-pending-res", replica: lateRep });
        const lateConnectPromise = tLate.connect();

        await waitUntil(() => msgsP.some((m) => m.type === "sync_request" && m.targetSiteId === "lateL"));
        const req = msgsP.find((m) => m.type === "sync_request" && m.targetSiteId === "lateL");

        // 4. Missing dependency 9:helper commits before peerP sends sync_snapshot -> 10:helper integrates into upperSnapshot!
        rawHelper.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-pending-res",
            envelope: {
              opId: "ins:9:helper",
              fromSiteId: "helper",
              seq: 2,
              op: {
                type: "insert",
                id: { counter: 9, siteId: "helper" },
                originId: "ROOT",
                value: "P"
              }
            }
          })
        );
        await waitUntil(() => msgsHelper.some((m) => m.type === "operation_ack" && m.opId === "ins:9:helper"));

        const upperPersisted = await store.loadRoom("room-pending-res");
        assert.strictEqual(upperPersisted.snapshot.pendingOperations.length, 0);
        assert.strictEqual(upperPersisted.snapshot.nodes.length, 2);

        // Give lateL transport a brief moment to receive relayed 9:helper into _syncOpBuffer before snapshot arrives
        await waitUntil(() => tLate.getSyncState() === "synchronizing");
        await new Promise((r) => setTimeout(r, 30));

        // 5. peerP sends its pre-dependency snapshot (with 10:helper still pending) -> MUST BE ACCEPTED
        rawP.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "room-pending-res",
            syncId: req.syncId,
            targetSiteId: "lateL",
            fromSiteId: "peerP",
            snapshot: peerLowerSnap
          })
        );

        await lateConnectPromise;
        assert.strictEqual(msgsP.some((m) => m.type === "error"), false);
        assert.strictEqual(lateRep.getText(), "PQ");

        await tLate.close();
        rawHelper.close();
        rawP.close();
      } finally {
        await server.close();
      }
    });
  });

  test("B & C. rejects fabricated pending operations and altered pending operation originId or value (pending or integrated upper)", async () => {
    await withTempDir(async (storageDir) => {
      const store = createFileRoomStore({ dir: storageDir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const { ws: rawHelper, messages: msgsHelper } = await openRawSocket(url);
        rawHelper.send(JSON.stringify({ type: "join", roomId: "room-pend-reject", siteId: "helper", sync: false }));
        await waitUntil(() => msgsHelper.some((m) => m.type === "joined"));

        // Seed 10:helper pending under missing 9:helper
        rawHelper.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-pend-reject",
            envelope: {
              opId: "ins:10:helper",
              fromSiteId: "helper",
              seq: 1,
              op: { type: "insert", id: { counter: 10, siteId: "helper" }, originId: "9:helper", value: "Q" }
            }
          })
        );
        await waitUntil(() => msgsHelper.some((m) => m.type === "operation_ack" && m.opId === "ins:10:helper"));

        const { ws: rawP, messages: msgsP } = await openRawSocket(url);
        rawP.send(JSON.stringify({ type: "join", roomId: "room-pend-reject", siteId: "peerP", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_snapshot"));
        const basePendingSnap = structuredClone(msgsP.find((m) => m.type === "sync_snapshot").snapshot);
        const pStart = msgsP.find((m) => m.type === "sync_start");
        rawP.send(JSON.stringify({ type: "sync_ack", roomId: "room-pend-reject", syncId: pStart.syncId }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_complete"));

        const { ws: rawL, messages: msgsL } = await openRawSocket(url);
        rawL.send(JSON.stringify({ type: "join", roomId: "room-pend-reject", siteId: "lateL", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_request" && m.targetSiteId === "lateL"));
        const req = msgsP.find((m) => m.type === "sync_request" && m.targetSiteId === "lateL");

        const sendBadSnap = (snap) => {
          rawP.send(
            JSON.stringify({
              type: "sync_snapshot",
              roomId: "room-pend-reject",
              syncId: req.syncId,
              targetSiteId: "lateL",
              fromSiteId: "peerP",
              snapshot: snap
            })
          );
        };

        // B: Fabricated pending operation absent from both upper.pendingOpsByKey and upper.nodesByKey
        const fabricatedPending = structuredClone(basePendingSnap);
        fabricatedPending.pendingOperations.push({
          type: "insert",
          id: { counter: 8, siteId: "evil" },
          originId: "7:evil",
          value: "X"
        });
        sendBadSnap(fabricatedPending);

        // C1 (while upper still has 10:helper pending): altered value
        const alteredPendValue = structuredClone(basePendingSnap);
        alteredPendValue.pendingOperations[0].value = "Z";
        sendBadSnap(alteredPendValue);

        // C2 (while upper still has 10:helper pending): altered originId
        const alteredPendOrigin = structuredClone(basePendingSnap);
        alteredPendOrigin.pendingOperations[0].originId = "8:helper";
        sendBadSnap(alteredPendOrigin);

        await waitUntil(() => msgsP.filter((m) => m.code === "INVALID_SNAPSHOT").length === 3);

        // Now integrate 9:helper into upper so 10:helper moves from upper.pendingOpsByKey -> upper.nodesByKey
        rawHelper.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-pend-reject",
            envelope: {
              opId: "ins:9:helper",
              fromSiteId: "helper",
              seq: 2,
              op: { type: "insert", id: { counter: 9, siteId: "helper" }, originId: "ROOT", value: "P" }
            }
          })
        );
        await waitUntil(() => msgsHelper.some((m) => m.type === "operation_ack" && m.opId === "ins:9:helper"));

        // C3 (upper now has 10:helper as integrated node): altered value on peer's pending op must STILL reject
        sendBadSnap(alteredPendValue);
        // C4 (upper now has 10:helper as integrated node): altered originId on peer's pending op must STILL reject
        sendBadSnap(alteredPendOrigin);
        // Fabricated pending op after resolution must STILL reject
        sendBadSnap(fabricatedPending);

        await waitUntil(() => msgsP.filter((m) => m.code === "INVALID_SNAPSHOT").length === 6);
        await new Promise((r) => setTimeout(r, 40));
        assert.strictEqual(msgsL.some((m) => m.type === "sync_snapshot"), false);

        const persisted = await store.loadRoom("room-pend-reject");
        const checkDoc = new RGADocument("verify");
        checkDoc.importSnapshot(persisted.snapshot);
        assert.strictEqual(checkDoc.getText(), "PQ");

        rawHelper.close();
        rawP.close();
        rawL.close();
      } finally {
        await server.close();
      }
    });
  });

  test("D & E. accepts concurrent live-to-deleted transition while rejecting tombstone resurrection", async () => {
    await withTempDir(async (storageDir) => {
      const store = createFileRoomStore({ dir: storageDir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        // Seed live node 1:writer ('A', deleted: false)
        const { ws: rawW, messages: msgsW } = await openRawSocket(url);
        rawW.send(JSON.stringify({ type: "join", roomId: "room-del-trans", siteId: "writer", sync: false }));
        await waitUntil(() => msgsW.some((m) => m.type === "joined"));

        rawW.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-del-trans",
            envelope: {
              opId: "ins:1:writer",
              fromSiteId: "writer",
              seq: 1,
              op: { type: "insert", id: { counter: 1, siteId: "writer" }, originId: "ROOT", value: "A" }
            }
          })
        );
        await waitUntil(() => msgsW.some((m) => m.type === "operation_ack" && m.opId === "ins:1:writer"));

        // Peer P joins & syncs live state
        const { ws: rawP, messages: msgsP } = await openRawSocket(url);
        rawP.send(JSON.stringify({ type: "join", roomId: "room-del-trans", siteId: "peerP", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_snapshot"));
        const pStart = msgsP.find((m) => m.type === "sync_start");
        rawP.send(JSON.stringify({ type: "sync_ack", roomId: "room-del-trans", syncId: pStart.syncId }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_complete"));

        // Test D: L1 requests sync while 1:writer is deleted: false in lower snapshot
        const { ws: rawL1, messages: msgsL1 } = await openRawSocket(url);
        rawL1.send(JSON.stringify({ type: "join", roomId: "room-del-trans", siteId: "late1", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_request" && m.targetSiteId === "late1"));
        const req1 = msgsP.find((m) => m.type === "sync_request" && m.targetSiteId === "late1");

        // Concurrent delete commits after join request -> upper snapshot now has 1:writer deleted: true
        rawW.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-del-trans",
            envelope: {
              opId: "del:writer:2:1:writer",
              fromSiteId: "writer",
              seq: 2,
              op: { type: "delete", targetId: "1:writer" }
            }
          })
        );
        await waitUntil(() => msgsW.some((m) => m.type === "operation_ack" && m.opId === "del:writer:2:1:writer"));

        const tombstonedSnap = {
          version: 1,
          counter: 1,
          nodes: [{ id: { counter: 1, siteId: "writer" }, originId: "ROOT", value: "A", deleted: true }],
          pendingDeletions: [],
          pendingOperations: []
        };

        // Peer submits valid snapshot containing tombstone -> MUST BE ACCEPTED & relayed
        rawP.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "room-del-trans",
            syncId: req1.syncId,
            targetSiteId: "late1",
            fromSiteId: "peerP",
            snapshot: tombstonedSnap
          })
        );
        await waitUntil(() => msgsL1.some((m) => m.type === "sync_snapshot"));
        rawL1.send(JSON.stringify({ type: "sync_ack", roomId: "room-del-trans", syncId: req1.syncId }));
        await waitUntil(() => msgsL1.some((m) => m.type === "sync_complete"));
        assert.strictEqual(msgsP.some((m) => m.type === "error"), false);

        // Test E: L2 joins when lower snapshot ALREADY has 1:writer deleted: true; peer tries to resurrect deleted: false
        const { ws: rawL2, messages: msgsL2 } = await openRawSocket(url);
        rawL2.send(JSON.stringify({ type: "join", roomId: "room-del-trans", siteId: "late2", sync: true }));
        await waitUntil(() => msgsP.some((m) => m.type === "sync_request" && m.targetSiteId === "late2"));
        const req2 = msgsP.find((m) => m.type === "sync_request" && m.targetSiteId === "late2");

        const resurrectedSnap = {
          version: 1,
          counter: 1,
          nodes: [{ id: { counter: 1, siteId: "writer" }, originId: "ROOT", value: "A", deleted: false }],
          pendingDeletions: [],
          pendingOperations: []
        };
        rawP.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "room-del-trans",
            syncId: req2.syncId,
            targetSiteId: "late2",
            fromSiteId: "peerP",
            snapshot: resurrectedSnap
          })
        );
        await waitUntil(() => msgsP.some((m) => m.code === "INVALID_SNAPSHOT"));
        await new Promise((r) => setTimeout(r, 40));
        assert.strictEqual(msgsL2.some((m) => m.type === "sync_snapshot"), false);

        const persisted = await store.loadRoom("room-del-trans");
        assert.strictEqual(persisted.snapshot.nodes[0].deleted, true);

        rawW.close();
        rawP.close();
        rawL1.close();
        rawL2.close();
      } finally {
        await server.close();
      }
    });
  });
});
