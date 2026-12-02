import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";

async function waitUntil(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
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

// ============================================================================
// Snapshot Correctness (3 Tests)
// ============================================================================
describe("Late-Join Sync: Snapshot Correctness", () => {
  test("1. snapshot export and import preserve text, tree structure, tombstones, sibling order, clock, and pending state", () => {
    const source = new RGADocument("siteA");
    source.insert(0, "ABC");
    source.delete(1); // tombstone 'B' (2:siteA)
    // Concurrent sibling under 'A' (1:siteA) with higher counter
    source.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "siteB" },
      originId: "1:siteA",
      value: "Z"
    });
    // Pending out-of-order delete & insert
    source.applyRemote({ type: "delete", targetId: "9:siteC" });
    source.applyRemote({
      type: "insert",
      id: { counter: 10, siteId: "siteC" },
      originId: "9:siteC",
      value: "Q"
    });

    const snapshot = source.exportSnapshot();
    const target = new RGADocument("siteD");
    target.importSnapshot(snapshot);

    assert.strictEqual(target.getText(), source.getText());
    assert.strictEqual(target.getText(), "AZC");
    assert.deepStrictEqual(target.getVisibleNodes(), source.getVisibleNodes());
    assert.strictEqual(target.getCounter(), 10);
    assert.strictEqual(target.getNode("2:siteA").deleted, true);
    assert.deepStrictEqual(target.getNode("1:siteA").children, ["5:siteB", "2:siteA"]);
    assert.deepStrictEqual(target.getPendingCount(), { origins: 1, operations: 1, deletions: 1 });

    // Resolving the pending parent after snapshot import applies tombstone + unbuffers child
    target.applyRemote({
      type: "insert",
      id: { counter: 9, siteId: "siteC" },
      originId: "ROOT",
      value: "P"
    });
    assert.strictEqual(target.getText(), "QAZC");
    assert.strictEqual(target.getNode("9:siteC").deleted, true);
    assert.deepStrictEqual(target.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
  });

  test("2. snapshot export/import enforce defensive copying and allow continued editing", () => {
    const a = new ReplicaSession("siteA");
    a.insert(0, "Hi");
    const snapshot = a.exportSnapshot();

    const b = new ReplicaSession("siteB");
    b.importSnapshot(snapshot);

    // Mutate snapshot object after export/import
    snapshot.counter = 999;
    snapshot.nodes[0].value = "X";
    snapshot.nodes[0].deleted = true;
    snapshot.pendingDeletions.push("99:fake");

    assert.strictEqual(a.getText(), "Hi");
    assert.strictEqual(b.getText(), "Hi");
    assert.strictEqual(b.getCounter(), 2);

    // Late-joiner generates strictly advancing counter and can sync back
    const ops = b.insert(2, "!");
    assert.strictEqual(ops[0].id.counter, 3);
    assert.strictEqual(ops[0].id.siteId, "siteB");
    assert.strictEqual(ops[0].originId, "2:siteA");

    a.receive({ opId: "ins:3:siteB", fromSiteId: "siteB", seq: 1, op: ops[0] });
    assert.strictEqual(a.getText(), "Hi!");
    assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
  });

  test("3. invalid snapshots and imports into non-empty documents are rejected atomically", () => {
    // Non-empty document refuses overwrite
    const nonEmpty = new RGADocument("siteA");
    nonEmpty.insert(0, "X");
    assert.throws(
      () => nonEmpty.importSnapshot({ version: 1, counter: 0, nodes: [] }),
      /non-empty document/
    );
    assert.strictEqual(nonEmpty.getText(), "X");

    // Malformed snapshots fail without mutating empty doc
    const badSnapshots = [
      null,
      { version: 2, counter: 0, nodes: [] },
      { version: 1, counter: -1, nodes: [] },
      {
        version: 1,
        counter: 1,
        nodes: [{ id: { counter: 5, siteId: "a" }, originId: "ROOT", value: "A", deleted: false }]
      },
      {
        version: 1,
        counter: 2,
        nodes: [
          { id: { counter: 1, siteId: "a" }, originId: "ROOT", value: "A", deleted: false },
          { id: { counter: 1, siteId: "a" }, originId: "ROOT", value: "B", deleted: false }
        ]
      },
      {
        version: 1,
        counter: 2,
        nodes: [{ id: { counter: 2, siteId: "a" }, originId: "1:missing", value: "A", deleted: false }]
      },
      {
        version: 1,
        counter: 2,
        nodes: [{ id: { counter: 2, siteId: "a" }, originId: "5:b", value: "A", deleted: false }]
      },
      {
        version: 1,
        counter: 2,
        nodes: [{ id: { counter: 2, siteId: "a" }, originId: "2:a", value: "A", deleted: false }]
      }
    ];

    for (const bad of badSnapshots) {
      const target = new RGADocument("siteB");
      assert.throws(() => target.importSnapshot(bad));
      assert.strictEqual(target.getText(), "");
      assert.strictEqual(target.getCounter(), 0);
    }
  });
});

// ============================================================================
// Late Joining Over Real WebSockets (2 Tests)
// ============================================================================
describe("Late-Join Sync: Multi-Participant WebSocket Scenarios", () => {
  test("4. second replica joins existing room, receives structural snapshot with tombstones, and collaborates", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-late", replica: a });

    try {
      await tA.connect();
      a.insert(0, "Hello World");
      a.delete(5); // delete space -> "HelloWorld"
      a.insert(5, "-"); // "Hello-World"

      const b = new ReplicaSession("siteB");
      const tB = new WebSocketTransportAdapter({ url, roomId: "room-late", replica: b });

      try {
        await tB.connect();
        assert.strictEqual(tB.getSyncState(), "synchronized");
        assert.strictEqual(b.getText(), "Hello-World");
        assert.deepStrictEqual(b.getVisibleNodes(), a.getVisibleNodes());
        assert.strictEqual(b.getNode("6:siteA").deleted, true);
        assert.strictEqual(b.getCounter(), a.getCounter());

        // B edits after late-join sync and A receives it
        b.insert(11, "!");
        b.delete(0); // delete 'H'

        await waitUntil(() => a.getText() === "ello-World!");
        assert.strictEqual(b.getText(), "ello-World!");
        assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
      } finally {
        await tB.close();
      }
    } finally {
      await tA.close();
      await server.close();
    }
  });

  test("5. third replica joins after two participants have collaborated and all three converge", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-3way", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-3way", replica: b });

    try {
      await tA.connect();
      a.insert(0, "Start");
      await tB.connect();

      assert.strictEqual(b.getText(), "Start");

      // Both A and B collaborate before C joins
      b.insert(5, " End");
      await waitUntil(() => a.getText() === "Start End");
      a.delete(0); // "tart End"
      await waitUntil(() => b.getText() === "tart End");

      // Replica C joins late
      const c = new ReplicaSession("siteC");
      const tC = new WebSocketTransportAdapter({ url, roomId: "room-3way", replica: c });

      try {
        await tC.connect();
        assert.strictEqual(c.getText(), "tart End");
        assert.deepStrictEqual(c.getVisibleNodes(), a.getVisibleNodes());

        // All three edit concurrently
        a.insert(0, "S");
        c.insert(8, "!");
        b.delete(4); // delete space between 'tart' and 'End'

        await waitUntil(
          () => a.getText() === b.getText() && b.getText() === c.getText() && a.getText() === "StartEnd!"
        );

        for (const r of [a, b, c]) {
          assert.strictEqual(r.getText(), "StartEnd!");
          assert.deepStrictEqual(r.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
        }
        assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
        assert.deepStrictEqual(b.getVisibleNodes(), c.getVisibleNodes());
      } finally {
        await tC.close();
      }
    } finally {
      await Promise.all([tA.close(), tB.close()]);
      await server.close();
    }
  });
});

// ============================================================================
// Race Conditions & Disconnect Handling (3 Tests)
// ============================================================================
describe("Late-Join Sync: Race Conditions & Protocol Safety", () => {
  test("6. operations generated during snapshot transfer (and overlapping snapshot ops) are neither lost nor duplicated", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const { ws: rawA, messages: msgsA } = await openRawSocket(url);

    // Manually operate rawA as an active synchronized peer to deterministically stage the race
    rawA.send(JSON.stringify({ type: "join", roomId: "room-race", siteId: "siteA", sync: true }));
    await waitUntil(() => msgsA.some((m) => m.type === "joined"));

    // Initial pre-join edit on A
    const initOps = a.insert(0, "Base");
    for (let i = 0; i < initOps.length; i += 1) {
      rawA.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-race",
          envelope: a.getOutboundLog()[i]
        })
      );
    }

    const b = new ReplicaSession("siteB");
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-race", replica: b });

    try {
      const connectPromise = tB.connect();

      // Wait for server to ask A for snapshot
      await waitUntil(() => msgsA.some((m) => m.type === "sync_request"));
      const syncReq = msgsA.find((m) => m.type === "sync_request");

      // A takes snapshot of "Base"
      const snapshot = a.exportSnapshot();

      // RACE 1: Before sending sync_snapshot, A ALSO sends an overlapping operation ALREADY in snapshot
      // (simulating an in-flight op during join) AND a brand new post-snapshot operation!
      const overlappingEnv = a.getOutboundLog()[0];
      rawA.send(JSON.stringify({ type: "operation", roomId: "room-race", envelope: overlappingEnv }));

      const postSnapshotOps = a.insert(4, "+Live"); // 5 new ops NOT in snapshot
      const allLogs = a.getOutboundLog();
      for (const env of allLogs.slice(4)) {
        rawA.send(JSON.stringify({ type: "operation", roomId: "room-race", envelope: env }));
      }

      // Ensure B has entered synchronizing state and received those ops BEFORE snapshot arrives
      await waitUntil(() => tB.getSyncState() === "synchronizing");
      await new Promise((r) => setTimeout(r, 40));

      // Now A finally delivers the earlier snapshot
      rawA.send(
        JSON.stringify({
          type: "sync_snapshot",
          roomId: "room-race",
          syncId: syncReq.syncId,
          targetSiteId: syncReq.targetSiteId,
          fromSiteId: "siteA",
          snapshot
        })
      );

      await connectPromise;

      assert.strictEqual(tB.getSyncState(), "synchronized");
      assert.strictEqual(b.getText(), "Base+Live");
      assert.deepStrictEqual(b.getVisibleNodes(), a.getVisibleNodes());
      assert.deepStrictEqual(b.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    } finally {
      await tB.close();
      rawA.close();
      await server.close();
    }
  });

  test("7. disconnect of snapshot provider during sync fails cleanly or fails over to another synchronized peer", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    // Case A: Sole provider disconnects before sending snapshot -> joiner does NOT falsely complete sync
    const { ws: rawA, messages: msgsA } = await openRawSocket(url);
    rawA.send(JSON.stringify({ type: "join", roomId: "room-fail", siteId: "siteA", sync: true }));
    await waitUntil(() => msgsA.some((m) => m.type === "joined"));

    const bFail = new ReplicaSession("siteB");
    const tBFail = new WebSocketTransportAdapter({ url, roomId: "room-fail", replica: bFail });

    try {
      const joinPromise = tBFail.connect();
      await waitUntil(() => msgsA.some((m) => m.type === "sync_request"));

      // Provider A disconnects without sending snapshot
      rawA.close();

      await assert.rejects(() => joinPromise, /SYNC_PROVIDER_DISCONNECTED/);
      assert.strictEqual(tBFail.getSyncState(), "disconnected");
      assert.strictEqual(tBFail.isJoined(), false);

      // Case B: Provider 1 disconnects while synchronized Provider 2 remains -> server fails over to Provider 2
      const { ws: rawP1, messages: msgsP1 } = await openRawSocket(url);
      rawP1.send(JSON.stringify({ type: "join", roomId: "room-failover", siteId: "p1", sync: true }));
      await waitUntil(() => msgsP1.some((m) => m.type === "joined"));

      const p2 = new ReplicaSession("p2");
      const tP2 = new WebSocketTransportAdapter({ url, roomId: "room-failover", replica: p2 });
      const p2Connect = tP2.connect();

      // rawP1 completes initial sync for p2 so both p1 and p2 are synchronized in the room
      await waitUntil(() => msgsP1.some((m) => m.type === "sync_request" && m.targetSiteId === "p2"));
      const reqForP2 = msgsP1.find((m) => m.type === "sync_request" && m.targetSiteId === "p2");
      rawP1.send(
        JSON.stringify({
          type: "sync_snapshot",
          roomId: "room-failover",
          syncId: reqForP2.syncId,
          targetSiteId: "p2",
          fromSiteId: "p1",
          snapshot: { version: 1, counter: 0, nodes: [] }
        })
      );
      await p2Connect;
      p2.insert(0, "FailoverOK");

      const joiner = new ReplicaSession("late");
      const tJoiner = new WebSocketTransportAdapter({ url, roomId: "room-failover", replica: joiner });

      try {
        const failoverJoin = tJoiner.connect();
        await waitUntil(() => msgsP1.some((m) => m.type === "sync_request" && m.targetSiteId === "late"));
        // Drop rawP1 before replying; server must reassign sync_request to tP2
        rawP1.close();

        await failoverJoin;
        assert.strictEqual(tJoiner.getSyncState(), "synchronized");
        assert.strictEqual(joiner.getText(), "FailoverOK");
        assert.deepStrictEqual(joiner.getVisibleNodes(), p2.getVisibleNodes());
      } finally {
        await tJoiner.close();
        await tP2.close();
      }
    } finally {
      await tBFail.close();
      await server.close();
    }
  });

  test("8. server rejects unauthorized snapshots, premature operations during sync, and oversized snapshots", async () => {
    const server = createSyncWebSocketServer({ port: 0, maxMessageBytes: 512 });
    const { url } = await server.start();

    const { ws: rawA, messages: msgsA } = await openRawSocket(url);
    const { ws: rawB, messages: msgsB } = await openRawSocket(url);

    try {
      rawA.send(JSON.stringify({ type: "join", roomId: "room-guard", siteId: "siteA", sync: true }));
      await waitUntil(() => msgsA.some((m) => m.type === "joined"));

      // Unsolicited sync_snapshot from rawA when no sync is pending
      rawA.send(
        JSON.stringify({
          type: "sync_snapshot",
          roomId: "room-guard",
          syncId: "sync-fake",
          snapshot: { version: 1, counter: 0, nodes: [] }
        })
      );
      await waitUntil(() => msgsA.some((m) => m.type === "error"));
      assert.strictEqual(msgsA.find((m) => m.type === "error").code, "UNAUTHORIZED_SNAPSHOT");

      // rawB joins with sync: true -> rawB is synchronizing, rawA gets sync_request
      rawB.send(JSON.stringify({ type: "join", roomId: "room-guard", siteId: "siteB", sync: true }));
      await waitUntil(() => msgsA.some((m) => m.type === "sync_request"));
      const req = msgsA.find((m) => m.type === "sync_request");

      // rawB tries to send operation while still synchronizing
      rawB.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-guard",
          envelope: {
            opId: "ins:1:siteB",
            fromSiteId: "siteB",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "siteB" }, originId: "ROOT", value: "X" }
          }
        })
      );
      await waitUntil(() => msgsB.some((m) => m.type === "error"));
      assert.strictEqual(msgsB.find((m) => m.type === "error").code, "SYNC_IN_PROGRESS");

      // rawA attempts to send an oversized snapshot (> 512 bytes)
      const largeNodes = Array.from({ length: 12 }, (_, i) => ({
        id: { counter: i + 1, siteId: "siteA" },
        originId: i === 0 ? "ROOT" : `${i}:siteA`,
        value: "a",
        deleted: false
      }));
      rawA.send(
        JSON.stringify({
          type: "sync_snapshot",
          roomId: "room-guard",
          syncId: req.syncId,
          targetSiteId: "siteB",
          fromSiteId: "siteA",
          snapshot: { version: 1, counter: 12, nodes: largeNodes }
        })
      );
      await waitUntil(() => msgsA.filter((m) => m.type === "error").length >= 2);
      const errorsA = msgsA.filter((m) => m.type === "error");
      assert.strictEqual(errorsA[1].code, "PAYLOAD_TOO_LARGE");
    } finally {
      rawA.close();
      rawB.close();
      await server.close();
    }
  });
});
