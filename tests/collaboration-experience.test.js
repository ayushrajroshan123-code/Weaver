import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import {
  checkSnapshotCompatibility,
  normalizeJoinRoomInput,
  findDocumentsForRoom,
  buildRoomInviteUrl,
  parseInviteRoomFromUrl,
  copyTextToClipboard,
  describeLocalSaveStatus,
  describeCollaborationStatus
} from "../frontend/collaboration.js";

async function waitUntil(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe("Collaboration Experience: State Model & Protocol Transitions", () => {
  test("1. distinguishes connecting -> connected -> synchronizing -> synchronized over real WebSocket handshake", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const statesA = [];
    const tA = new WebSocketTransportAdapter({
      url,
      roomId: "room-states",
      replica: a,
      onSyncStateChange: (ev) => statesA.push(ev)
    });

    const b = new ReplicaSession("siteB");
    const statesB = [];
    const tB = new WebSocketTransportAdapter({
      url,
      roomId: "room-states",
      replica: b,
      onSyncStateChange: (ev) => statesB.push(ev)
    });

    try {
      await tA.connect();
      a.insert(0, "RoomState");
      assert.deepStrictEqual(
        statesA.map((s) => s.state),
        ["connecting", "connected", "synchronized"]
      );
      assert.strictEqual(statesA[2].solo, true);

      // WebSocket open ("connected") does not falsely allow sends before sync_complete
      assert.throws(() => tB.send({ opId: "x", fromSiteId: "siteB", seq: 1, op: { type: "delete", targetId: "1:a" } }));

      await tB.connect();
      assert.deepStrictEqual(
        statesB.map((s) => s.state),
        ["connecting", "connected", "synchronizing", "synchronized"]
      );
      assert.strictEqual(b.getText(), "RoomState");

      // Disconnection transitions cleanly
      await tB.close();
      assert.strictEqual(tB.getSyncState(), "disconnected");
      assert.strictEqual(tB.isConnected(), false);
    } finally {
      await tA.close();
      await tB.close();
      await server.close();
    }
  });

  test("2. describeCollaborationStatus and describeLocalSaveStatus provide honest readouts without fabricating sync or acks", () => {
    const connectedOnly = describeCollaborationStatus({ phase: "connected", roomId: "r1" });
    assert.strictEqual(connectedOnly.badgeLabel, "Connected");
    assert.strictEqual(connectedOnly.syncText, "Joining room…");

    const synchronizing = describeCollaborationStatus({ phase: "synchronizing", roomId: "r1" });
    assert.strictEqual(synchronizing.badgeState, "synchronizing");
    assert.strictEqual(synchronizing.badgeLabel, "Synchronizing");

    const soloJoined = describeCollaborationStatus({
      phase: "synchronized",
      roomId: "r1",
      siteId: "s1",
      soloAtJoin: true
    });
    assert.strictEqual(soloJoined.badgeState, "connected");
    assert.strictEqual(soloJoined.badgeLabel, "Connected");
    assert.strictEqual(soloJoined.connectionText, "Connected");
    assert.ok(!/synchronized|synced/i.test(soloJoined.syncText));
    assert.ok(soloJoined.explanation.includes("No other active peer"));

    const liveJoined = describeCollaborationStatus({
      phase: "synchronized",
      roomId: "r1",
      siteId: "s1",
      soloAtJoin: false
    });
    assert.strictEqual(liveJoined.badgeState, "connected");
    assert.strictEqual(liveJoined.badgeLabel, "Connected");
    assert.ok(!/synchronized|synced/i.test(liveJoined.syncText));
    assert.ok(liveJoined.explanation.includes("acknowledgements are not tracked"));

    const conflict = describeCollaborationStatus({ phase: "conflict", roomId: "r1" });
    assert.strictEqual(conflict.badgeLabel, "Offline conflict");
    assert.strictEqual(conflict.isError, true);

    const err = describeCollaborationStatus({ phase: "error" });
    assert.strictEqual(err.badgeLabel, "Connection error");
    assert.strictEqual(err.connectionText, "Connection error");
    assert.ok(!/synchronized|synced/i.test(err.syncText));

    const saving = describeLocalSaveStatus({ state: "saving" });
    assert.strictEqual(saving.label, "Saving…");
    assert.strictEqual(saving.isError, false);

    const saved = describeLocalSaveStatus({ state: "saved" });
    assert.strictEqual(saved.label, "Saved to browser");
    assert.ok(saved.title.includes("browser"));
    assert.strictEqual(saved.isError, false);

    const saveErr = describeLocalSaveStatus({ state: "error", detail: "QuotaExceededError" });
    assert.strictEqual(saveErr.label, "Save error");
    assert.ok(saveErr.title.includes("QuotaExceededError"));
    assert.strictEqual(saveErr.isError, true);
  });
});

describe("Collaboration Experience: Divergence Detection & Safe Reconnect", () => {
  test("3. checkSnapshotCompatibility detects safe subsets vs divergent offline inserts, deletes, and conflicts", () => {
    const base = new ReplicaSession("s1");
    base.insert(0, "Hello");
    const snapBase = base.exportSnapshot();

    const empty = new ReplicaSession("empty").exportSnapshot();
    assert.strictEqual(checkSnapshotCompatibility(empty, snapBase).compatible, true);

    // Identical snapshots
    const exact = checkSnapshotCompatibility(snapBase, snapBase);
    assert.strictEqual(exact.compatible, true);
    assert.strictEqual(exact.identical, true);

    // Remote fast-forwarded cleanly ahead of local
    const ahead = new ReplicaSession("s2");
    ahead.importSnapshot(snapBase);
    ahead.insert(5, " World");
    ahead.delete(0); // tombstone 'H'
    const fastFwd = checkSnapshotCompatibility(snapBase, ahead.exportSnapshot());
    assert.strictEqual(fastFwd.compatible, true);
    assert.strictEqual(fastFwd.identical, false);
    assert.strictEqual(fastFwd.reason, "safe_fast_forward");

    // Local has an offline insertion not present remotely
    const localInsert = new ReplicaSession("s1-off");
    localInsert.importSnapshot(snapBase);
    localInsert.insert(5, "!");
    const divInsert = checkSnapshotCompatibility(localInsert.exportSnapshot(), ahead.exportSnapshot());
    assert.strictEqual(divInsert.compatible, false);
    assert.strictEqual(divInsert.reason, "local_unshared_nodes");

    // Local has an offline deletion still visible remotely
    const localDelete = new ReplicaSession("s1-del");
    localDelete.importSnapshot(snapBase);
    localDelete.delete(1); // deletes 'e'
    const divDelete = checkSnapshotCompatibility(localDelete.exportSnapshot(), snapBase);
    assert.strictEqual(divDelete.compatible, false);
    assert.strictEqual(divDelete.reason, "local_unshared_deletions");

    // Pending operation missing remotely
    const localPending = new ReplicaSession("s1-pend");
    localPending.receive({
      opId: "ins:9:remote",
      fromSiteId: "remote",
      seq: 1,
      op: { type: "insert", id: { counter: 9, siteId: "remote" }, originId: "8:remote", value: "X" }
    });
    const divPending = checkSnapshotCompatibility(localPending.exportSnapshot(), snapBase);
    assert.strictEqual(divPending.compatible, false);
    assert.strictEqual(divPending.reason, "local_pending_operations");
  });

  test("4. reconnecting with divergent offline edits aborts snapshot overwrite and preserves local state", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const peer = new ReplicaSession("site-peer");
    const tPeer = new WebSocketTransportAdapter({ url, roomId: "room-div", replica: peer });

    // Local replica starts synced at "Shared", disconnects, and gets offline edits
    const base = new ReplicaSession("site-local");
    base.insert(0, "Shared");
    const baseSnap = base.exportSnapshot();

    peer.importSnapshot(baseSnap);
    await tPeer.connect();
    peer.insert(6, " + Peer");

    const offlineReplica = new ReplicaSession("site-local-reopen");
    offlineReplica.importSnapshot(baseSnap);
    offlineReplica.insert(6, " + Offline");

    const tOffline = new WebSocketTransportAdapter({
      url,
      roomId: "room-div",
      replica: offlineReplica,
      checkSyncCompatibility: ({ localSnapshot, remoteSnapshot }) =>
        checkSnapshotCompatibility(localSnapshot, remoteSnapshot),
      replaceReplicaForSync: (sid) => new ReplicaSession(sid)
    });

    try {
      await assert.rejects(() => tOffline.connect(), (err) => err.code === "SYNC_DIVERGENCE_CONFLICT");

      // Neither side lost or corrupted its state
      assert.strictEqual(offlineReplica.getText(), "Shared + Offline");
      assert.strictEqual(peer.getText(), "Shared + Peer");
      assert.strictEqual(tOffline.isJoined(), false);

      // Creating a clean new replica for the same room safely joins peer state without touching offlineReplica
      const freshCopy = new ReplicaSession("site-fresh-copy");
      const tFresh = new WebSocketTransportAdapter({ url, roomId: "room-div", replica: freshCopy });
      await tFresh.connect();
      assert.strictEqual(freshCopy.getText(), "Shared + Peer");
      assert.strictEqual(offlineReplica.getText(), "Shared + Offline");
      await tFresh.close();

      // Reconnecting a compatible non-divergent replica fast-forwards seamlessly
      const staleSafe = new ReplicaSession("site-stale-safe");
      staleSafe.importSnapshot(baseSnap);
      let activeRef = staleSafe;
      const tSafe = new WebSocketTransportAdapter({
        url,
        roomId: "room-div",
        replica: staleSafe,
        checkSyncCompatibility: ({ localSnapshot, remoteSnapshot }) =>
          checkSnapshotCompatibility(localSnapshot, remoteSnapshot),
        replaceReplicaForSync: (sid) => new ReplicaSession(sid),
        onReplicaReplaced: (next) => {
          activeRef = next;
        }
      });
      await tSafe.connect();
      assert.strictEqual(activeRef.getText(), "Shared + Peer");
      activeRef.insert(13, "!");
      await waitUntil(() => peer.getText() === "Shared + Peer!");
      await tSafe.close();
    } finally {
      await tOffline.close();
      await tPeer.close();
      await server.close();
    }
  });
});

describe("Collaboration Experience: Room Joining, Sharing & Invite Links", () => {
  test("5. validates room IDs, resolves existing local documents, and builds/parses invite URLs", () => {
    assert.deepStrictEqual(normalizeJoinRoomInput("  room-abc  "), {
      ok: true,
      roomId: "room-abc",
      error: null
    });
    assert.strictEqual(normalizeJoinRoomInput("   ").ok, false);
    assert.strictEqual(normalizeJoinRoomInput("room\nbad").ok, false);
    assert.strictEqual(normalizeJoinRoomInput("x".repeat(129)).ok, false);

    const docs = [
      { id: "d1", roomId: "room-alpha", title: "Old Alpha", updatedAt: 100 },
      { id: "d2", roomId: "room-beta", title: "Beta", updatedAt: 300 },
      { id: "d3", roomId: "room-alpha", title: "Newer Alpha", updatedAt: 500 }
    ];
    const matches = findDocumentsForRoom(docs, "room-alpha");
    assert.deepStrictEqual(
      matches.map((d) => d.id),
      ["d3", "d1"]
    );
    assert.deepStrictEqual(findDocumentsForRoom(docs, "room-unknown"), []);

    const invite = buildRoomInviteUrl("http://127.0.0.1:5173/?foo=1#bar", "room-alpha");
    assert.strictEqual(invite, "http://127.0.0.1:5173/?room=room-alpha");

    assert.deepStrictEqual(parseInviteRoomFromUrl(invite), {
      hasInvite: true,
      valid: true,
      roomId: "room-alpha",
      error: null
    });

    const missing = parseInviteRoomFromUrl("http://127.0.0.1:5173/");
    assert.strictEqual(missing.hasInvite, false);

    const invalidInvite = parseInviteRoomFromUrl("http://127.0.0.1:5173/?room=%20%20");
    assert.strictEqual(invalidInvite.hasInvite, true);
    assert.strictEqual(invalidInvite.valid, false);
    assert.ok(invalidInvite.error);
  });

  test("6. copyTextToClipboard reports honest success and honest clipboard errors", async () => {
    let copiedValue = null;
    const goodRes = await copyTextToClipboard("room-123", {
      async writeText(val) {
        copiedValue = val;
      }
    });
    assert.deepStrictEqual(goodRes, { ok: true, error: null });
    assert.strictEqual(copiedValue, "room-123");

    const deniedRes = await copyTextToClipboard("room-123", {
      async writeText() {
        throw new Error("Permission denied");
      }
    });
    assert.strictEqual(deniedRes.ok, false);
    assert.ok(deniedRes.error.includes("Permission denied"));

    const unavailableRes = await copyTextToClipboard("room-123", null);
    assert.strictEqual(unavailableRes.ok, false);
    assert.ok(unavailableRes.error.includes("unavailable"));
  });
});
