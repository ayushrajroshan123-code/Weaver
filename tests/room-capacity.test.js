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
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "sync-p8a2-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

describe("Phase 8A.2 — Room Capacity Enforcement & Async Join Cleanup", () => {
  test("1. at maxRooms, new-room joins are rejected BEFORE roomStore.loadRoom and never grow roomStates", async () => {
    await withTempDir(async (storageDir) => {
      const baseStore = createFileRoomStore({ dir: storageDir });
      const loadCalls = [];
      const trackedStore = {
        loadRoom(roomId) {
          loadCalls.push(roomId);
          return baseStore.loadRoom(roomId);
        },
        saveRoom(roomId, snapshot) {
          return baseStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: trackedStore,
        maxRooms: 2,
        maxClientsPerRoom: 2
      });
      const { url } = await server.start();

      const sockets = [];
      try {
        const a = new ReplicaSession("site-a");
        const b = new ReplicaSession("site-b");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-1", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-2", replica: b });
        await Promise.all([tA.connect(), tB.connect()]);

        assert.strictEqual(server.getRoomCount(), 2);
        assert.strictEqual(server.getCachedRoomStateCount(), 2);
        assert.deepStrictEqual(loadCalls, ["room-1", "room-2"]);

        // Repeated rejected joins with 10 distinct new room IDs must trigger ZERO extra loadRoom calls and ZERO roomStates growth
        for (let i = 1; i <= 10; i += 1) {
          const { ws, messages } = await openRawSocket(url);
          sockets.push(ws);
          ws.send(JSON.stringify({ type: "join", roomId: `flood-room-${i}`, siteId: `attacker-${i}`, sync: true }));
          await waitUntil(() => messages.some((m) => m.code === "ROOM_LIMIT_REACHED"));
          assert.strictEqual(server.hasCachedRoomState(`flood-room-${i}`), false);
        }

        assert.strictEqual(loadCalls.length, 2, "Rejected rooms at capacity must not call roomStore.loadRoom");
        assert.strictEqual(server.getRoomCount(), 2);
        assert.strictEqual(server.getCachedRoomStateCount(), 2);

        // Existing rooms can STILL accept additional clients within maxClientsPerRoom
        const a2 = new ReplicaSession("site-a2");
        const tA2 = new WebSocketTransportAdapter({ url, roomId: "room-1", replica: a2 });
        const joinedA2 = await tA2.connect();
        assert.strictEqual(joinedA2.memberCount, 2);
        assert.deepStrictEqual(server.getRoomMembers("room-1"), ["site-a", "site-a2"]);
        assert.strictEqual(server.getRoomCount(), 2);
        assert.strictEqual(server.getCachedRoomStateCount(), 2);

        // 3rd client in room-1 hits ROOM_FULL while keeping room-1 state intact
        const extra = await openRawSocket(url);
        sockets.push(extra.ws);
        extra.ws.send(JSON.stringify({ type: "join", roomId: "room-1", siteId: "site-a3", sync: true }));
        await waitUntil(() => extra.messages.some((m) => m.code === "ROOM_FULL"));
        assert.strictEqual(server.hasCachedRoomState("room-1"), true);
        assert.deepStrictEqual(server.getRoomMembers("room-1"), ["site-a", "site-a2"]);

        await Promise.all([tA.close(), tA2.close(), tB.close()]);
      } finally {
        for (const ws of sockets) {
          try { ws.close(); } catch {}
        }
        await server.close();
      }
    });
  });

  test("2. socket disconnect during async room loading leaves zero orphaned roomStates entries", async () => {
    await withTempDir(async (storageDir) => {
      const baseStore = createFileRoomStore({ dir: storageDir });
      const doc = new RGADocument("seed");
      doc.insert(0, "Persisted");
      await baseStore.saveRoom("room-slow", doc.exportSnapshot());

      let releaseLoad;
      let loadStarted;
      const slowStore = {
        loadRoom(roomId) {
          loadStarted?.(roomId);
          return new Promise((resolve, reject) => {
            releaseLoad = () => baseStore.loadRoom(roomId).then(resolve, reject);
          });
        },
        saveRoom(roomId, snapshot) {
          return baseStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: slowStore,
        maxRooms: 1
      });
      const { url } = await server.start();

      try {
        // Case A: Lone client disconnects while loadRoom is still pending
        const loadBeginPromise = new Promise((r) => { loadStarted = r; });
        const { ws } = await openRawSocket(url);
        ws.send(JSON.stringify({ type: "join", roomId: "room-slow", siteId: "aborting-client", sync: true }));
        await loadBeginPromise;

        ws.close();
        await waitUntil(() => ws.readyState === WebSocket.CLOSED);
        releaseLoad();
        await new Promise((r) => setTimeout(r, 40));

        assert.strictEqual(server.getRoomCount(), 0);
        assert.strictEqual(server.getCachedRoomStateCount(), 0);
        assert.strictEqual(server.hasCachedRoomState("room-slow"), false);

        // Case B: First client disconnects mid-load while a second client for the same room is queued behind it
        let releaseFirst;
        let firstStarted;
        const firstGate = new Promise((r) => { firstStarted = r; });
        let calls = 0;
        slowStore.loadRoom = (roomId) => {
          calls += 1;
          if (calls === 1) {
            firstStarted();
            return new Promise((resolve, reject) => {
              releaseFirst = () => baseStore.loadRoom(roomId).then(resolve, reject);
            });
          }
          return baseStore.loadRoom(roomId);
        };

        const rawAbort = await openRawSocket(url);
        rawAbort.ws.send(JSON.stringify({ type: "join", roomId: "room-slow", siteId: "c1", sync: true }));
        await firstGate;

        const c2 = new ReplicaSession("c2");
        const tC2 = new WebSocketTransportAdapter({ url, roomId: "room-slow", replica: c2 });
        const c2ConnectPromise = tC2.connect();

        // Disconnect c1 before its loadRoom resolves
        rawAbort.ws.close();
        await waitUntil(() => rawAbort.ws.readyState === WebSocket.CLOSED);
        releaseFirst();

        await c2ConnectPromise;
        assert.strictEqual(c2.getText(), "Persisted");
        assert.strictEqual(server.getRoomCount(), 1);
        assert.strictEqual(server.getCachedRoomStateCount(), 1);
        assert.strictEqual(server.hasCachedRoomState("room-slow"), true);
        assert.deepStrictEqual(server.getRoomMembers("room-slow"), ["c2"]);

        await tC2.close();
        await waitUntil(() => server.getRoomCount() === 0 && server.getCachedRoomStateCount() === 0);
      } finally {
        await server.close();
      }
    });
  });

  test("3. concurrent joins for the same room succeed cleanly, while racing different rooms obey maxRooms without orphans", async () => {
    await withTempDir(async (storageDir) => {
      const baseStore = createFileRoomStore({ dir: storageDir });
      const doc = new RGADocument("seed-conc");
      doc.insert(0, "SharedInitial");
      await baseStore.saveRoom("room-same", doc.exportSnapshot());

      const delayedStore = {
        async loadRoom(roomId) {
          await new Promise((r) => setTimeout(r, 25));
          return baseStore.loadRoom(roomId);
        },
        saveRoom(roomId, snapshot) {
          return baseStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: delayedStore,
        maxRooms: 1,
        maxClientsPerRoom: 4
      });
      const { url } = await server.start();

      try {
        // Concurrent joins to the SAME room when maxRooms: 1 must both succeed cleanly
        const rA = new ReplicaSession("same-A");
        const rB = new ReplicaSession("same-B");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-same", replica: rA });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-same", replica: rB });

        await Promise.all([tA.connect(), tB.connect()]);
        assert.strictEqual(rA.getText(), "SharedInitial");
        assert.strictEqual(rB.getText(), "SharedInitial");
        assert.strictEqual(server.getRoomCount(), 1);
        assert.strictEqual(server.getCachedRoomStateCount(), 1);
        assert.strictEqual(server.getRoomMembers("room-same").length, 2);

        rA.insert(13, "!");
        await waitUntil(() => rB.getText() === "SharedInitial!");

        await Promise.all([tA.close(), tB.close()]);
        await waitUntil(() => server.getRoomCount() === 0 && server.getCachedRoomStateCount() === 0);

        // Concurrent joins to DIFFERENT rooms when maxRooms: 1 must never exceed 1 room or leak roomStates
        const c1 = new ReplicaSession("race-A");
        const c2 = new ReplicaSession("race-B");
        const race1 = new WebSocketTransportAdapter({ url, roomId: "race-room-1", replica: c1 });
        const race2 = new WebSocketTransportAdapter({ url, roomId: "race-room-2", replica: c2 });

        const outcomes = await Promise.allSettled([race1.connect(), race2.connect()]);
        const fulfilled = outcomes.filter((o) => o.status === "fulfilled");
        const rejected = outcomes.filter((o) => o.status === "rejected");

        assert.strictEqual(fulfilled.length, 1);
        assert.strictEqual(rejected.length, 1);
        assert.match(rejected[0].reason.message, /ROOM_LIMIT_REACHED/);
        assert.strictEqual(server.getRoomCount(), 1);
        assert.strictEqual(server.getCachedRoomStateCount(), 1);

        await Promise.allSettled([race1.close(), race2.close()]);
        await waitUntil(() => server.getRoomCount() === 0 && server.getCachedRoomStateCount() === 0);
      } finally {
        await server.close();
      }
    });
  });

  test("4. disconnect evicts roomStates and subsequent reconnect restores persisted state accurately", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({
        port: 0,
        storageDir,
        maxRooms: 1
      });
      const { url } = await server.start();

      try {
        const s1 = new ReplicaSession("p1");
        const t1 = new WebSocketTransportAdapter({ url, roomId: "room-lifecycle", replica: s1 });
        await t1.connect();
        s1.insert(0, "DurableState");
        await waitUntil(() => server.hasCachedRoomState("room-lifecycle"));
        await new Promise((r) => setTimeout(r, 30));

        await t1.close();
        await waitUntil(() => server.getRoomCount() === 0 && server.getCachedRoomStateCount() === 0);

        const s2 = new ReplicaSession("p2");
        const t2 = new WebSocketTransportAdapter({ url, roomId: "room-lifecycle", replica: s2 });
        await t2.connect();
        assert.strictEqual(s2.getText(), "DurableState");
        assert.strictEqual(server.getRoomCount(), 1);
        assert.strictEqual(server.getCachedRoomStateCount(), 1);

        await t2.close();
        await waitUntil(() => server.getRoomCount() === 0 && server.getCachedRoomStateCount() === 0);
      } finally {
        await server.close();
      }
    });
  });
});
