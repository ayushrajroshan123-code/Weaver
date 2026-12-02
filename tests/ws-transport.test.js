import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { ReplicaSession } from "../replication/replica.js";

/**
 * Polls a predicate deterministically until true or timeout expires.
 * @param {() => boolean} predicate
 * @param {number} [timeoutMs=2000]
 */
async function waitUntil(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

/**
 * Opens a raw WebSocket client for protocol-level verification.
 * @param {string} url
 */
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

describe("WebSocket Transport & Relay Server", () => {
  test("1. room joining confirms membership and tracks room state", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-1", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-1", replica: b });

    try {
      const joinedA = await tA.connect();
      assert.deepStrictEqual(joinedA, {
        type: "joined",
        roomId: "room-1",
        siteId: "siteA",
        memberCount: 1
      });
      assert.strictEqual(tA.isConnected(), true);
      assert.strictEqual(tA.isJoined(), true);

      const joinedB = await tB.connect();
      assert.deepStrictEqual(joinedB, {
        type: "joined",
        roomId: "room-1",
        siteId: "siteB",
        memberCount: 2
      });

      assert.deepStrictEqual(server.getRoomMembers("room-1"), ["siteA", "siteB"]);
      assert.strictEqual(server.getRoomCount(), 1);
    } finally {
      await tA.close();
      await tB.close();
      await server.close();
    }
  });

  test("2. room isolation prevents operations from leaking across rooms", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const c = new ReplicaSession("siteC");

    const tA = new WebSocketTransportAdapter({ url, roomId: "room-alpha", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-alpha", replica: b });
    const tC = new WebSocketTransportAdapter({ url, roomId: "room-beta", replica: c });

    try {
      await Promise.all([tA.connect(), tB.connect(), tC.connect()]);

      a.insert(0, "AlphaSecret");
      await waitUntil(() => b.getText() === "AlphaSecret");

      // Give room-beta a brief moment and confirm it received nothing
      await new Promise((r) => setTimeout(r, 40));
      assert.strictEqual(c.getText(), "");
      assert.strictEqual(c.getExchangeStats().received, 0);
      assert.strictEqual(server.getRoomCount(), 2);
    } finally {
      await Promise.all([tA.close(), tB.close(), tC.close()]);
      await server.close();
    }
  });

  test("3. operation relay excludes originating sender from receiving its own broadcast", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-echo", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-echo", replica: b });

    try {
      await Promise.all([tA.connect(), tB.connect()]);

      a.insert(0, "Hi");
      await waitUntil(() => b.getText() === "Hi");
      await new Promise((r) => setTimeout(r, 30));

      assert.strictEqual(a.getExchangeStats().sent, 2);
      assert.strictEqual(a.getExchangeStats().received, 0);
      assert.strictEqual(b.getExchangeStats().received, 2);
    } finally {
      await Promise.all([tA.close(), tB.close()]);
      await server.close();
    }
  });

  test("4. invalid protocol messages are rejected safely without relaying", async () => {
    const server = createSyncWebSocketServer({ port: 0, maxMessageBytes: 512 });
    const { url } = await server.start();

    const { ws: raw1, messages: msgs1 } = await openRawSocket(url);
    const { ws: raw2, messages: msgs2 } = await openRawSocket(url);

    try {
      // 4a. Operation sent before joining
      raw1.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-sec",
          envelope: {
            opId: "ins:1:ghost",
            fromSiteId: "ghost",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "ghost" }, originId: "ROOT", value: "X" }
          }
        })
      );
      await waitUntil(() => msgs1.length >= 1);
      assert.strictEqual(msgs1[0].type, "error");
      assert.strictEqual(msgs1[0].code, "NOT_JOINED");

      // 4b. Malformed JSON
      raw1.send("{not-valid-json");
      await waitUntil(() => msgs1.length >= 2);
      assert.strictEqual(msgs1[1].type, "error");
      assert.strictEqual(msgs1[1].code, "INVALID_MESSAGE");

      // Join raw1 as siteA and raw2 as siteB in room-sec
      raw1.send(JSON.stringify({ type: "join", roomId: "room-sec", siteId: "siteA" }));
      raw2.send(JSON.stringify({ type: "join", roomId: "room-sec", siteId: "siteB" }));
      await waitUntil(() => msgs1.length >= 3 && msgs2.length >= 1);
      assert.strictEqual(msgs1[2].type, "joined");
      assert.strictEqual(msgs2[0].type, "joined");

      // 4c. Sender identity spoofing (raw1 joined as siteA, claims fromSiteId: "siteB")
      raw1.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-sec",
          envelope: {
            opId: "ins:1:siteB",
            fromSiteId: "siteB",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "siteB" }, originId: "ROOT", value: "X" }
          }
        })
      );
      await waitUntil(() => msgs1.length >= 4);
      assert.strictEqual(msgs1[3].type, "error");
      assert.strictEqual(msgs1[3].code, "SENDER_MISMATCH");

      // 4d. Oversized message (> 512 bytes)
      raw1.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-sec",
          envelope: {
            opId: "ins:1:siteA",
            fromSiteId: "siteA",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "siteA" }, originId: "ROOT", value: "A" },
            padding: "x".repeat(600)
          }
        })
      );
      await waitUntil(() => msgs1.length >= 5);
      assert.strictEqual(msgs1[4].type, "error");
      assert.strictEqual(msgs1[4].code, "PAYLOAD_TOO_LARGE");

      // 4e. Duplicate siteId in same room rejected
      const observer = new WebSocketTransportAdapter({ url, roomId: "room-sec", siteId: "siteA" });
      await assert.rejects(() => observer.connect(), /SITE_ID_IN_USE/);

      // Ensure raw2 never received any invalid/spoofed operations
      await new Promise((r) => setTimeout(r, 30));
      assert.strictEqual(msgs2.length, 1);
    } finally {
      raw1.close();
      raw2.close();
      await server.close();
    }
  });

  test("5. disconnect cleans up room membership and empties idle rooms", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-clean", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-clean", replica: b });

    try {
      await Promise.all([tA.connect(), tB.connect()]);
      assert.deepStrictEqual(server.getRoomMembers("room-clean"), ["siteA", "siteB"]);
      assert.strictEqual(server.getRoomCount(), 1);

      await tA.close();
      await waitUntil(() => server.getRoomMembers("room-clean").length === 1);
      assert.deepStrictEqual(server.getRoomMembers("room-clean"), ["siteB"]);
      assert.strictEqual(tA.isConnected(), false);
      assert.strictEqual(tA.isJoined(), false);

      await tB.close();
      await waitUntil(() => server.getRoomCount() === 0);
      assert.deepStrictEqual(server.getRoomMembers("room-clean"), []);
    } finally {
      await server.close();
    }
  });

  test("6. two clients synchronize sequential and concurrent edits over real WebSocket connections", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const tA = new WebSocketTransportAdapter({ url, roomId: "room-sync", replica: a });
    const tB = new WebSocketTransportAdapter({ url, roomId: "room-sync", replica: b });

    try {
      await Promise.all([tA.connect(), tB.connect()]);

      // Client A inserts initial text
      a.insert(0, "Hello");
      await waitUntil(() => b.getText() === "Hello");

      // Client B edits synchronized content (append + delete)
      b.insert(5, " World");
      b.delete(0); // delete 'H'

      await waitUntil(() => a.getText() === "ello World");

      assert.strictEqual(a.getText(), "ello World");
      assert.strictEqual(b.getText(), "ello World");
      assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());

      // Concurrent edits from both clients before network round-trip settles
      a.insert(0, "[A]");
      b.insert(0, "[B]");

      await waitUntil(() => a.getText() === b.getText() && a.getText().length === 16);

      // Tie-break at ROOT: [B] (counter 13, siteB) precedes [A] (counter 13, siteA)
      assert.strictEqual(a.getText(), "[B][A]ello World");
      assert.strictEqual(b.getText(), "[B][A]ello World");
      assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
      assert.deepStrictEqual(a.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
      assert.deepStrictEqual(b.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    } finally {
      await Promise.all([tA.close(), tB.close()]);
      await server.close();
    }
  });
});
