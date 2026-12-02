import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { WebSocket as WsClient } from "ws";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import {
  createSyncWebSocketServer,
  normalizeOrigin,
  parseServerEnvConfig
} from "../server/ws-server.js";

async function waitUntil(predicate, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function connectWithWsClient(url, headers = undefined, onOpenAttempt = null) {
  return new Promise((resolve, reject) => {
    const ws = new WsClient(url, headers ? { headers } : undefined);
    const messages = [];
    let opened = false;
    ws.on("message", (data) => {
      messages.push(JSON.parse(data.toString("utf8")));
    });
    ws.once("open", () => {
      opened = true;
      if (typeof onOpenAttempt === "function") onOpenAttempt();
      resolve({ ws, messages });
    });
    ws.once("unexpected-response", (_req, res) => {
      const err = new Error(`HTTP ${res.statusCode} ${res.statusMessage}`);
      err.statusCode = res.statusCode;
      reject(err);
    });
    ws.once("error", (err) => {
      if (!opened) reject(err);
    });
  });
}

async function withTempDir(fn) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "sync-p8a-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

describe("Phase 8A — Release-Critical Security & Integrity Hardening", () => {
  test("1. Origin normalization, allowlist enforcement, missing Origin policy, and production config fail-safe", async () => {
    // Exact URL normalization without wildcards or substrings
    assert.strictEqual(normalizeOrigin("HTTPS://Example.COM/"), "https://example.com");
    assert.strictEqual(normalizeOrigin("http://127.0.0.1:5173"), "http://127.0.0.1:5173");
    assert.strictEqual(normalizeOrigin("*"), null);
    assert.strictEqual(normalizeOrigin("https://*.example.com"), null);
    assert.strictEqual(normalizeOrigin("null"), null);
    assert.strictEqual(normalizeOrigin("https://example.com/path"), null);
    assert.strictEqual(normalizeOrigin("https://user:pass@example.com"), null);
    assert.strictEqual(normalizeOrigin("ws://example.com"), null);

    // Production or non-loopback host fails cleanly without ALLOWED_ORIGINS
    assert.throws(
      () => parseServerEnvConfig({ NODE_ENV: "production", HOST: "127.0.0.1" }),
      /ALLOWED_ORIGINS/i
    );
    assert.throws(
      () =>
        createSyncWebSocketServer({
          port: 0,
          requireOriginAllowlist: true
        }),
      /allowedOrigins/i
    );
    assert.throws(() => parseServerEnvConfig({ HOST: "0.0.0.0" }), /ALLOWED_ORIGINS/i);

    const validProdCfg = parseServerEnvConfig({
      NODE_ENV: "production",
      HOST: "127.0.0.1",
      PORT: "8080",
      ALLOWED_ORIGINS: "https://sync.example.com/,http://localhost:5173"
    });
    assert.deepStrictEqual(validProdCfg.allowedOrigins, ["https://sync.example.com/", "http://localhost:5173"]);
    assert.strictEqual(validProdCfg.requireOriginAllowlist, true);

    // Live WebSocket upgrade enforcement: strict mode (missing Origin rejected)
    const strictServer = createSyncWebSocketServer({
      port: 0,
      allowedOrigins: ["https://Sync.Example.com"],
      requireOriginAllowlist: true
    });
    const { url: strictUrl } = await strictServer.start();
    try {
      // Allowed exact origin (case-normalized) succeeds
      const okClient = await connectWithWsClient(strictUrl, { Origin: "https://sync.example.com" });
      okClient.ws.close();

      // Disallowed / substring / malformed / missing origins rejected with 403
      for (const badOrigin of [
        "https://evil.example",
        "https://sync.example.com.evil.com",
        "http://sync.example.com",
        "null",
        "not-a-url"
      ]) {
        await assert.rejects(
          () => connectWithWsClient(strictUrl, { Origin: badOrigin }),
          (err) => err.statusCode === 403
        );
      }
      await assert.rejects(
        () => connectWithWsClient(strictUrl), // missing Origin in strict production mode
        (err) => err.statusCode === 403
      );
    } finally {
      await strictServer.close();
    }

    // Default dev mode preserves non-browser clients (missing Origin) while still rejecting unlisted browser Origins
    const devServer = createSyncWebSocketServer({ port: 0 });
    const { url: devUrl } = await devServer.start();
    try {
      const cliClient = await connectWithWsClient(devUrl); // no Origin
      cliClient.ws.close();
      const localBrowser = await connectWithWsClient(devUrl, { Origin: "http://127.0.0.1:5173" });
      localBrowser.ws.close();
      await assert.rejects(
        () => connectWithWsClient(devUrl, { Origin: "https://untrusted.example" }),
        (err) => err.statusCode === 403
      );
    } finally {
      await devServer.close();
    }
  });

  test("2. resource protection enforces maxRooms, maxClientsPerRoom, maxConnections, rateLimit, and maxRoomNodes", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({
        port: 0,
        storageDir,
        maxRooms: 2,
        maxClientsPerRoom: 2,
        maxConnections: 4,
        maxRoomNodes: 5,
        rateLimitWindowMs: 1000,
        rateLimitMaxMessages: 8
      });
      const { url } = await server.start();

      const clients = [];
      try {
        const c1 = await connectWithWsClient(url);
        const c2 = await connectWithWsClient(url);
        const c3 = await connectWithWsClient(url);
        const c4 = await connectWithWsClient(url);
        clients.push(c1.ws, c2.ws, c3.ws, c4.ws);
        assert.strictEqual(server.getConnectionCount(), 4);

        // Connection 5 exceeds maxConnections: 4 -> rejected pre-upgrade with HTTP 503 and never opens
        let c5Opened = false;
        await assert.rejects(
          () => connectWithWsClient(url, undefined, () => { c5Opened = true; }),
          (err) => err.statusCode === 503
        );
        assert.strictEqual(c5Opened, false);
        assert.strictEqual(server.getConnectionCount(), 4);

        // Room 1 takes 2 members; 3rd in Room 1 hits ROOM_FULL
        c1.ws.send(JSON.stringify({ type: "join", roomId: "r1", siteId: "s1", sync: true }));
        await waitUntil(() => c1.messages.some((m) => m.type === "joined"));
        c2.ws.send(JSON.stringify({ type: "join", roomId: "r1", siteId: "s2", sync: true }));
        await waitUntil(() => c2.messages.some((m) => m.type === "sync_request" || m.type === "sync_start"));
        // Complete sync for c2 using c1
        const reqMsg = c1.messages.find((m) => m.type === "sync_request");
        c1.ws.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "r1",
            syncId: reqMsg.syncId,
            targetSiteId: "s2",
            fromSiteId: "s1",
            snapshot: new RGADocument("tmp").exportSnapshot()
          })
        );
        await waitUntil(() => c2.messages.some((m) => m.type === "sync_snapshot"));
        c2.ws.send(JSON.stringify({ type: "sync_ack", roomId: "r1", syncId: reqMsg.syncId }));
        await waitUntil(() => c2.messages.some((m) => m.type === "sync_complete"));

        c3.ws.send(JSON.stringify({ type: "join", roomId: "r1", siteId: "s3" }));
        await waitUntil(() => c3.messages.some((m) => m.code === "ROOM_FULL"));

        // c3 opens Room 2 cleanly, then c4 trying Room 3 hits ROOM_LIMIT_REACHED (maxRooms: 2)
        c3.ws.send(JSON.stringify({ type: "join", roomId: "r2", siteId: "s3" }));
        await waitUntil(() => c3.messages.some((m) => m.type === "joined"));

        c4.ws.send(JSON.stringify({ type: "join", roomId: "r3", siteId: "s4" }));
        await waitUntil(() => c4.messages.some((m) => m.code === "ROOM_LIMIT_REACHED"));

        // maxRoomNodes: 5 rejects the 6th inserted node on c1
        for (let i = 1; i <= 5; i += 1) {
          c1.ws.send(
            JSON.stringify({
              type: "operation",
              roomId: "r1",
              envelope: {
                opId: `ins:${i}:s1`,
                fromSiteId: "s1",
                seq: i,
                op: {
                  type: "insert",
                  id: { counter: i, siteId: "s1" },
                  originId: i === 1 ? "ROOT" : `${i - 1}:s1`,
                  value: String(i)
                }
              }
            })
          );
        }
        await waitUntil(() => c1.messages.filter((m) => m.type === "operation_ack").length === 5);

        c1.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "r1",
            envelope: {
              opId: "ins:6:s1",
              fromSiteId: "s1",
              seq: 6,
              op: { type: "insert", id: { counter: 6, siteId: "s1" }, originId: "5:s1", value: "6" }
            }
          })
        );
        await waitUntil(() => c1.messages.some((m) => m.code === "ROOM_CAPACITY_EXCEEDED"));

        // Bursting c3 past rateLimitMaxMessages (8 per window) emits RATE_LIMIT_EXCEEDED
        for (let i = 1; i <= 10; i += 1) {
          c3.ws.send(JSON.stringify({ type: "unknown_ping", i }));
        }
        await waitUntil(() => c3.messages.some((m) => m.code === "RATE_LIMIT_EXCEEDED"));
      } finally {
        for (const ws of clients) {
          try { ws.close(); } catch {}
        }
        await server.close();
      }
    });
  });

  test("3. sync_seed accepts valid offline snapshots larger than 64 KB while rejecting > maxSnapshotBytes and > 64 KB ops", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({ port: 0, storageDir });
      const { url } = await server.start();

      try {
        // Build a valid offline snapshot > 70 KB (default maxMessageBytes = 64 KB, maxSnapshotBytes = 1 MB)
        const doc = new RGADocument("offline-site");
        const largeText = "A".repeat(750); // ~750 RGA nodes JSON > 70 KB
        doc.insert(0, largeText);
        const seedJsonSize = Buffer.byteLength(JSON.stringify(doc.exportSnapshot()), "utf8");
        assert.ok(seedJsonSize > 65536, `Expected snapshot JSON > 65536 bytes, got ${seedJsonSize}`);

        const rep = new ReplicaSession("seed-client");
        rep.importSnapshot(doc.exportSnapshot());
        const tSeed = new WebSocketTransportAdapter({
          url,
          roomId: "room-large-seed",
          replica: rep,
          seedRoomOnSoloJoin: true
        });
        await tSeed.connect();
        await tSeed.close();

        // New late-joiner restores the entire >64 KB seeded document from server disk
        const late = new ReplicaSession("late-reader");
        const tLate = new WebSocketTransportAdapter({
          url,
          roomId: "room-large-seed",
          replica: late
        });
        await tLate.connect();
        assert.strictEqual(late.getText(), largeText);

        // Ordinary control/operation message > 64 KB MUST still be rejected with PAYLOAD_TOO_LARGE
        const raw = await connectWithWsClient(url);
        raw.ws.send(JSON.stringify({ type: "join", roomId: "room-large-seed", siteId: "raw-chk" }));
        await waitUntil(() => raw.messages.some((m) => m.type === "joined"));
        raw.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "room-large-seed",
            envelope: {
              opId: "ins:999:raw-chk",
              fromSiteId: "raw-chk",
              seq: 1,
              op: { type: "insert", id: { counter: 999, siteId: "raw-chk" }, originId: "ROOT", value: "Z" },
              padding: "p".repeat(70000)
            }
          })
        );
        await waitUntil(() => raw.messages.some((m) => m.code === "PAYLOAD_TOO_LARGE"));

        // sync_seed exceeding maxSnapshotBytes (1 MB) MUST still be rejected with PAYLOAD_TOO_LARGE
        raw.ws.send(
          JSON.stringify({
            type: "sync_seed",
            roomId: "room-large-seed",
            padding: "x".repeat(1_100_000),
            snapshot: { version: 1, counter: 0, nodes: [] }
          })
        );
        await waitUntil(() => raw.messages.filter((m) => m.code === "PAYLOAD_TOO_LARGE").length === 2);

        raw.ws.close();
        await tLate.close();
      } finally {
        await server.close();
      }
    });
  });

  test("4. core/rga enforces single-code-point insert value and canonical delete targetId while preserving buffering", () => {
    const doc = new RGADocument("local");

    // Multi-char or empty insert values rejected cleanly
    assert.throws(
      () => doc.applyRemote({ type: "insert", id: { counter: 1, siteId: "s1" }, originId: "ROOT", value: "" }),
      TypeError
    );
    assert.throws(
      () => doc.applyRemote({ type: "insert", id: { counter: 1, siteId: "s1" }, originId: "ROOT", value: "AB" }),
      TypeError
    );
    assert.throws(
      () => doc.applyRemote({ type: "insert", id: { counter: 1, siteId: "s1" }, originId: "ROOT", value: "😀🎉" }),
      TypeError
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 5, siteId: "s1" },
          originId: "2:bad:site",
          value: "X"
        }),
      Error
    );

    // Malformed remote delete targetId rejected cleanly
    for (const badTarget of ["not-a-key", "0:s1", "-1:s1", "1:bad:site", "ROOT"]) {
      assert.throws(() => doc.applyRemote({ type: "delete", targetId: badTarget }), Error);
    }

    // Valid single astral emoji, idempotent duplicate, missing-origin & delete-before-insert remain intact
    const emojiRes = doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s1" },
      originId: "ROOT",
      value: "🚀"
    });
    assert.strictEqual(emojiRes.status, "applied");
    const dupRes = doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s1" },
      originId: "ROOT",
      value: "🚀"
    });
    assert.strictEqual(dupRes.status, "duplicate");

    assert.strictEqual(doc.applyRemote({ type: "delete", targetId: "2:s1" }).status, "buffered");
    assert.strictEqual(
      doc.applyRemote({ type: "insert", id: { counter: 3, siteId: "s1" }, originId: "2:s1", value: "Z" }).status,
      "buffered"
    );
    assert.strictEqual(
      doc.applyRemote({ type: "insert", id: { counter: 2, siteId: "s1" }, originId: "1:s1", value: "Y" }).status,
      "applied"
    );
    assert.strictEqual(doc.getText(), "🚀Z");

    // Snapshot roundtrip succeeds because all buffered/integrated nodes & tombstones are valid
    const roundtrip = new RGADocument("rt");
    roundtrip.importSnapshot(doc.exportSnapshot());
    assert.strictEqual(roundtrip.getText(), "🚀Z");
  });

  test("5. server rejects invariant-invalid or authoritative-conflicting peer sync_snapshot relays", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({ port: 0, storageDir });
      const { url } = await server.start();

      try {
        // Provider A seeds room with "OK" via normal ReplicaSession
        const a = new ReplicaSession("siteA");
        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-snap-sec",
          replica: a,
          seedRoomOnSoloJoin: true
        });
        await tA.connect();
        a.insert(0, "OK");
        await waitUntil(() => server.isMemberSynchronized("room-snap-sec", "siteA"));
        await new Promise((r) => setTimeout(r, 40));

        // Join raw provider P as second synchronized client, disconnect A, then late-joiner L triggers P as provider
        const rawP = await connectWithWsClient(url);
        rawP.ws.send(JSON.stringify({ type: "join", roomId: "room-snap-sec", siteId: "maliciousP", sync: true }));
        await waitUntil(() => rawP.messages.some((m) => m.type === "sync_snapshot"));
        const pSync = rawP.messages.find((m) => m.type === "sync_start");
        rawP.ws.send(JSON.stringify({ type: "sync_ack", roomId: "room-snap-sec", syncId: pSync.syncId }));
        await waitUntil(() => rawP.messages.some((m) => m.type === "sync_complete"));
        await tA.close();

        // Late joiner L joins -> maliciousP receives sync_request
        const rawL = await connectWithWsClient(url);
        rawL.ws.send(JSON.stringify({ type: "join", roomId: "room-snap-sec", siteId: "lateL", sync: true }));
        await waitUntil(() => rawP.messages.some((m) => m.type === "sync_request" && m.targetSiteId === "lateL"));
        const req = rawP.messages.find((m) => m.type === "sync_request" && m.targetSiteId === "lateL");

        // 5a. Causal counter inversion inside peer snapshot -> rejected INVALID_SNAPSHOT, NOT relayed to L
        rawP.ws.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "room-snap-sec",
            syncId: req.syncId,
            targetSiteId: "lateL",
            fromSiteId: "maliciousP",
            snapshot: {
              version: 1,
              counter: 5,
              nodes: [
                { id: { counter: 3, siteId: "x" }, originId: "ROOT", value: "A", deleted: false },
                { id: { counter: 2, siteId: "x" }, originId: "3:x", value: "B", deleted: false }
              ],
              pendingDeletions: [],
              pendingOperations: []
            }
          })
        );
        await waitUntil(() => rawP.messages.some((m) => m.code === "INVALID_SNAPSHOT"));

        // 5b. Empty rollback snapshot contradicting authoritative non-empty persisted room -> rejected INVALID_SNAPSHOT
        rawP.ws.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "room-snap-sec",
            syncId: req.syncId,
            targetSiteId: "lateL",
            fromSiteId: "maliciousP",
            snapshot: {
              version: 1,
              counter: 0,
              nodes: [],
              pendingDeletions: [],
              pendingOperations: []
            }
          })
        );
        await waitUntil(() => rawP.messages.filter((m) => m.code === "INVALID_SNAPSHOT").length === 2);

        // Confirm lateL never received either malicious snapshot
        await new Promise((r) => setTimeout(r, 30));
        assert.strictEqual(rawL.messages.some((m) => m.type === "sync_snapshot"), false);

        rawP.ws.close();
        rawL.ws.close();
      } finally {
        await server.close();
      }
    });
  });

  test("6. pre-upgrade maxConnections enforces exact occupancy, HTTP 503 rejection, Origin 403 precedence, disconnect slot reuse, and concurrent burst safety", async () => {
    const server = createSyncWebSocketServer({
      port: 0,
      maxConnections: 3,
      allowedOrigins: ["https://allowed.example"],
      requireOriginAllowlist: true
    });
    const { url } = await server.start();
    const activeSockets = [];

    try {
      // 1. Exactly maxConnections (3) allowed clients connect cleanly
      for (let i = 0; i < 3; i += 1) {
        const c = await connectWithWsClient(url, { Origin: "https://allowed.example" });
        activeSockets.push(c.ws);
      }
      assert.strictEqual(server.getConnectionCount(), 3);

      // 2. Disallowed & missing Origins still get HTTP 403 even when capacity is full (Origin check precedes capacity check)
      let badOriginOpened = false;
      await assert.rejects(
        () => connectWithWsClient(url, { Origin: "https://evil.example" }, () => { badOriginOpened = true; }),
        (err) => err.statusCode === 403
      );
      assert.strictEqual(badOriginOpened, false);

      let missingOriginOpened = false;
      await assert.rejects(
        () => connectWithWsClient(url, undefined, () => { missingOriginOpened = true; }),
        (err) => err.statusCode === 403
      );
      assert.strictEqual(missingOriginOpened, false);
      assert.strictEqual(server.getConnectionCount(), 3);

      // 3. 4th allowed client is rejected pre-upgrade with HTTP 503, never opens, and does not raise wss.clients.size
      let excessOpened = false;
      await assert.rejects(
        () => connectWithWsClient(url, { Origin: "https://allowed.example" }, () => { excessOpened = true; }),
        (err) => err.statusCode === 503
      );
      assert.strictEqual(excessOpened, false);
      assert.strictEqual(server.getConnectionCount(), 3);

      // 4. After an existing client disconnects, a new allowed client can connect
      const leaving = activeSockets.pop();
      leaving.close();
      await waitUntil(() => server.getConnectionCount() === 2);

      const replacement = await connectWithWsClient(url, { Origin: "https://allowed.example" });
      activeSockets.push(replacement.ws);
      assert.strictEqual(server.getConnectionCount(), 3);

      // 5. Clear all slots, then fire a concurrent burst exceeding maxConnections
      while (activeSockets.length > 0) {
        activeSockets.pop().close();
      }
      await waitUntil(() => server.getConnectionCount() === 0);

      let burstOpenCount = 0;
      const attempts = Array.from({ length: 10 }, () =>
        connectWithWsClient(url, { Origin: "https://allowed.example" }, () => {
          burstOpenCount += 1;
        })
      );
      const settled = await Promise.allSettled(attempts);
      const fulfilled = settled.filter((r) => r.status === "fulfilled").map((r) => r.value);
      const rejected = settled.filter((r) => r.status === "rejected").map((r) => r.reason);

      for (const client of fulfilled) {
        activeSockets.push(client.ws);
      }

      assert.strictEqual(fulfilled.length, 3);
      assert.strictEqual(burstOpenCount, 3);
      assert.strictEqual(server.getConnectionCount(), 3);
      assert.strictEqual(rejected.length, 7);
      assert.ok(rejected.every((err) => err.statusCode === 503));
    } finally {
      for (const ws of activeSockets) {
        try { ws.close(); } catch {}
      }
      await server.close();
    }
  });

  test("7. pre-upgrade shutdown rejection returns HTTP 503 without opening socket", async () => {
    let releaseSave;
    const saveStarted = new Promise((resolve) => {
      releaseSave = resolve;
    });
    let allowSaveFinish;
    const saveGate = new Promise((resolve) => {
      allowSaveFinish = resolve;
    });

    const slowRoomStore = {
      async loadRoom() {
        return null;
      },
      async saveRoom() {
        releaseSave();
        await saveGate;
      }
    };

    const server = createSyncWebSocketServer({
      port: 0,
      roomStore: slowRoomStore,
      maxConnections: 10
    });
    const { url } = await server.start();

    try {
      const client = await connectWithWsClient(url);
      client.ws.send(JSON.stringify({ type: "join", roomId: "shutdown-room", siteId: "s1", sync: true }));
      await waitUntil(() => client.messages.some((m) => m.type === "joined"));

      // Queue an in-flight room persistence task, then initiate shutdown
      client.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "shutdown-room",
          envelope: {
            opId: "ins:1:s1",
            fromSiteId: "s1",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "s1" }, originId: "ROOT", value: "A" }
          }
        })
      );
      await saveStarted;

      const closingPromise = server.close();
      let openedDuringShutdown = false;
      await assert.rejects(
        () => connectWithWsClient(url, undefined, () => { openedDuringShutdown = true; }),
        (err) => err.statusCode === 503
      );
      assert.strictEqual(openedDuringShutdown, false);

      allowSaveFinish();
      await closingPromise;
    } finally {
      allowSaveFinish?.();
      await server.close();
    }
  });

  test("8. server boundary rejects malformed insert originId and delete targetId envelopes", async () => {
    await withTempDir(async (storageDir) => {
      const server = createSyncWebSocketServer({ port: 0, storageDir });
      const { url } = await server.start();

      try {
        const clientA = await connectWithWsClient(url);
        const clientB = await connectWithWsClient(url);

        clientA.ws.send(JSON.stringify({ type: "join", roomId: "canon-room", siteId: "sA", sync: true }));
        await waitUntil(() => clientA.messages.some((m) => m.type === "joined"));

        // Seed one valid node "1:sA"
        clientA.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "canon-room",
            envelope: {
              opId: "ins:1:sA",
              fromSiteId: "sA",
              seq: 1,
              op: { type: "insert", id: { counter: 1, siteId: "sA" }, originId: "ROOT", value: "A" }
            }
          })
        );
        await waitUntil(() => clientA.messages.some((m) => m.type === "operation_ack" && m.opId === "ins:1:sA"));

        // Join B cleanly so we can verify rejected envelopes are never broadcast
        clientB.ws.send(JSON.stringify({ type: "join", roomId: "canon-room", siteId: "sB", sync: true }));
        await waitUntil(() => clientA.messages.some((m) => m.type === "sync_request" && m.targetSiteId === "sB"));
        const req = clientA.messages.find((m) => m.type === "sync_request" && m.targetSiteId === "sB");
        const snapDoc = new RGADocument("tmp");
        snapDoc.applyRemote({ type: "insert", id: { counter: 1, siteId: "sA" }, originId: "ROOT", value: "A" });
        clientA.ws.send(
          JSON.stringify({
            type: "sync_snapshot",
            roomId: "canon-room",
            syncId: req.syncId,
            targetSiteId: "sB",
            fromSiteId: "sA",
            snapshot: snapDoc.exportSnapshot()
          })
        );
        await waitUntil(() => clientB.messages.some((m) => m.type === "sync_snapshot"));
        clientB.ws.send(JSON.stringify({ type: "sync_ack", roomId: "canon-room", syncId: req.syncId }));
        await waitUntil(() => clientB.messages.some((m) => m.type === "sync_complete"));

        const malformedKeys = [
          "01:sA",
          " 1:sA",
          "1 :sA",
          "1e2:sA",
          "+1:sA",
          "0:sA",
          "-1:sA",
          "0x1:sA",
          "1.0:sA",
          "9007199254740992:sA",
          ":sA",
          "1:"
        ];

        let seq = 2;
        let expectedInvalidErrors = 0;

        for (const badKey of malformedKeys) {
          clientA.ws.send(
            JSON.stringify({
              type: "operation",
              roomId: "canon-room",
              envelope: {
                opId: `bad-ins-${seq}`,
                fromSiteId: "sA",
                seq,
                op: { type: "insert", id: { counter: seq + 100, siteId: "sA" }, originId: badKey, value: "X" }
              }
            })
          );
          seq += 1;
          expectedInvalidErrors += 1;

          clientA.ws.send(
            JSON.stringify({
              type: "operation",
              roomId: "canon-room",
              envelope: {
                opId: `bad-del-${seq}`,
                fromSiteId: "sA",
                seq,
                op: { type: "delete", targetId: badKey }
              }
            })
          );
          seq += 1;
          expectedInvalidErrors += 1;
        }

        // Also verify delete targeting ROOT is rejected
        clientA.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "canon-room",
            envelope: {
              opId: `bad-del-root-${seq}`,
              fromSiteId: "sA",
              seq,
              op: { type: "delete", targetId: "ROOT" }
            }
          })
        );
        seq += 1;
        expectedInvalidErrors += 1;

        await waitUntil(
          () => clientA.messages.filter((m) => m.code === "INVALID_ENVELOPE").length === expectedInvalidErrors
        );
        await new Promise((r) => setTimeout(r, 30));
        assert.strictEqual(clientB.messages.some((m) => m.type === "operation"), false);

        // Valid canonical insert originId and delete targetId still succeed
        clientA.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "canon-room",
            envelope: {
              opId: "ins:2:sA",
              fromSiteId: "sA",
              seq,
              op: { type: "insert", id: { counter: 2, siteId: "sA" }, originId: "1:sA", value: "B" }
            }
          })
        );
        seq += 1;
        clientA.ws.send(
          JSON.stringify({
            type: "operation",
            roomId: "canon-room",
            envelope: {
              opId: "del:1:sA",
              fromSiteId: "sA",
              seq,
              op: { type: "delete", targetId: "1:sA" }
            }
          })
        );
        await waitUntil(() => clientA.messages.some((m) => m.type === "operation_ack" && m.opId === "del:1:sA"));
        await waitUntil(
          () =>
            clientB.messages.some((m) => m.type === "operation" && m.envelope?.opId === "ins:2:sA") &&
            clientB.messages.some((m) => m.type === "operation" && m.envelope?.opId === "del:1:sA")
        );

        clientA.ws.close();
        clientB.ws.close();
      } finally {
        await server.close();
      }
    });
  });
});
