import { test, describe } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { WebSocket } from "ws";
import { RGADocument } from "../core/rga.js";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { createPostgresRoomStore, encodeRoomIdForPgText } from "../server/pg-room-store.js";
import {
  createSyncWebSocketServer,
  parseServerEnvConfig,
  resolveClientIp
} from "../server/ws-server.js";
import { generateDocumentRoomId, isValidDocumentRoomId } from "../frontend/document-store.js";
import { resolveDefaultWsUrl } from "../frontend/collaboration.js";

async function waitUntil(predicate, timeoutMs = 4000, label = "condition") {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

function createSerializedFakePool() {
  const rows = new Map();
  let nextHook = null;
  let lockChain = Promise.resolve();
  let endCalls = 0;

  async function runSql(sql, params = []) {
    if (nextHook) {
      const hook = nextHook;
      nextHook = null;
      const intercepted = await hook(sql, params, rows);
      if (intercepted !== undefined) return intercepted;
    }

    const norm = sql.replace(/\s+/g, " ").trim();
    if (norm === "BEGIN" || norm === "COMMIT" || norm === "ROLLBACK" || norm.startsWith("SELECT pg_advisory_xact_lock")) {
      return { rows: [] };
    }
    if (norm === "SELECT 1 AS ok") {
      return { rows: [{ ok: 1 }] };
    }
    if (norm === "SELECT 1 FROM weaver_rooms WHERE room_id = $1") {
      return { rows: rows.has(params[0]) ? [{ "?column?": 1 }] : [] };
    }
    if (norm.startsWith("SELECT COUNT(*)::bigint AS total_rooms")) {
      let totalBytes = 0n;
      for (const r of rows.values()) totalBytes += BigInt(r.snapshot_bytes ?? 0);
      return { rows: [{ total_rooms: String(rows.size), total_bytes: totalBytes.toString() }] };
    }
    if (norm.startsWith("SELECT revision, snapshot_bytes FROM weaver_rooms WHERE room_id = $1")) {
      const r = rows.get(params[0]);
      return { rows: r ? [{ revision: r.revision.toString(), snapshot_bytes: r.snapshot_bytes }] : [] };
    }
    if (norm.startsWith("SELECT COALESCE(SUM(snapshot_bytes), 0)::bigint AS total_bytes FROM weaver_rooms")) {
      let totalBytes = 0n;
      for (const r of rows.values()) totalBytes += BigInt(r.snapshot_bytes ?? 0);
      return { rows: [{ total_bytes: totalBytes.toString() }] };
    }
    if (norm.startsWith("SELECT room_id, schema_version, revision, snapshot")) {
      const r = rows.get(params[0]);
      return {
        rows: r
          ? [
              {
                room_id: r.room_id,
                schema_version: r.schema_version,
                revision: r.revision.toString(),
                snapshot: Buffer.from(r.snapshot),
                node_count: r.node_count,
                snapshot_bytes: r.snapshot_bytes,
                updated_at_ms: r.updated_at_ms
              }
            ]
          : []
      };
    }
    if (norm.startsWith("INSERT INTO weaver_rooms")) {
      const [roomId, schemaVersion, snapshotBuf, nodeCount, snapshotBytes] = params;
      if (rows.has(roomId)) return { rows: [] };
      const row = {
        room_id: roomId,
        schema_version: schemaVersion,
        revision: 1n,
        snapshot: Buffer.from(snapshotBuf),
        node_count: nodeCount,
        snapshot_bytes: snapshotBytes,
        updated_at_ms: Date.now()
      };
      rows.set(roomId, row);
      return { rows: [{ revision: "1", updated_at_ms: row.updated_at_ms }] };
    }
    if (norm.startsWith("UPDATE weaver_rooms")) {
      const [roomId, schemaVersion, snapshotBuf, nodeCount, snapshotBytes, expectedRevStr] = params;
      const existing = rows.get(roomId);
      if (!existing || existing.revision !== BigInt(expectedRevStr)) return { rows: [] };
      existing.schema_version = schemaVersion;
      existing.revision += 1n;
      existing.snapshot = Buffer.from(snapshotBuf);
      existing.node_count = nodeCount;
      existing.snapshot_bytes = snapshotBytes;
      existing.updated_at_ms = Date.now();
      return { rows: [{ revision: existing.revision.toString(), updated_at_ms: existing.updated_at_ms }] };
    }
    throw new Error(`Unhandled mock SQL: ${norm}`);
  }

  return {
    rows,
    setNextQueryHook: (fn) => {
      nextHook = fn;
    },
    getEndCalls: () => endCalls,
    query: (sql, params) => runSql(sql, params),
    async connect() {
      let locked = false;
      let unlock = null;
      return {
        async query(sql, params) {
          const norm = sql.replace(/\s+/g, " ").trim();
          if (norm.startsWith("SELECT pg_advisory_xact_lock")) {
            const prev = lockChain;
            let resolveMine;
            lockChain = new Promise((r) => {
              resolveMine = r;
            });
            unlock = resolveMine;
            await prev;
            locked = true;
            return { rows: [] };
          }
          if ((norm === "COMMIT" || norm === "ROLLBACK") && locked) {
            locked = false;
            unlock?.();
            unlock = null;
          }
          return runSql(sql, params);
        },
        release() {
          if (locked) {
            locked = false;
            unlock?.();
            unlock = null;
          }
        }
      };
    },
    async end() {
      endCalls += 1;
    }
  };
}

function connectRawWs(url, headers = {}) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers });
    const messages = [];
    const closeEvents = [];
    ws.on("message", (buf) => messages.push(JSON.parse(buf.toString("utf8"))));
    ws.on("close", (code, reason) => closeEvents.push({ code, reason: reason.toString("utf8") }));
    ws.once("open", () => resolve({ ws, messages, closeEvents }));
    ws.once("unexpected-response", (_req, res) => {
      const err = new Error(`Unexpected HTTP response ${res.statusCode}`);
      err.statusCode = res.statusCode;
      reject(err);
    });
    ws.once("error", (err) => reject(err));
  });
}

function httpRequestJson(baseUrl, pathName, method = "GET") {
  const parsed = new URL(baseUrl.replace(/^ws/, "http"));
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        hostname: parsed.hostname,
        port: parsed.port,
        path: pathName,
        method
      },
      (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => {
          const text = Buffer.concat(chunks).toString("utf8");
          resolve({
            statusCode: res.statusCode,
            headers: res.headers,
            body: text ? JSON.parse(text) : null
          });
        });
      }
    );
    req.on("error", reject);
    req.end();
  });
}

describe("Phase 3 — Phase 2.2 Failure Recovery & Room Epoch Isolation", () => {
  test("1. storage conflict disconnects affected room clients, aborts stale queued ops, preserves unrelated rooms, and allows clean reconnect", async () => {
    const pool = createSerializedFakePool();
    const store = createPostgresRoomStore({ pool });
    const server = createSyncWebSocketServer({ port: 0, roomStore: store });
    const { url } = await server.start();

    try {
      const cA1 = await connectRawWs(url);
      const cA2 = await connectRawWs(url);
      const cB1 = await connectRawWs(url);

      // Join Room A (two clients) and unrelated Room B (one client)
      cA1.ws.send(JSON.stringify({ type: "join", roomId: "room-a", siteId: "a1", sync: true }));
      await waitUntil(() => cA1.messages.some((m) => m.type === "joined"));
      cA2.ws.send(JSON.stringify({ type: "join", roomId: "room-a", siteId: "a2", sync: true }));
      await waitUntil(() => cA1.messages.some((m) => m.type === "sync_request"));
      const syncReq = cA1.messages.find((m) => m.type === "sync_request");
      cA1.ws.send(
        JSON.stringify({
          type: "sync_snapshot",
          roomId: "room-a",
          syncId: syncReq.syncId,
          targetSiteId: "a2",
          fromSiteId: "a1",
          snapshot: new RGADocument("t").exportSnapshot()
        })
      );
      await waitUntil(() => cA2.messages.some((m) => m.type === "sync_snapshot"));
      cA2.ws.send(JSON.stringify({ type: "sync_ack", roomId: "room-a", syncId: syncReq.syncId }));
      await waitUntil(() => cA2.messages.some((m) => m.type === "sync_complete"));

      cB1.ws.send(JSON.stringify({ type: "join", roomId: "room-b", siteId: "b1", sync: true }));
      await waitUntil(() => cB1.messages.some((m) => m.type === "joined"));

      // Initial save creates Room A revision 1
      cA1.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-a",
          envelope: {
            opId: "a1:1",
            fromSiteId: "a1",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "a1" }, originId: "ROOT", value: "X" }
          }
        })
      );
      await waitUntil(() => cA1.messages.some((m) => m.type === "operation_ack"));

      // External writer advances Room A in Postgres directly to rev 2
      const encodedA = encodeRoomIdForPgText("room-a");
      const externalDoc = new RGADocument("ext");
      externalDoc.importSnapshot(JSON.parse(pool.rows.get(encodedA).snapshot.toString("utf8")));
      externalDoc.insert(1, "E");
      const extBuf = Buffer.from(JSON.stringify(externalDoc.exportSnapshot()), "utf8");
      pool.rows.get(encodedA).revision = 2n;
      pool.rows.get(encodedA).snapshot = extBuf;
      pool.rows.get(encodedA).node_count = 2;
      pool.rows.get(encodedA).snapshot_bytes = extBuf.byteLength;

      // Queue two operations back-to-back in Room A:
      // Op 2 hits STORAGE_CONFLICT -> bumps epoch & invalidates Room A -> queued Op 3 MUST NOT mutate rev 2!
      cA1.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-a",
          envelope: {
            opId: "a1:2",
            fromSiteId: "a1",
            seq: 2,
            op: { type: "insert", id: { counter: 2, siteId: "a1" }, originId: "1:a1", value: "S" }
          }
        })
      );
      cA1.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-a",
          envelope: {
            opId: "a1:3",
            fromSiteId: "a1",
            seq: 3,
            op: { type: "insert", id: { counter: 3, siteId: "a1" }, originId: "2:a1", value: "T" }
          }
        })
      );

      await waitUntil(() => cA1.closeEvents.length === 1 && cA2.closeEvents.length === 1, 4000, "room-a clients disconnected");
      assert.ok(cA1.messages.some((m) => m.type === "error" && m.code === "PERSISTENCE_FAILED"));
      assert.strictEqual(server.hasCachedRoomState("room-a"), false);
      assert.strictEqual(pool.rows.get(encodedA).revision, 2n); // stale queued op did NOT overwrite rev 2!

      // Unrelated Room B stays connected and functional
      cB1.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "room-b",
          envelope: {
            opId: "b1:1",
            fromSiteId: "b1",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "b1" }, originId: "ROOT", value: "B" }
          }
        })
      );
      await waitUntil(() => cB1.messages.some((m) => m.type === "operation_ack"));
      assert.strictEqual(cB1.closeEvents.length, 0);

      // Reconnecting Room A recovers authoritative rev 2 snapshot cleanly ("XE")
      const recovered = new ReplicaSession("a1-rejoin");
      const transport = new WebSocketTransportAdapter({ url, roomId: "room-a", replica: recovered });
      await transport.connect();
      assert.strictEqual(recovered.getText(), "XE");
      await transport.close();

      cB1.ws.close();
    } finally {
      await server.close();
    }
  });
});

describe("Phase 3 — HTTP Health/Readiness, Heartbeat, IP/Rate Protections & Quota", () => {
  test("2. GET/HEAD /healthz and /readyz return 200 when healthy and 503 with bounded timeout on DB outage", async () => {
    const pool = createSerializedFakePool();
    let hangHealth = false;
    let failHealth = false;
    const mockStore = {
      loadRoom: (id) => createPostgresRoomStore({ pool }).loadRoom(id),
      saveRoom: (id, s, o) => createPostgresRoomStore({ pool }).saveRoom(id, s, o),
      async checkHealth() {
        if (failHealth) throw new Error("secret-postgres://hidden-credential ECONNREFUSED");
        if (hangHealth) return new Promise(() => {});
        return { ok: true };
      }
    };

    const server = createSyncWebSocketServer({
      port: 0,
      roomStore: mockStore,
      healthCheckTimeoutMs: 60
    });
    const { url } = await server.start();

    try {
      const h1 = await httpRequestJson(url, "/healthz");
      assert.strictEqual(h1.statusCode, 200);
      assert.strictEqual(h1.body.ok, true);

      const hHead = await httpRequestJson(url, "/healthz", "HEAD");
      assert.strictEqual(hHead.statusCode, 200);
      assert.strictEqual(hHead.body, null);

      const r1 = await httpRequestJson(url, "/readyz");
      assert.strictEqual(r1.statusCode, 200);
      assert.strictEqual(r1.body.ok, true);

      const nf = await httpRequestJson(url, "/unknown-path");
      assert.strictEqual(nf.statusCode, 404);

      // DB failure returns 503 without leaking error strings or credentials
      failHealth = true;
      const rFail = await httpRequestJson(url, "/readyz");
      assert.strictEqual(rFail.statusCode, 503);
      assert.strictEqual(rFail.body.ok, false);
      assert.strictEqual(JSON.stringify(rFail.body).includes("hidden-credential"), false);
      failHealth = false;

      // DB hang is bounded cleanly by healthCheckTimeoutMs -> 503
      hangHealth = true;
      const started = Date.now();
      const rHang = await httpRequestJson(url, "/readyz");
      assert.strictEqual(rHang.statusCode, 503);
      assert.ok(Date.now() - started < 1000);
    } finally {
      await server.close();
    }
  });

  test("3. WebSocket ping/pong heartbeat terminates unresponsive clients and cleans up room state", async () => {
    const server = createSyncWebSocketServer({
      port: 0,
      heartbeatIntervalMs: 40
    });
    const { url } = await server.start();

    try {
      const responsive = await connectRawWs(url);
      responsive.ws.send(JSON.stringify({ type: "join", roomId: "hb-room", siteId: "alive-site" }));
      await waitUntil(() => responsive.messages.some((m) => m.type === "joined"));

      const unresponsive = await connectRawWs(url);
      unresponsive.ws.send(JSON.stringify({ type: "join", roomId: "hb-room", siteId: "dead-site" }));
      await waitUntil(() => unresponsive.messages.some((m) => m.type === "joined"));

      // Simulate silent half-open client by suppressing pong frames
      unresponsive.ws.pong = () => {};

      await waitUntil(
        () =>
          unresponsive.closeEvents.length === 1 &&
          server.getConnectionCount() === 1 &&
          server.getRoomMembers("hb-room").length === 1,
        2500,
        "dead heartbeat cleanup"
      );

      assert.deepStrictEqual(server.getRoomMembers("hb-room"), ["alive-site"]);
      responsive.ws.close();
    } finally {
      await server.close();
    }
  });

  test("4. reverse-proxy IP parsing prevents X-Forwarded-For spoofing, enforces per-IP caps, connection throttling, and rate-strike disconnects", async () => {
    // resolveClientIp checks
    assert.strictEqual(
      resolveClientIp(
        { headers: { "x-forwarded-for": "9.9.9.9" }, socket: { remoteAddress: "::ffff:192.0.2.10" } },
        { trustProxyHops: 0 }
      ),
      "192.0.2.10"
    );
    assert.strictEqual(
      resolveClientIp(
        { headers: { "x-forwarded-for": "1.1.1.1, 198.51.100.7" }, socket: { remoteAddress: "10.0.0.5" } },
        { trustProxyHops: 1 }
      ),
      "198.51.100.7"
    );
    assert.strictEqual(
      resolveClientIp(
        {
          headers: { "x-forwarded-for": "9.9.9.9, 203.0.113.5, 198.51.100.9" },
          socket: { remoteAddress: "10.0.0.5" }
        },
        { trustProxyHops: 2 }
      ),
      "203.0.113.5"
    );
    // Malformed / oversized X-Forwarded-For tokens fall back safely without shifting left attacker IPs
    assert.strictEqual(
      resolveClientIp(
        { headers: { "x-forwarded-for": "198.51.100.1, not-an-ip" }, socket: { remoteAddress: "10.0.0.5" } },
        { trustProxyHops: 1 }
      ),
      "10.0.0.5"
    );
    assert.strictEqual(
      resolveClientIp(
        { headers: { "x-forwarded-for": "garbage, 198.51.100.8" }, socket: { remoteAddress: "10.0.0.5" } },
        { trustProxyHops: 1 }
      ),
      "198.51.100.8"
    );
    assert.strictEqual(
      resolveClientIp(
        { headers: { "x-forwarded-for": "198.51.100.1,".repeat(500) }, socket: { remoteAddress: "10.0.0.5" } },
        { trustProxyHops: 1 }
      ),
      "10.0.0.5"
    );

    const server = createSyncWebSocketServer({
      port: 0,
      trustProxyHops: 1,
      maxConnections: 20,
      maxConnectionsPerIp: 2,
      connectionRateWindowMs: 5000,
      connectionRateMax: 4,
      rateLimitWindowMs: 1000,
      rateLimitMaxMessages: 2,
      rateLimitStrikes: 2
    });
    const { url } = await server.start();

    try {
      // Even with spoofed leftmost IP, shared rightmost proxy client IP is enforced (limit 2)
      const c1 = await connectRawWs(url, { "X-Forwarded-For": "8.8.8.8, 198.51.100.1" });
      const c2 = await connectRawWs(url, { "X-Forwarded-For": "4.4.4.4, 198.51.100.1" });

      await assert.rejects(
        () => connectRawWs(url, { "X-Forwarded-For": "2.2.2.2, 198.51.100.1" }),
        (err) => err.statusCode === 429
      );

      // Different real client IP succeeds cleanly
      const otherIp = await connectRawWs(url, { "X-Forwarded-For": "203.0.113.44" });

      // Closing c2 allows c3 for 198.51.100.1, then 5th attempt triggers conn-attempt throttle (429)
      c2.ws.close();
      await waitUntil(() => c2.closeEvents.length === 1);
      const c3 = await connectRawWs(url, { "X-Forwarded-For": "198.51.100.1" });
      await assert.rejects(
        () => connectRawWs(url, { "X-Forwarded-For": "198.51.100.1" }),
        (err) => err.statusCode === 429
      );

      // Repeated rate-limit strikes disconnect abusive client with code 1008
      for (let i = 0; i < 6; i += 1) {
        if (otherIp.ws.readyState === WebSocket.OPEN) {
          otherIp.ws.send(JSON.stringify({ type: "unknown", seq: i }));
        }
      }
      await waitUntil(() => otherIp.closeEvents.length === 1, 2000, "rate-limit disconnect");
      assert.ok(otherIp.messages.some((m) => m.code === "RATE_LIMIT_EXCEEDED"));
      assert.strictEqual(otherIp.closeEvents[0].code, 1008);

      c1.ws.close();
      c3.ws.close();
    } finally {
      await server.close();
    }
  });

  test("5. PostgresRoomStore enforces atomic maxPersistedRooms quota under concurrency while preserving updates to existing rooms", async () => {
    const pool = createSerializedFakePool();
    const store = createPostgresRoomStore({
      pool,
      maxPersistedRooms: 2
    });

    const doc1 = new RGADocument("s1");
    doc1.insert(0, "One");
    await store.saveRoom("quota-r1", doc1.exportSnapshot());

    // Two concurrent creations when only 1 slot remains -> strictly 1 succeeds, 1 fails ROOM_QUOTA_EXCEEDED
    const doc2 = new RGADocument("s2");
    doc2.insert(0, "Two");
    const doc3 = new RGADocument("s3");
    doc3.insert(0, "Three");

    const results = await Promise.allSettled([
      store.saveRoom("quota-r2", doc2.exportSnapshot()),
      store.saveRoom("quota-r3", doc3.exportSnapshot())
    ]);
    const fulfilled = results.filter((r) => r.status === "fulfilled");
    const rejected = results.filter((r) => r.status === "rejected");
    assert.strictEqual(fulfilled.length, 1);
    assert.strictEqual(rejected.length, 1);
    assert.strictEqual(rejected[0].reason.code, "ROOM_QUOTA_EXCEEDED");
    assert.strictEqual(pool.rows.size, 2);

    // Updating an existing room succeeds cleanly even at maxPersistedRooms limit
    await store.loadRoom("quota-r1");
    doc1.insert(3, "-Updated");
    const updated = await store.saveRoom("quota-r1", doc1.exportSnapshot());
    assert.strictEqual(updated.revision, "2");

    // Over WebSocket, quota exceeded emits permanent ROOM_CAPACITY_EXCEEDED
    const server = createSyncWebSocketServer({ port: 0, roomStore: store });
    const { url } = await server.start();
    try {
      const client = await connectRawWs(url);
      client.ws.send(JSON.stringify({ type: "join", roomId: "quota-r4", siteId: "s4" }));
      await waitUntil(() => client.messages.some((m) => m.type === "joined"));
      client.ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "quota-r4",
          envelope: {
            opId: "s4:1",
            fromSiteId: "s4",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "s4" }, originId: "ROOT", value: "Q" }
          }
        })
      );
      await waitUntil(() => client.messages.some((m) => m.code === "ROOM_CAPACITY_EXCEEDED"));
      client.ws.close();
    } finally {
      await server.close();
    }
  });

  test("6. generateDocumentRoomId provides >=128-bit entropy and production URL resolution rejects silent port-8080 fallback", () => {
    const generated = new Set();
    for (let i = 0; i < 100; i += 1) {
      const id = generateDocumentRoomId();
      assert.match(id, /^room-[0-9a-f]{32}$/);
      assert.strictEqual(isValidDocumentRoomId(id), true);
      generated.add(id);
    }
    assert.strictEqual(generated.size, 100);

    // Compatibility with legacy 16-hex room IDs remains intact
    assert.strictEqual(isValidDocumentRoomId("room-0123456789abcdef"), true);

    // Production without VITE_WS_URL does NOT silently build wss://<host>:8080
    assert.strictEqual(
      resolveDefaultWsUrl({
        env: { PROD: true },
        location: { hostname: "weaver-app.vercel.app", protocol: "https:" }
      }),
      ""
    );
    assert.strictEqual(
      resolveDefaultWsUrl({
        env: { PROD: true, VITE_WS_URL: "wss://weaver-sync.onrender.com" },
        location: { hostname: "weaver-app.vercel.app", protocol: "https:" }
      }),
      "wss://weaver-sync.onrender.com"
    );
    // Insecure ws:// rejected in HTTPS / production builds
    assert.strictEqual(
      resolveDefaultWsUrl({
        env: { PROD: true, VITE_WS_URL: "ws://weaver-sync.onrender.com" },
        location: { hostname: "weaver-app.vercel.app", protocol: "https:" }
      }),
      ""
    );
    // Local development loopback still resolves ws://127.0.0.1:8080
    assert.strictEqual(
      resolveDefaultWsUrl({
        env: { PROD: false },
        location: { hostname: "localhost", protocol: "http:" }
      }),
      "ws://127.0.0.1:8080"
    );

    // Env parser validates new public limits cleanly
    const parsed = parseServerEnvConfig({
      NODE_ENV: "production",
      HOST: "0.0.0.0",
      SYNC_STORAGE: "postgres",
      DATABASE_URL: "postgresql://u:p@host/db",
      ALLOWED_ORIGINS: "https://weaver.vercel.app",
      SYNC_TRUST_PROXY_HOPS: "1",
      SYNC_MAX_PERSISTED_ROOMS: "250",
      SYNC_HEARTBEAT_INTERVAL_MS: "25000",
      SYNC_MAX_CONNECTIONS_PER_IP: "20"
    });
    assert.strictEqual(parsed.trustProxyHops, 1);
    assert.strictEqual(parsed.maxPersistedRooms, 250);
    assert.strictEqual(parsed.heartbeatIntervalMs, 25000);
    assert.strictEqual(parsed.maxConnectionsPerIp, 20);
  });

  test("7. maxTotalPersistedBytes enforces atomic byte quota on updates, permits size reduction, checks concurrent updates, and preserves optimistic revision conflicts", async () => {
    const pool = createSerializedFakePool();

    const dA = new RGADocument("a");
    dA.insert(0, "Alpha");
    const snapABase = dA.exportSnapshot();
    const bytesABase = Buffer.byteLength(JSON.stringify(snapABase), "utf8");

    const dB = new RGADocument("b");
    dB.insert(0, "Bravo");
    const snapBBase = dB.exportSnapshot();
    const bytesBBase = Buffer.byteLength(JSON.stringify(snapBBase), "utf8");

    const dAMod = new RGADocument("a");
    dAMod.importSnapshot(snapABase);
    dAMod.insert(5, "123");
    const snapAMod = dAMod.exportSnapshot();
    const deltaA = Buffer.byteLength(JSON.stringify(snapAMod), "utf8") - bytesABase;

    const dBMod = new RGADocument("b");
    dBMod.importSnapshot(snapBBase);
    dBMod.insert(5, "123");
    const snapBMod = dBMod.exportSnapshot();
    const deltaB = Buffer.byteLength(JSON.stringify(snapBMod), "utf8") - bytesBBase;

    // Allow A + B + enough headroom for ONE room's moderate growth, NOT both combined
    const headroom = Math.max(deltaA, deltaB) + 20;
    assert.ok(headroom < deltaA + deltaB);
    const byteQuota = bytesABase + bytesBBase + headroom;
    const store1 = createPostgresRoomStore({ pool, maxPersistedRooms: 10, maxTotalPersistedBytes: byteQuota });
    const store2 = createPostgresRoomStore({ pool, maxPersistedRooms: 10, maxTotalPersistedBytes: byteQuota });

    await store1.saveRoom("bytes-rA", snapABase);
    await store2.saveRoom("bytes-rB", snapBBase);

    // Oversized update exceeding byteQuota rejects cleanly without changing revision 1
    const dAGrow = new RGADocument("a");
    dAGrow.importSnapshot(snapABase);
    dAGrow.insert(5, "-123456789");
    await assert.rejects(
      () => store1.saveRoom("bytes-rA", dAGrow.exportSnapshot()),
      (err) => err.code === "ROOM_QUOTA_EXCEEDED"
    );

    // Concurrent moderate growths: each fits headroom alone, combined > byteQuota -> strictly 1 wins, 1 rejects ROOM_QUOTA_EXCEEDED
    const concurrent = await Promise.allSettled([
      store1.saveRoom("bytes-rA", snapAMod),
      store2.saveRoom("bytes-rB", snapBMod)
    ]);
    const wins = concurrent.filter((r) => r.status === "fulfilled");
    const fails = concurrent.filter((r) => r.status === "rejected");
    assert.strictEqual(wins.length, 1);
    assert.strictEqual(fails.length, 1);
    assert.strictEqual(fails[0].reason.code, "ROOM_QUOTA_EXCEEDED");

    // Stale revision on losing/outdated adapter MUST reject as STORAGE_CONFLICT, not ROOM_QUOTA_EXCEEDED
    const winnerRoomId = wins[0].value.roomId;
    const staleOtherStore = createPostgresRoomStore({ pool, maxPersistedRooms: 10, maxTotalPersistedBytes: byteQuota });
    const dStale = new RGADocument("stale");
    dStale.importSnapshot(winnerRoomId === "bytes-rA" ? snapABase : snapBBase);
    await assert.rejects(
      () => staleOtherStore.saveRoom(winnerRoomId, dStale.exportSnapshot(), { expectedRevision: "1" }),
      (err) => err.code === "STORAGE_CONFLICT"
    );

    // Decreasing size (smaller valid snapshot) MUST succeed even if total usage is tight
    const dSmaller = new RGADocument("shrink");
    dSmaller.insert(0, "S");
    const loadedWinner = await staleOtherStore.loadRoom(winnerRoomId);
    const shrunk = await staleOtherStore.saveRoom(winnerRoomId, dSmaller.exportSnapshot(), {
      expectedRevision: loadedWinner.revision
    });
    assert.strictEqual(shrunk.revision, "3");
  });
});
