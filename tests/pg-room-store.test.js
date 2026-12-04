import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { WebSocket } from "ws";
import { RGADocument } from "../core/rga.js";
import {
  createPostgresRoomStore,
  encodeRoomIdForPgText,
  decodeRoomIdFromPgText,
  parseRevisionBigInt,
  POSTGRES_ROOM_STORAGE_SCHEMA_VERSION
} from "../server/pg-room-store.js";
import { runMigrations, verifyRoomSchema, loadMigrations } from "../server/migrate.js";
import { loadServerEnvFiles } from "../server/env.js";
import { createSyncWebSocketServer, parseServerEnvConfig } from "../server/ws-server.js";

/**
 * In-memory SQL-emulating fake PostgreSQL pool for dependency-injected unit tests.
 * Validates parameter constraints cleanly and allows injecting pre/post-commit faults.
 */
function createFakePgPool() {
  const rows = new Map(); // encoded room_id -> row object
  const queries = [];
  let endCalls = 0;
  let nextHook = null;

  function setNextQueryHook(fn) {
    nextHook = fn;
  }

  function cloneRow(row) {
    return {
      room_id: row.room_id,
      schema_version: row.schema_version,
      revision: row.revision.toString(),
      snapshot: Buffer.from(row.snapshot),
      node_count: row.node_count,
      snapshot_bytes: row.snapshot_bytes,
      updated_at_ms: row.updated_at_ms
    };
  }

  async function query(sql, params = []) {
    queries.push({ sql, params });
    if (nextHook) {
      const hook = nextHook;
      nextHook = null;
      const intercepted = await hook(sql, params, rows);
      if (intercepted !== undefined) {
        return intercepted;
      }
    }

    const normalized = sql.replace(/\s+/g, " ").trim();

    if (normalized === "SELECT 1 AS ok") {
      return { rows: [{ ok: 1 }] };
    }

    if (normalized === "SELECT 1 FROM weaver_rooms WHERE room_id = $1") {
      const [roomId] = params;
      assertValidPgText(roomId);
      return { rows: rows.has(roomId) ? [{ "?column?": 1 }] : [] };
    }

    if (normalized.startsWith("SELECT COUNT(*)::bigint AS total_rooms")) {
      let totalBytes = 0n;
      for (const r of rows.values()) {
        totalBytes += BigInt(r.snapshot_bytes ?? 0);
      }
      return {
        rows: [{ total_rooms: String(rows.size), total_bytes: totalBytes.toString() }]
      };
    }

    if (normalized.startsWith("SELECT revision, snapshot_bytes FROM weaver_rooms WHERE room_id = $1")) {
      const [roomId] = params;
      assertValidPgText(roomId);
      const r = rows.get(roomId);
      return { rows: r ? [{ revision: r.revision.toString(), snapshot_bytes: r.snapshot_bytes }] : [] };
    }

    if (normalized.startsWith("SELECT COALESCE(SUM(snapshot_bytes), 0)::bigint AS total_bytes FROM weaver_rooms")) {
      let totalBytes = 0n;
      for (const r of rows.values()) {
        totalBytes += BigInt(r.snapshot_bytes ?? 0);
      }
      return { rows: [{ total_bytes: totalBytes.toString() }] };
    }

    if (normalized.startsWith("SELECT room_id, schema_version, revision, snapshot")) {
      const [roomId] = params;
      assertValidPgText(roomId);
      const row = rows.get(roomId);
      return { rows: row ? [cloneRow(row)] : [] };
    }

    if (normalized.startsWith("INSERT INTO weaver_rooms")) {
      const [roomId, schemaVersion, snapshotBuf, nodeCount, snapshotBytes] = params;
      assertValidPgText(roomId);
      if (!Buffer.isBuffer(snapshotBuf)) {
        throw new TypeError("Expected BYTEA Buffer for snapshot");
      }
      if (snapshotBytes !== snapshotBuf.byteLength) {
        throw new Error("CHECK constraint failed: snapshot_bytes = octet_length(snapshot)");
      }
      if (rows.has(roomId)) {
        return { rows: [] };
      }
      const created = {
        room_id: roomId,
        schema_version: schemaVersion,
        revision: 1n,
        snapshot: Buffer.from(snapshotBuf),
        node_count: nodeCount,
        snapshot_bytes: snapshotBytes,
        updated_at_ms: Date.now()
      };
      rows.set(roomId, created);
      return {
        rows: [{ revision: created.revision.toString(), updated_at_ms: created.updated_at_ms }]
      };
    }

    if (normalized.startsWith("UPDATE weaver_rooms")) {
      const [roomId, schemaVersion, snapshotBuf, nodeCount, snapshotBytes, expectedRevStr] = params;
      assertValidPgText(roomId);
      if (!Buffer.isBuffer(snapshotBuf)) {
        throw new TypeError("Expected BYTEA Buffer for snapshot");
      }
      if (snapshotBytes !== snapshotBuf.byteLength) {
        throw new Error("CHECK constraint failed: snapshot_bytes = octet_length(snapshot)");
      }
      const expectedRev = BigInt(expectedRevStr);
      const existing = rows.get(roomId);
      if (!existing || existing.revision !== expectedRev) {
        return { rows: [] };
      }
      existing.schema_version = schemaVersion;
      existing.revision = existing.revision + 1n;
      existing.snapshot = Buffer.from(snapshotBuf);
      existing.node_count = nodeCount;
      existing.snapshot_bytes = snapshotBytes;
      existing.updated_at_ms = Date.now();
      return {
        rows: [{ revision: existing.revision.toString(), updated_at_ms: existing.updated_at_ms }]
      };
    }

    throw new Error(`Unhandled SQL in FakePgPool: ${normalized}`);
  }

  async function end() {
    endCalls += 1;
  }

  return {
    rows,
    queries,
    getEndCalls: () => endCalls,
    setNextQueryHook,
    query,
    end
  };
}

function assertValidPgText(value) {
  if (typeof value !== "string") {
    throw new TypeError("Expected string parameter for TEXT column");
  }
  if (value.includes("\u0000")) {
    throw new Error('invalid byte sequence for encoding "UTF8": 0x00');
  }
  if (Buffer.from(value, "utf8").toString("utf8") !== value) {
    throw new Error("invalid UTF-16 lone surrogate for UTF-8 TEXT parameter");
  }
}

describe("Phase 2.1 — PostgresRoomStore Unit & Adversarial Persistence Tests", () => {
  test("1. loadRoom returns null only when room genuinely does not exist", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const missing = await store.loadRoom("nonexistent-room");
    assert.strictEqual(missing, null);
    await store.close();
  });

  test("2. saves and loads complete validated snapshot preserving all metadata", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool, now: () => 1700000000000 });

    const doc = new RGADocument("site-alpha");
    doc.insert(0, "Hello Weaver");
    const snap = doc.exportSnapshot();

    const saved = await store.saveRoom("room-alpha", snap);
    assert.strictEqual(saved.schemaVersion, POSTGRES_ROOM_STORAGE_SCHEMA_VERSION);
    assert.strictEqual(saved.roomId, "room-alpha");
    assert.strictEqual(saved.revision, "1");
    assert.ok(typeof saved.updatedAt === "number" && Number.isFinite(saved.updatedAt));

    const loaded = await store.loadRoom("room-alpha");
    assert.ok(loaded);
    assert.strictEqual(loaded.roomId, "room-alpha");
    assert.strictEqual(loaded.schemaVersion, 1);
    assert.strictEqual(loaded.revision, "1");
    assert.deepStrictEqual(loaded.snapshot, snap);

    const verifier = new RGADocument("check");
    verifier.importSnapshot(loaded.snapshot);
    assert.strictEqual(verifier.getText(), "Hello Weaver");
  });

  test("3. preserves tombstones losslessly across save and load", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const doc = new RGADocument("site-tomb");
    doc.insert(0, "abcd");
    doc.delete(1); // delete 'b'
    doc.delete(1); // delete 'c'
    const snap = doc.exportSnapshot();
    assert.strictEqual(snap.nodes.filter((n) => n.deleted).length, 2);

    await store.saveRoom("room-tombstones", snap);
    const loaded = await store.loadRoom("room-tombstones");
    assert.strictEqual(loaded.snapshot.nodes.length, 4);
    assert.strictEqual(loaded.snapshot.nodes.filter((n) => n.deleted).length, 2);

    const restored = new RGADocument("restored");
    restored.importSnapshot(loaded.snapshot);
    assert.strictEqual(restored.getText(), "ad");
  });

  test("4. preserves pending operations and pending deletions until missing causal ops arrive", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const remoteOrigin = new RGADocument("origin-site");
    const opA = remoteOrigin.insert(0, "A")[0];
    const opB = remoteOrigin.insert(1, "B")[0];
    const opDelB = remoteOrigin.delete(1);

    const doc = new RGADocument("receiver");
    // Deliver child B and delete B before parent A arrives
    doc.applyRemote(opB);
    doc.applyRemote(opDelB);
    assert.strictEqual(doc.pendingOpsById.size, 1);
    assert.strictEqual(doc.pendingDeletions.size, 1);

    await store.saveRoom("room-pending", doc.exportSnapshot());
    const loaded = await store.loadRoom("room-pending");
    assert.strictEqual(loaded.snapshot.pendingOperations.length, 1);
    assert.strictEqual(loaded.snapshot.pendingDeletions.length, 1);

    const resumed = new RGADocument("resumed");
    resumed.importSnapshot(loaded.snapshot);
    assert.strictEqual(resumed.getText(), "");
    // Delivering opA resolves buffered opB and tombstone opDelB cleanly
    resumed.applyRemote(opA);
    assert.strictEqual(resumed.getText(), "A");
  });

  test("5. preserves Unicode code points, astral emojis, and NUL characters losslessly", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const doc = new RGADocument("site-unicode");
    const specialText = "Hi\u0000😀Café\u0301中文\u0000End";
    doc.insert(0, specialText);

    await store.saveRoom("room-unicode-nul", doc.exportSnapshot());
    const loaded = await store.loadRoom("room-unicode-nul");

    const restored = new RGADocument("restore-unicode");
    restored.importSnapshot(loaded.snapshot);
    assert.strictEqual(restored.getText(), specialText);
  });

  test("6. supports all valid roomId formats collision-free (case, paths, NUL, lone surrogates)", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const ids = [
      "RoomA",
      "rooma",
      "../escaped/../../secret",
      "room with spaces & symbols !@#",
      "room-emoji-🚀",
      "room\u0000nul",
      "room-u:literal-prefix",
      "room-w:literal-prefix",
      "room-\ud800-lone-high",
      "room-\udc00-lone-low",
      "x".repeat(128)
    ];

    const encodedSet = new Set();
    for (let i = 0; i < ids.length; i += 1) {
      const id = ids[i];
      const encoded = encodeRoomIdForPgText(id);
      assert.strictEqual(encodedSet.has(encoded), false, `Collision on ${id}`);
      encodedSet.add(encoded);
      assert.strictEqual(decodeRoomIdFromPgText(encoded), id);

      const doc = new RGADocument(`s-${i}`);
      doc.insert(0, `doc-${i}`);
      await store.saveRoom(id, doc.exportSnapshot());
    }

    for (let i = 0; i < ids.length; i += 1) {
      const loaded = await store.loadRoom(ids[i]);
      assert.strictEqual(loaded.roomId, ids[i]);
      const checkDoc = new RGADocument("chk");
      checkDoc.importSnapshot(loaded.snapshot);
      assert.strictEqual(checkDoc.getText(), `doc-${i}`);
    }

    await assert.rejects(() => store.loadRoom(""), (err) => err.code === "INVALID_ROOM");
    await assert.rejects(() => store.loadRoom("   \t  "), (err) => err.code === "INVALID_ROOM");
    await assert.rejects(() => store.loadRoom("bad\nid"), (err) => err.code === "INVALID_ROOM");
    await assert.rejects(() => store.loadRoom("a".repeat(129)), (err) => err.code === "INVALID_ROOM");
  });

  test("7. validates schema_version, metadata consistency, and unsafe BIGINT revisions", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const doc = new RGADocument("s1");
    doc.insert(0, "abc");
    await store.saveRoom("room-rev", doc.exportSnapshot());

    const encoded = encodeRoomIdForPgText("room-rev");
    const row = pool.rows.get(encoded);

    // Unsupported schema_version
    row.schema_version = 2;
    await assert.rejects(() => store.loadRoom("room-rev"), (err) => err.code === "CORRUPTED_ROOM_DATA");
    row.schema_version = 1;

    // Large PostgreSQL BIGINT beyond Number.MAX_SAFE_INTEGER works losslessly
    const bigRev = "9007199254740993";
    row.revision = BigInt(bigRev);
    const loadedBig = await store.loadRoom("room-rev");
    assert.strictEqual(loadedBig.revision, bigRev);

    doc.insert(3, "d");
    const savedBig = await store.saveRoom("room-rev", doc.exportSnapshot());
    assert.strictEqual(savedBig.revision, "9007199254740994");
    assert.strictEqual(pool.rows.get(encoded).revision, 9007199254740994n);

    assert.throws(() => parseRevisionBigInt(Number.MAX_SAFE_INTEGER + 1), (err) => err.code === "CORRUPTED_ROOM_DATA");
    assert.throws(() => parseRevisionBigInt("0"), (err) => err.code === "CORRUPTED_ROOM_DATA");
    assert.strictEqual(parseRevisionBigInt("0", { allowZero: true }), 0n);
  });

  test("8. rejects corrupted BYTEA, bad UTF-8, invalid JSON, room mismatch, and CRDT invariant violations", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const doc = new RGADocument("s1");
    doc.insert(0, "valid");
    await store.saveRoom("corrupt-room", doc.exportSnapshot());
    const encoded = encodeRoomIdForPgText("corrupt-room");
    const row = pool.rows.get(encoded);

    // Invalid UTF-8 bytes
    const origSnap = Buffer.from(row.snapshot);
    row.snapshot = Buffer.from([0xff, 0xfe, 0xfd]);
    row.snapshot_bytes = 3;
    await assert.rejects(() => store.loadRoom("corrupt-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");

    // Corrupted JSON
    row.snapshot = Buffer.from("{bad json", "utf8");
    row.snapshot_bytes = row.snapshot.byteLength;
    await assert.rejects(() => store.loadRoom("corrupt-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");

    // CRDT invariant error (duplicate node ID / bad snapshot version)
    row.snapshot = Buffer.from(JSON.stringify({ version: 1, counter: 0, nodes: [{ bad: true }] }), "utf8");
    row.snapshot_bytes = row.snapshot.byteLength;
    await assert.rejects(() => store.loadRoom("corrupt-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");

    // Room mismatch
    row.snapshot = origSnap;
    row.snapshot_bytes = origSnap.byteLength;
    row.node_count = 5;
    row.room_id = encodeRoomIdForPgText("another-room");
    await assert.rejects(() => store.loadRoom("corrupt-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");

    // Node count mismatch
    row.room_id = encoded;
    row.node_count = 999;
    await assert.rejects(() => store.loadRoom("corrupt-room"), (err) => err.code === "CORRUPTED_ROOM_DATA");
  });

  test("9. conditional first-write conflicts reject second writer without overwriting existing room", async () => {
    const pool = createFakePgPool();
    const storeA = createPostgresRoomStore({ pool });
    const storeB = createPostgresRoomStore({ pool });

    const docA = new RGADocument("a");
    docA.insert(0, "OwnerA");
    await storeA.saveRoom("shared-room", docA.exportSnapshot());

    // storeB confirmed absent earlier or never loaded before trying first insert
    assert.strictEqual(await storeB.loadRoom("fresh-other-room"), null);
    const docB = new RGADocument("b");
    docB.insert(0, "OverwriteB");

    await assert.rejects(
      () => storeB.saveRoom("shared-room", docB.exportSnapshot()),
      (err) => err.code === "STORAGE_CONFLICT"
    );

    const check = await storeA.loadRoom("shared-room");
    const chkDoc = new RGADocument("chk");
    chkDoc.importSnapshot(check.snapshot);
    assert.strictEqual(chkDoc.getText(), "OwnerA");
    assert.strictEqual(check.revision, "1");
  });

  test("10. stale revision across separate adapter instances & explicit expectedRevision fail safely", async () => {
    const pool = createFakePgPool();
    const storeA = createPostgresRoomStore({ pool });
    const storeB = createPostgresRoomStore({ pool });

    const docInit = new RGADocument("init");
    docInit.insert(0, "Base");
    await storeA.saveRoom("room-stale", docInit.exportSnapshot());

    const loadA = await storeA.loadRoom("room-stale");
    const loadB = await storeB.loadRoom("room-stale");
    assert.strictEqual(loadA.revision, "1");
    assert.strictEqual(loadB.revision, "1");

    // B updates cleanly to rev 2
    const docB = new RGADocument("b");
    docB.importSnapshot(loadB.snapshot);
    docB.insert(4, "-B");
    const savedB = await storeB.saveRoom("room-stale", docB.exportSnapshot());
    assert.strictEqual(savedB.revision, "2");

    // A attempts stale write from rev 1 -> rejected without clobbering B
    const docA = new RGADocument("a");
    docA.importSnapshot(loadA.snapshot);
    docA.insert(4, "-A");
    await assert.rejects(
      () => storeA.saveRoom("room-stale", docA.exportSnapshot()),
      (err) => err.code === "STORAGE_CONFLICT"
    );

    // Explicit expectedRevision mismatch against newer cached state also rejects cleanly
    await assert.rejects(
      () => storeB.saveRoom("room-stale", docB.exportSnapshot(), { expectedRevision: "1" }),
      (err) => err.code === "STORAGE_CONFLICT"
    );

    const finalLoad = await storeB.loadRoom("room-stale");
    const finalDoc = new RGADocument("fin");
    finalDoc.importSnapshot(finalLoad.snapshot);
    assert.strictEqual(finalDoc.getText(), "Base-B");
    assert.strictEqual(finalLoad.revision, "2");
  });

  test("11. concurrent saveRoom calls on single instance serialize and reject conflicting second write", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const base = new RGADocument("base");
    base.insert(0, "Start");
    await store.saveRoom("room-concurrent", base.exportSnapshot());

    const loaded = await store.loadRoom("room-concurrent");
    const d1 = new RGADocument("c1");
    d1.importSnapshot(loaded.snapshot);
    d1.insert(5, "-1");

    const d2 = new RGADocument("c2");
    d2.importSnapshot(loaded.snapshot);
    d2.insert(5, "-2");

    // Concurrent calls entered at same rev 1: first commits rev 2, second sees moved revision -> conflict
    const [r1, r2] = await Promise.allSettled([
      store.saveRoom("room-concurrent", d1.exportSnapshot()),
      store.saveRoom("room-concurrent", d2.exportSnapshot())
    ]);

    assert.strictEqual(r1.status, "fulfilled");
    assert.strictEqual(r1.value.revision, "2");
    assert.strictEqual(r2.status, "rejected");
    assert.strictEqual(r2.reason.code, "STORAGE_CONFLICT");
  });

  test("12. connection/query errors fail explicitly with STORAGE_ERROR and forbid insecure TLS", async () => {
    assert.throws(
      () =>
        createPostgresRoomStore({
          connectionString: "postgresql://user:secret@localhost:5432/db",
          ssl: { rejectUnauthorized: false }
        }),
      /rejectUnauthorized/
    );

    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    pool.setNextQueryHook(async () => {
      throw new Error("ECONNREFUSED 127.0.0.1:5432");
    });
    // DB failure MUST NOT turn into null (missing room)
    await assert.rejects(() => store.loadRoom("any-room"), (err) => err.code === "STORAGE_ERROR");
  });

  test("13. ambiguous write (committed in DB before response drop) blocks blind retry until reload", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const d0 = new RGADocument("s0");
    d0.insert(0, "Init");
    await store.saveRoom("room-ambiguous", d0.exportSnapshot());

    const loaded = await store.loadRoom("room-ambiguous");
    const d1 = new RGADocument("s1");
    d1.importSnapshot(loaded.snapshot);
    d1.insert(4, "-CommittedBeforeDrop");

    // Simulate query committing in Postgres then socket timing out before reply arrives
    pool.setNextQueryHook(async (sql, params, rowsMap) => {
      const encoded = params[0];
      const existing = rowsMap.get(encoded);
      existing.revision = existing.revision + 1n;
      existing.snapshot = Buffer.from(params[2]);
      existing.node_count = params[3];
      existing.snapshot_bytes = params[4];
      throw new Error("Connection terminated unexpectedly after commit");
    });

    await assert.rejects(
      () => store.saveRoom("room-ambiguous", d1.exportSnapshot()),
      (err) => err.code === "STORAGE_ERROR"
    );

    // Blind direct retry MUST be blocked while revision state is uncertain
    const d2 = new RGADocument("s2");
    d2.insert(0, "BlindOverwrite");
    await assert.rejects(
      () => store.saveRoom("room-ambiguous", d2.exportSnapshot()),
      (err) => err.code === "STORAGE_CONFLICT"
    );

    // Reloading reads authoritative committed rev 2 cleanly and restores ability to save rev 3
    const afterReload = await store.loadRoom("room-ambiguous");
    assert.strictEqual(afterReload.revision, "2");
    const chk = new RGADocument("chk");
    chk.importSnapshot(afterReload.snapshot);
    assert.strictEqual(chk.getText(), "Init-CommittedBeforeDrop");

    chk.insert(chk.getText().length, "!");
    const savedAfterReload = await store.saveRoom("room-ambiguous", chk.exportSnapshot());
    assert.strictEqual(savedAfterReload.revision, "3");
  });

  test("14. stores exact UTF-8 byte count and node_count from validated payload", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const doc = new RGADocument("bytes");
    doc.insert(0, "A😀\u0000"); // 3 code points: 'A', '😀' (4 UTF-8 bytes), '\u0000'
    doc.delete(0);
    const snap = doc.exportSnapshot();
    const expectedBytes = Buffer.byteLength(JSON.stringify(snap), "utf8");

    await store.saveRoom("room-bytes", snap);
    const stored = pool.rows.get(encodeRoomIdForPgText("room-bytes"));
    assert.strictEqual(stored.node_count, 3);
    assert.strictEqual(stored.snapshot_bytes, expectedBytes);
    assert.strictEqual(stored.snapshot.byteLength, expectedBytes);
  });

  test("15. pool ownership prevents closing injected pool while close() drains and rejects new calls", async () => {
    const injectedPool = createFakePgPool();
    const storeWithInjected = createPostgresRoomStore({ pool: injectedPool });
    assert.strictEqual(storeWithInjected.ownsPool, false);

    await storeWithInjected.close();
    await storeWithInjected.close(); // idempotent
    assert.strictEqual(injectedPool.getEndCalls(), 0);
    await assert.rejects(() => storeWithInjected.loadRoom("r1"), (err) => err.code === "STORE_CLOSED");

    const ownedStore = createPostgresRoomStore({
      connectionString: "postgresql://user:pass@127.0.0.1:5432/weaver_test"
    });
    assert.strictEqual(ownedStore.ownsPool, true);
    await ownedStore.close();
  });

  test("16. checkHealth verifies SELECT 1, propagates DB errors, and fails when closed", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });

    const ok = await store.checkHealth();
    assert.deepStrictEqual(ok, { ok: true });

    pool.setNextQueryHook(async () => {
      throw new Error("DB unreachable");
    });
    await assert.rejects(() => store.checkHealth(), (err) => err.code === "STORAGE_ERROR");

    await store.close();
    await assert.rejects(() => store.checkHealth(), (err) => err.code === "STORE_CLOSED");
  });
});

describe("Phase 2.1 — Explicit Migration Runner Unit Validation", () => {
  test("runMigrations is idempotent and detects checksum drift and incompatible schema", async () => {
    const migrations = await loadMigrations();
    assert.strictEqual(migrations.length >= 1, true);
    assert.strictEqual(migrations[0].filename, "001_create_weaver_rooms.sql");

    const appliedTable = new Map();
    const columnsState = new Map([
      ["room_id", "text"],
      ["schema_version", "integer"],
      ["revision", "bigint"],
      ["snapshot", "bytea"],
      ["node_count", "integer"],
      ["snapshot_bytes", "integer"],
      ["created_at", "timestamp with time zone"],
      ["updated_at", "timestamp with time zone"]
    ]);
    let ddlExecuted = 0;

    const fakePool = {
      async connect() {
        return {
          release() {},
          async query(sql, params = []) {
            const norm = sql.replace(/\s+/g, " ").trim();
            if (norm.startsWith("SELECT pg_advisory_lock") || norm.startsWith("SELECT pg_advisory_unlock")) {
              return { rows: [] };
            }
            if (norm === "BEGIN" || norm === "COMMIT" || norm === "ROLLBACK") {
              return { rows: [] };
            }
            if (norm.startsWith("CREATE TABLE IF NOT EXISTS weaver_schema_migrations")) {
              return { rows: [] };
            }
            if (norm.startsWith("SELECT version, filename, checksum FROM weaver_schema_migrations")) {
              return {
                rows: Array.from(appliedTable.entries()).map(([version, v]) => ({
                  version,
                  filename: v.filename,
                  checksum: v.checksum
                }))
              };
            }
            if (norm.startsWith("CREATE TABLE IF NOT EXISTS weaver_rooms")) {
              ddlExecuted += 1;
              return { rows: [] };
            }
            if (norm.startsWith("INSERT INTO weaver_schema_migrations")) {
              appliedTable.set(params[0], { filename: params[1], checksum: params[2] });
              return { rows: [] };
            }
            if (norm.includes("FROM information_schema.columns")) {
              return {
                rows: Array.from(columnsState.entries()).map(([column_name, data_type]) => ({
                  column_name,
                  data_type
                }))
              };
            }
            throw new Error(`Unhandled migration mock SQL: ${norm}`);
          }
        };
      }
    };

    const first = await runMigrations({ pool: fakePool });
    assert.strictEqual(first.applied.length, 1);
    assert.strictEqual(first.skipped.length, 0);
    assert.strictEqual(ddlExecuted, 1);

    // Repeat execution is a safe no-op
    const second = await runMigrations({ pool: fakePool });
    assert.strictEqual(second.applied.length, 0);
    assert.strictEqual(second.skipped.length, 1);
    assert.strictEqual(ddlExecuted, 1);

    // Detect checksum drift
    appliedTable.set(1, { filename: "001_create_weaver_rooms.sql", checksum: "tampered-checksum" });
    await assert.rejects(() => runMigrations({ pool: fakePool }), (err) => err.code === "SCHEMA_MISMATCH");

    // Detect incompatible column type
    appliedTable.set(1, { filename: "001_create_weaver_rooms.sql", checksum: migrations[0].checksum });
    columnsState.set("snapshot", "jsonb");
    await assert.rejects(() => runMigrations({ pool: fakePool }), (err) => err.code === "SCHEMA_INCOMPATIBLE");

    // verifyRoomSchema passes once valid
    columnsState.set("snapshot", "bytea");
    const client = await fakePool.connect();
    assert.strictEqual(await verifyRoomSchema(client), true);

    // Reject unknown future migration file name in temp dir
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "weaver-mig-"));
    try {
      await fs.writeFile(path.join(tmpDir, "invalid.sql"), "SELECT 1;");
      await assert.rejects(() => loadMigrations(tmpDir), (err) => err.code === "INVALID_MIGRATION");
    } finally {
      await fs.rm(tmpDir, { recursive: true, force: true });
    }
  });
});

describe("Phase 2.2 — Env Loading & WebSocket Server Postgres Wiring", () => {
  test("loadServerEnvFiles respects precedence: host env > .env.local > .env", async () => {
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "weaver-env-"));
    try {
      await fs.writeFile(path.join(tmpDir, ".env"), "SYNC_STORAGE=file\nFOO=from_env\nHOST_SET=ignored\n");
      await fs.writeFile(path.join(tmpDir, ".env.local"), "DATABASE_URL=postgres://local/db\nFOO=from_env_local\n");
      const targetEnv = { HOST_SET: "from_host" };
      loadServerEnvFiles({ cwd: tmpDir, env: targetEnv });
      assert.strictEqual(targetEnv.SYNC_STORAGE, "file");
      assert.strictEqual(targetEnv.DATABASE_URL, "postgres://local/db");
      assert.strictEqual(targetEnv.FOO, "from_env_local");
      assert.strictEqual(targetEnv.HOST_SET, "from_host");
    } finally {
      await fs.rm(tmpDir, { recursive: true, force: true });
    }
  });

  test("parseServerEnvConfig resolves storageType cleanly across postgres, file, and memory", () => {
    assert.strictEqual(parseServerEnvConfig({}, { defaultDataDir: "data/rooms" }).storageType, "file");
    assert.strictEqual(parseServerEnvConfig({}).storageType, "memory");
    assert.strictEqual(
      parseServerEnvConfig({ SYNC_STORAGE: "file", DATABASE_URL: "postgres://ignored/db" }, { defaultDataDir: "data/rooms" })
        .storageType,
      "file"
    );
    const pgCfg = parseServerEnvConfig({ SYNC_STORAGE: "postgres", DATABASE_URL: "postgres://u:p@host/db" });
    assert.strictEqual(pgCfg.storageType, "postgres");
    assert.strictEqual(pgCfg.databaseUrl, "postgres://u:p@host/db");

    assert.throws(() => parseServerEnvConfig({ SYNC_STORAGE: "postgres" }), /DATABASE_URL/i);
    assert.throws(() => parseServerEnvConfig({ SYNC_STORAGE: "redis" }), /Invalid SYNC_STORAGE/i);
  });

  test("ws-server tracks expectedRevision, evicts cache on STORAGE_CONFLICT, and calls roomStore.close()", async () => {
    const pool = createFakePgPool();
    const store = createPostgresRoomStore({ pool });
    const spyStore = {
      saveCalls: [],
      closeCalls: 0,
      loadRoom: (id) => store.loadRoom(id),
      saveRoom: (id, snap, opts) => {
        spyStore.saveCalls.push({ id, expectedRevision: opts?.expectedRevision });
        return store.saveRoom(id, snap, opts);
      },
      checkHealth: () => store.checkHealth(),
      close: async () => {
        spyStore.closeCalls += 1;
        await store.close();
      }
    };

    const server = createSyncWebSocketServer({ port: 0, roomStore: spyStore });
    const { url } = await server.start();
    const ws = new WebSocket(url);

    try {
      const messages = [];
      ws.on("message", (buf) => messages.push(JSON.parse(buf.toString("utf8"))));
      await new Promise((resolve) => ws.once("open", resolve));

      ws.send(JSON.stringify({ type: "join", roomId: "ws-rev-room", siteId: "s1", sync: true }));
      await new Promise((r) => setTimeout(r, 80));
      assert.ok(messages.some((m) => m.type === "joined" && m.durableRooms === true));

      ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "ws-rev-room",
          envelope: {
            opId: "s1:1",
            fromSiteId: "s1",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "s1" }, originId: "ROOT", value: "X" }
          }
        })
      );
      await new Promise((r) => setTimeout(r, 80));
      assert.strictEqual(spyStore.saveCalls.length, 1);
      assert.strictEqual(spyStore.saveCalls[0].expectedRevision, undefined); // spy wraps without explicit custom storageType
      assert.ok(messages.some((m) => m.type === "operation_ack" && m.durable === true));

      // Simulate external DB revision jump while room cached -> STORAGE_CONFLICT invalidates roomStates cache
      const encoded = encodeRoomIdForPgText("ws-rev-room");
      pool.rows.get(encoded).revision = 99n;
      ws.send(
        JSON.stringify({
          type: "operation",
          roomId: "ws-rev-room",
          envelope: {
            opId: "s1:2",
            fromSiteId: "s1",
            seq: 2,
            op: { type: "insert", id: { counter: 2, siteId: "s1" }, originId: "1:s1", value: "Y" }
          }
        })
      );
      await new Promise((r) => setTimeout(r, 80));
      assert.ok(messages.some((m) => m.type === "error" && m.code === "PERSISTENCE_FAILED"));
      assert.strictEqual(server.hasCachedRoomState("ws-rev-room"), false);
    } finally {
      ws.close();
      await server.close();
      assert.strictEqual(spyStore.closeCalls, 1);
    }
  });
});
