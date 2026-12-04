/**
 * WEAVER — Opt-In Real PostgreSQL Integration Tests
 *
 * Requires `TEST_DATABASE_URL` pointing to a dedicated disposable test database.
 * Execute explicitly via:
 *   TEST_DATABASE_URL=postgresql://... node --test tests/postgres-room-store.integration.js
 */

import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import pg from "pg";
import { RGADocument } from "../core/rga.js";
import { createPostgresRoomStore } from "../server/pg-room-store.js";
import { runMigrations } from "../server/migrate.js";

const { Pool } = pg;
const TEST_DB_URL = process.env.TEST_DATABASE_URL?.trim();

describe(
  "Phase 2.1 — Real PostgreSQL Integration Tests (opt-in via TEST_DATABASE_URL)",
  { skip: !TEST_DB_URL ? "TEST_DATABASE_URL not set; skipping real PostgreSQL integration tests" : false },
  () => {
    let adminPool;
    const roomPrefix = `it-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;

    before(async () => {
      adminPool = new Pool({ connectionString: TEST_DB_URL, max: 3 });
      await runMigrations({ pool: adminPool });
      // Repeat migration check (idempotent)
      const second = await runMigrations({ pool: adminPool });
      assert.strictEqual(second.applied.length, 0);
    });

    after(async () => {
      if (adminPool) {
        await adminPool.query("DELETE FROM weaver_rooms WHERE room_id LIKE $1", [`%${roomPrefix}%`]).catch(() => {});
        await adminPool.end();
      }
    });

    test("round trips snapshots with tombstones, pending ops, Unicode, NUL bytes, and odd room IDs", async () => {
      const store = createPostgresRoomStore({ connectionString: TEST_DB_URL });
      try {
        const roomId = `${roomPrefix}\u0000-room-\ud800-🚀`;
        assert.strictEqual(await store.loadRoom(roomId), null);

        const doc = new RGADocument("pg-s1");
        doc.insert(0, "Real\u0000Postgres😀Text");
        doc.delete(4); // delete NUL or keep tombstones + another NUL
        const snap = doc.exportSnapshot();

        const saved = await store.saveRoom(roomId, snap);
        assert.strictEqual(saved.revision, "1");

        const loaded = await store.loadRoom(roomId);
        assert.strictEqual(loaded.roomId, roomId);
        assert.strictEqual(loaded.revision, "1");
        assert.deepStrictEqual(loaded.snapshot, snap);

        const health = await store.checkHealth();
        assert.deepStrictEqual(health, { ok: true });
      } finally {
        await store.close();
      }
    });

    test("enforces SQL BIGINT optimistic concurrency across independent store instances", async () => {
      const storeA = createPostgresRoomStore({ connectionString: TEST_DB_URL });
      const storeB = createPostgresRoomStore({ connectionString: TEST_DB_URL });
      try {
        const roomId = `${roomPrefix}-conflict`;
        const docInit = new RGADocument("init");
        docInit.insert(0, "v1");
        await storeA.saveRoom(roomId, docInit.exportSnapshot());

        const rA = await storeA.loadRoom(roomId);
        const rB = await storeB.loadRoom(roomId);
        assert.strictEqual(rA.revision, "1");
        assert.strictEqual(rB.revision, "1");

        const dB = new RGADocument("b");
        dB.importSnapshot(rB.snapshot);
        dB.insert(2, "-B");
        const sB = await storeB.saveRoom(roomId, dB.exportSnapshot());
        assert.strictEqual(sB.revision, "2");

        const dA = new RGADocument("a");
        dA.importSnapshot(rA.snapshot);
        dA.insert(2, "-A");
        await assert.rejects(
          () => storeA.saveRoom(roomId, dA.exportSnapshot()),
          (err) => err.code === "STORAGE_CONFLICT"
        );
      } finally {
        await Promise.all([storeA.close(), storeB.close()]);
      }
    });

    test("enforces atomic persisted-room creation quota under real PostgreSQL concurrency while allowing updates to existing rooms", async () => {
      const countRes = await adminPool.query("SELECT COUNT(*)::int AS cnt FROM weaver_rooms");
      const currentCount = Number(countRes.rows[0].cnt);
      const quotaLimit = currentCount + 1;

      const store1 = createPostgresRoomStore({ connectionString: TEST_DB_URL, maxPersistedRooms: quotaLimit });
      const store2 = createPostgresRoomStore({ connectionString: TEST_DB_URL, maxPersistedRooms: quotaLimit });

      try {
        const d1 = new RGADocument("q1");
        d1.insert(0, "One");
        const d2 = new RGADocument("q2");
        d2.insert(0, "Two");

        const [res1, res2] = await Promise.allSettled([
          store1.saveRoom(`${roomPrefix}-quota-1`, d1.exportSnapshot()),
          store2.saveRoom(`${roomPrefix}-quota-2`, d2.exportSnapshot())
        ]);
        const fulfilled = [res1, res2].filter((r) => r.status === "fulfilled");
        const rejected = [res1, res2].filter((r) => r.status === "rejected");

        assert.strictEqual(fulfilled.length, 1);
        assert.strictEqual(rejected.length, 1);
        assert.strictEqual(rejected[0].reason.code, "ROOM_QUOTA_EXCEEDED");

        // Updating the surviving room still succeeds cleanly even at quota limit
        const winnerRoomId = fulfilled[0].value.roomId;
        const winnerStore = res1.status === "fulfilled" ? store1 : store2;
        const winnerDoc = res1.status === "fulfilled" ? d1 : d2;
        winnerDoc.insert(3, "-Updated");
        const updated = await winnerStore.saveRoom(winnerRoomId, winnerDoc.exportSnapshot());
        assert.strictEqual(updated.revision, "2");
      } finally {
        await Promise.all([store1.close(), store2.close()]);
      }
    });

    test("enforces maxTotalPersistedBytes atomically on existing room updates while permitting shrinking updates", async () => {
      const sumRes = await adminPool.query(
        "SELECT COALESCE(SUM(snapshot_bytes), 0)::bigint AS total_bytes FROM weaver_rooms"
      );
      const baseBytes = BigInt(sumRes.rows[0].total_bytes);

      const dBase = new RGADocument("bq1");
      dBase.insert(0, "Hi");
      const snapBase = dBase.exportSnapshot();
      const baseRoomBytes = BigInt(Buffer.byteLength(JSON.stringify(snapBase), "utf8"));

      // Room limit allows creation + 200B headroom (too small for large growth)
      const byteLimit = Number(baseBytes + baseRoomBytes + 200n);
      const store = createPostgresRoomStore({
        connectionString: TEST_DB_URL,
        maxPersistedRooms: null,
        maxTotalPersistedBytes: byteLimit
      });
      try {
        const roomId = `${roomPrefix}-bytes-update`;
        await store.saveRoom(roomId, snapBase);

        const dGrow = new RGADocument("bq1");
        dGrow.importSnapshot(snapBase);
        dGrow.insert(2, "ExtraCharsExceeding200Bytes");
        await assert.rejects(
          () => store.saveRoom(roomId, dGrow.exportSnapshot()),
          (err) => err.code === "ROOM_QUOTA_EXCEEDED"
        );

        // Smaller replacement succeeds even near quota limit
        const dSmall = new RGADocument("bq-small");
        dSmall.insert(0, "A");
        const updated = await store.saveRoom(roomId, dSmall.exportSnapshot());
        assert.strictEqual(updated.revision, "2");
      } finally {
        await store.close();
      }
    });
  }
);
