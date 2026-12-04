import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { DocumentAutosaveController } from "../frontend/autosave.js";
import { applyLocalTextEdit } from "../frontend/core/document-session.js";

function createMinimalDocStore() {
  const records = new Map();
  return {
    records,
    async seed(id, roomId) {
      records.set(id, {
        id,
        roomId,
        title: "Untitled document",
        snapshot: new ReplicaSession("seed").exportSnapshot(),
        updatedAt: Date.now()
      });
    },
    async updateMetadata(id, patch) {
      const existing = records.get(id);
      if (!existing) throw new Error(`Missing doc ${id}`);
      const next = { ...existing, title: patch.title ?? existing.title, updatedAt: Date.now() };
      records.set(id, structuredClone(next));
      return structuredClone(next);
    },
    async updateContent(id, payload) {
      const existing = records.get(id);
      if (!existing) throw new Error(`Missing doc ${id}`);
      const validator = new ReplicaSession("validator");
      validator.importSnapshot(payload.snapshot);
      const next = {
        ...existing,
        title: payload.title ?? existing.title,
        roomId: payload.roomId ?? existing.roomId,
        snapshot: structuredClone(payload.snapshot),
        charCount: Array.from(validator.getText()).length,
        updatedAt: Date.now()
      };
      records.set(id, structuredClone(next));
      return structuredClone(next);
    }
  };
}

describe("Stage 5 Step 1 — Local Editing Resilience Against Transport Failures", () => {
  test("A. transport throwing on first send preserves full local text, outbound log, and pending queue", () => {
    let sendAttempts = 0;
    const replica = new ReplicaSession("siteA", {
      send() {
        sendAttempts += 1;
        throw new Error("Socket closed unexpectedly");
      }
    });

    const outcome = applyLocalTextEdit({
      replica,
      prevText: "",
      nextText: "Hello",
      persistedSignature: ""
    });

    assert.strictEqual(sendAttempts, 1);
    assert.strictEqual(replica.getText(), "Hello");
    assert.strictEqual(outcome.lastSyncedText, "Hello");
    assert.strictEqual(outcome.shouldMarkDirty, true);
    assert.match(outcome.deliveryError?.message ?? "", /Socket closed unexpectedly/);

    const outboundLog = replica.getOutboundLog();
    const pendingQueue = replica.getPendingOutbound();
    assert.strictEqual(outboundLog.length, 5);
    assert.strictEqual(pendingQueue.length, 5);
    assert.strictEqual(replica.getPendingOutboundCount(), 5);
    assert.deepStrictEqual(
      pendingQueue.map((e) => e.op.value),
      ["H", "e", "l", "l", "o"]
    );
    assert.deepStrictEqual(
      pendingQueue.map((e) => e.seq),
      [1, 2, 3, 4, 5]
    );
  });

  test("B. mid-send transport failure preserves complete local text, all logs, and remaining pending envelopes", () => {
    const delivered = [];
    const replica = new ReplicaSession("siteA", {
      send(envelope) {
        if (delivered.length >= 2) {
          throw new Error("Simulated mid-burst failure");
        }
        delivered.push(envelope);
      }
    });

    const outcome = applyLocalTextEdit({
      replica,
      prevText: "",
      nextText: "Hello",
      persistedSignature: ""
    });

    assert.strictEqual(replica.getText(), "Hello");
    assert.strictEqual(outcome.lastSyncedText, "Hello");
    assert.strictEqual(delivered.length, 2);
    assert.deepStrictEqual(
      delivered.map((e) => e.op.value),
      ["H", "e"]
    );

    const outboundLog = replica.getOutboundLog();
    const pendingQueue = replica.getPendingOutbound();
    assert.strictEqual(outboundLog.length, 5);
    assert.strictEqual(pendingQueue.length, 3);
    assert.deepStrictEqual(
      pendingQueue.map((e) => e.op.value),
      ["l", "l", "o"]
    );
    assert.deepStrictEqual(
      pendingQueue.map((e) => e.seq),
      [3, 4, 5]
    );
  });

  test("C. editing with disconnected or unsynchronized transport succeeds locally and queues operations", () => {
    const offlineReplica = new ReplicaSession("site-offline");
    const offlineOutcome = applyLocalTextEdit({
      replica: offlineReplica,
      prevText: "",
      nextText: "Offline draft",
      persistedSignature: ""
    });

    assert.strictEqual(offlineReplica.getText(), "Offline draft");
    assert.strictEqual(offlineOutcome.lastSyncedText, "Offline draft");
    assert.strictEqual(offlineOutcome.deliveryError, null);
    assert.strictEqual(offlineReplica.getPendingOutboundCount(), 13);

    // Also verify attached but unconnected WebSocketTransportAdapter (send throws synchronously)
    const unsyncedReplica = new ReplicaSession("site-unsynced");
    new WebSocketTransportAdapter({
      url: "ws://127.0.0.1:1",
      roomId: "room-unsynced",
      replica: unsyncedReplica,
      WebSocketImpl: class MockWs {
        static OPEN = 1;
        static CONNECTING = 0;
        static CLOSED = 3;
        addEventListener() {}
      }
    });

    const unsyncedOutcome = applyLocalTextEdit({
      replica: unsyncedReplica,
      prevText: "",
      nextText: "Draft",
      persistedSignature: ""
    });

    assert.strictEqual(unsyncedReplica.getText(), "Draft");
    assert.strictEqual(unsyncedOutcome.lastSyncedText, "Draft");
    assert.match(unsyncedOutcome.deliveryError?.message ?? "", /not synchronized/);
    assert.strictEqual(unsyncedReplica.getPendingOutboundCount(), 5);
  });

  test("D. subsequent edits after transport failure compute accurate diffs and preserve causal sequence", () => {
    const replica = new ReplicaSession("siteA", {
      send() {
        throw new Error("Network down");
      }
    });

    const step1 = applyLocalTextEdit({
      replica,
      prevText: "",
      nextText: "Hi",
      persistedSignature: ""
    });
    assert.strictEqual(step1.lastSyncedText, "Hi");

    const step2 = applyLocalTextEdit({
      replica,
      prevText: step1.lastSyncedText,
      nextText: "Hi! World",
      persistedSignature: step1.persistedSignature
    });
    assert.strictEqual(step2.lastSyncedText, "Hi! World");
    assert.strictEqual(replica.getText(), "Hi! World");

    const step3 = applyLocalTextEdit({
      replica,
      prevText: step2.lastSyncedText,
      nextText: "HiWorld",
      persistedSignature: step2.persistedSignature
    });
    assert.strictEqual(step3.lastSyncedText, "HiWorld");
    assert.strictEqual(replica.getText(), "HiWorld");

    const pending = replica.getPendingOutbound();
    assert.strictEqual(pending.length, 11); // 2 inserts + 7 inserts + 2 deletes
    assert.deepStrictEqual(
      pending.map((e) => e.seq),
      [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]
    );
  });

  test("E. autosave schedules and persists complete local edit despite transport send failure", async () => {
    const store = createMinimalDocStore();
    await store.seed("doc-resilient", "room-resilient");

    const replica = new ReplicaSession("site-autosave", {
      send() {
        throw new Error("Transport send failed");
      }
    });

    const autosave = new DocumentAutosaveController({
      docId: "doc-resilient",
      store,
      debounceMs: 25,
      captureState: () => ({
        title: "Untitled document",
        roomId: "room-resilient",
        snapshot: replica.exportSnapshot()
      })
    });

    const outcome = applyLocalTextEdit({
      replica,
      prevText: "",
      nextText: "Persisted safely",
      persistedSignature: ""
    });

    assert.strictEqual(outcome.shouldMarkDirty, true);
    assert.ok(outcome.deliveryError instanceof Error);
    autosave.markDirty({ content: true });
    assert.strictEqual(autosave.hasPendingChanges(), true);

    const flushResult = await autosave.flush();
    assert.strictEqual(flushResult.ok, true);
    assert.strictEqual(autosave.hasPendingChanges(), false);

    const reloaded = new ReplicaSession("reload-verifier");
    reloaded.importSnapshot(store.records.get("doc-resilient").snapshot);
    assert.strictEqual(reloaded.getText(), "Persisted safely");
    autosave.dispose();
  });

  test("F. genuine CRDT validation and invariant errors still throw explicitly", () => {
    const replica = new ReplicaSession("siteA", {
      send() {
        throw new Error("Should not hide CRDT errors");
      }
    });

    assert.throws(() => replica.insert(5, "X"), RangeError);
    assert.throws(() => replica.delete(0), RangeError);

    assert.throws(
      () =>
        applyLocalTextEdit({
          replica,
          prevText: "",
          nextText: /** @type {any} */ (42),
          persistedSignature: ""
        }),
      TypeError
    );

    replica.receive({
      opId: "ins:1:siteB",
      fromSiteId: "siteB",
      seq: 1,
      op: { type: "insert", id: { counter: 1, siteId: "siteB" }, originId: "ROOT", value: "A" }
    });
    assert.throws(
      () =>
        replica.receive({
          opId: "ins:1:siteB:conflict",
          fromSiteId: "siteB",
          seq: 2,
          op: { type: "insert", id: { counter: 1, siteId: "siteB" }, originId: "ROOT", value: "Z" }
        }),
      /CRDT Invariant Violation/
    );
  });
});
