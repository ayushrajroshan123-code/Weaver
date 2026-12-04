import { test, describe } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import {
  createSyncWebSocketServer,
  DEFAULT_MAX_BATCH_OPS,
  DEFAULT_MAX_BATCH_BYTES
} from "../server/ws-server.js";
import { createFileRoomStore } from "../server/room-store.js";

async function waitUntil(predicate, timeoutMs = 4000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function withTempDir(fn) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "weaver-batch-"));
  try {
    return await fn(dir);
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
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

async function joinRawClient(url, roomId, siteId) {
  const { ws, messages } = await openRawSocket(url);
  ws.send(JSON.stringify({ type: "join", roomId, siteId }));
  await waitUntil(() => messages.some((m) => m.type === "joined"));
  return { ws, messages };
}

function insertEnvs(replica, index, text) {
  const ops = replica.insert(index, text);
  return replica.getOutboundLog().slice(-ops.length);
}

describe("Stage 5 Step 2 — Client Outbound Batching, In-Flight & Ack State (A-J)", () => {
  test("A. envelopes are queued before first send and batched without losing causal order", () => {
    const observedDuringFirstSend = [];
    const transport = {
      requiresAck: true,
      maxBatchOps: 3,
      sendBatch(envelopes) {
        if (observedDuringFirstSend.length === 0) {
          observedDuringFirstSend.push({
            sentCount: envelopes.length,
            remainingPending: replica.getPendingOutbound().map((e) => e.seq),
            inFlightSeqs: replica.getInFlightOutbound().map((e) => e.seq),
            outboundTotal: replica.getOutboundLog().length
          });
        }
        return true;
      }
    };

    const replica = new ReplicaSession("siteA", null, { maxBatchOps: 3, maxInFlightBatches: 4 });
    replica.insert(0, "Hello");
    assert.strictEqual(replica.getPendingOutboundCount(), 5);
    assert.deepStrictEqual(
      replica.getPendingOutbound().map((e) => e.seq),
      [1, 2, 3, 4, 5]
    );
    assert.strictEqual(replica.getInFlightCount(), 0);

    replica.setTransport(transport);

    assert.strictEqual(observedDuringFirstSend.length, 1);
    assert.deepStrictEqual(observedDuringFirstSend[0], {
      sentCount: 3,
      remainingPending: [4, 5],
      inFlightSeqs: [1, 2, 3],
      outboundTotal: 5
    });
    assert.strictEqual(replica.getPendingOutboundCount(), 0);
    assert.strictEqual(replica.getInFlightCount(), 5);
  });

  test("B. multi-op inserts batch into bounded frames respecting maxBatchOps and maxBatchBytes", () => {
    const sentBatches = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 10,
      maxBatchBytes: 600,
      maxInFlightBatches: 10,
      sendBatch(envelopes) {
        sentBatches.push(envelopes);
        return true;
      }
    });

    replica.insert(0, "ABCDEFGHIJ");
    assert.ok(sentBatches.length > 1, "expected multiple byte-bounded batches");
    assert.ok(sentBatches.length < 10, "expected far fewer frames than individual op count");

    for (const batch of sentBatches) {
      assert.ok(batch.length <= 10);
      const wireBytes = Buffer.byteLength(
        JSON.stringify({ type: "operation_batch", envelopes: batch }),
        "utf8"
      );
      assert.ok(wireBytes <= 650, `expected wire frame near byte limit (got ${wireBytes} bytes)`);
    }

    assert.deepStrictEqual(
      sentBatches.flat().map((e) => e.seq),
      [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    );

    const opCappedBatches = [];
    const cappedReplica = new ReplicaSession("siteB", {
      requiresAck: true,
      maxBatchOps: 4,
      maxBatchBytes: 64 * 1024,
      maxInFlightBatches: 10,
      sendBatch(envelopes) {
        opCappedBatches.push(envelopes);
        return true;
      }
    });
    cappedReplica.insert(0, "123456789");
    assert.deepStrictEqual(
      opCappedBatches.map((b) => b.length),
      [4, 4, 1]
    );
  });

  test("C. failed batch send restores ops cleanly to pending queue in FIFO order", () => {
    let fail = true;
    const delivered = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 3,
      sendBatch(envelopes) {
        if (fail) {
          throw new Error("Socket write failed");
        }
        delivered.push(...envelopes);
        return true;
      }
    });

    replica.insert(0, "ABCD");
    assert.strictEqual(replica.getText(), "ABCD");
    assert.strictEqual(replica.getInFlightCount(), 0);
    assert.strictEqual(replica.getPendingOutboundCount(), 4);
    assert.deepStrictEqual(
      replica.getPendingOutbound().map((e) => e.seq),
      [1, 2, 3, 4]
    );
    assert.match(replica.getLastDeliveryError()?.message ?? "", /Socket write failed/);

    fail = false;
    const flush = replica.flushOutbound();
    assert.strictEqual(flush.error, null);
    assert.strictEqual(replica.getPendingOutboundCount(), 0);
    assert.strictEqual(replica.getInFlightCount(), 4);
    assert.deepStrictEqual(
      delivered.map((e) => e.seq),
      [1, 2, 3, 4]
    );
  });

  test("D. acknowledgeOperations clears exact matching opIds only", () => {
    const sentBatches = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 4,
      sendBatch(envelopes) {
        sentBatches.push(envelopes);
        return true;
      }
    });

    replica.insert(0, "ABCDE"); // batches: [1,2], [3,4], [5]
    assert.strictEqual(sentBatches.length, 3);
    assert.strictEqual(replica.getUnacknowledgedCount(), 5);

    const firstBatchIds = sentBatches[0].map((e) => e.opId);
    const ackedCount = replica.acknowledgeOperations(firstBatchIds, { durable: true });
    assert.strictEqual(ackedCount, 2);

    assert.strictEqual(replica.isOperationAcked(firstBatchIds[0]), true);
    assert.strictEqual(replica.isOperationAcked(firstBatchIds[1]), true);
    assert.strictEqual(replica.isOperationAcked(sentBatches[1][0].opId), false);
    assert.strictEqual(replica.getInFlightCount(), 3);
    assert.deepStrictEqual(
      replica.getInFlightOutbound().map((e) => e.seq),
      [3, 4, 5]
    );
    assert.strictEqual(replica.getInFlightBatches().length, 2);
  });

  test("E. ACK of batch 2 does NOT clear batch 1 or remaining pending operations", () => {
    const sentBatches = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 2,
      sendBatch(envelopes) {
        sentBatches.push(envelopes);
        return true;
      }
    });

    replica.insert(0, "ABCDEF"); // window=2 => batch1:[1,2], batch2:[3,4]; pending:[5,6]
    assert.strictEqual(sentBatches.length, 2);
    assert.strictEqual(replica.getInFlightCount(), 4);
    assert.strictEqual(replica.getPendingOutboundCount(), 2);

    const batch2Ids = sentBatches[1].map((e) => e.opId);
    replica.acknowledgeOperations(batch2Ids);

    assert.strictEqual(sentBatches.length, 3);
    const inFlightSeqs = replica.getInFlightOutbound().map((e) => e.seq);
    assert.ok(inFlightSeqs.includes(1) && inFlightSeqs.includes(2), "batch 1 must remain in-flight");
    assert.strictEqual(replica.isOperationAcked(sentBatches[0][0].opId), false);
    assert.strictEqual(replica.isOperationAcked(sentBatches[0][1].opId), false);
    assert.strictEqual(replica.isOperationAcked(batch2Ids[0]), true);
    assert.strictEqual(replica.isOperationAcked(batch2Ids[1]), true);
  });

  test("F. duplicate or unknown ACKs are idempotent and never corrupt active state", () => {
    const sentBatches = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 4,
      sendBatch(envelopes) {
        sentBatches.push(envelopes);
        return true;
      }
    });

    replica.insert(0, "ABCD");
    const batch1Ids = sentBatches[0].map((e) => e.opId);

    assert.strictEqual(replica.acknowledgeOperations(batch1Ids), 2);
    assert.strictEqual(replica.acknowledgeOperations(batch1Ids), 0);
    assert.strictEqual(replica.acknowledgeOperations(["non-existent-op-id"]), 0);
    assert.deepStrictEqual(
      replica.getInFlightOutbound().map((e) => e.seq),
      [3, 4]
    );
  });

  test("G. transport replacement retransmits unacked ops with original opId/seq without resending acked ops (and preserves legacy mid-send boundary)", () => {
    const firstSent = [];
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 4,
      sendBatch(envelopes) {
        firstSent.push(envelopes);
        return true;
      }
    });
    const originalEnvs = insertEnvs(replica, 0, "ABCDEF");
    assert.strictEqual(firstSent.length, 3);

    // Server ACKed batch 1 only
    replica.acknowledgeOperations(firstSent[0].map((e) => e.opId));

    const secondSent = [];
    replica.setTransport({
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 4,
      sendBatch(envelopes) {
        secondSent.push(envelopes);
        return true;
      }
    });

    const retransmitted = secondSent.flat();
    assert.deepStrictEqual(
      retransmitted.map((e) => ({ opId: e.opId, seq: e.seq })),
      originalEnvs.slice(2).map((e) => ({ opId: e.opId, seq: e.seq }))
    );

    // Step 1 follow-up: legacy synchronous mid-send failure followed by attaching healthy transport
    const legacyDelivered = [];
    let legacyCalls = 0;
    const legacyReplica = new ReplicaSession("siteLegacy", {
      send(env) {
        legacyCalls += 1;
        if (legacyCalls >= 3) {
          throw new Error("Socket dropped mid-burst");
        }
        legacyDelivered.push(env);
      }
    });
    legacyReplica.insert(0, "12345");

    assert.deepStrictEqual(
      legacyDelivered.map((e) => e.seq),
      [1, 2]
    );
    assert.deepStrictEqual(
      legacyReplica.getPendingOutbound().map((e) => e.seq),
      [3, 4, 5]
    );

    const healthySent = [];
    legacyReplica.setTransport({
      requiresAck: true,
      maxBatchOps: 10,
      sendBatch(envelopes) {
        healthySent.push(...envelopes);
        return true;
      }
    });

    assert.deepStrictEqual(
      healthySent.map((e) => e.seq),
      [3, 4, 5]
    );
  });

  test("H. null or unsynchronized transport never breaks local editing or mutates causal queue", () => {
    const replica = new ReplicaSession("siteA", null);
    replica.insert(0, "Local");
    replica.delete(4);
    replica.insert(4, " works!");

    assert.strictEqual(replica.getText(), "Loca works!");
    assert.strictEqual(replica.getPendingOutboundCount(), 13);
    assert.strictEqual(replica.getInFlightCount(), 0);
  });

  test("I. backpressure via bufferedAmount / canSend pauses flushing and drains when buffer clears", async () => {
    let bufferedAmount = 500_000;
    const sentWire = [];

    class MockBackpressureWs {
      static CONNECTING = 0;
      static OPEN = 1;
      static CLOSING = 2;
      static CLOSED = 3;

      constructor() {
        this.readyState = 0;
        this._listeners = new Map();
        setTimeout(() => {
          this.readyState = 1;
          this._emit("open", {});
        }, 5);
      }
      get bufferedAmount() {
        return bufferedAmount;
      }
      addEventListener(type, fn) {
        if (!this._listeners.has(type)) this._listeners.set(type, []);
        this._listeners.get(type).push(fn);
      }
      send(payload) {
        const msg = JSON.parse(payload);
        if (msg.type === "join") {
          setTimeout(() => {
            this._emit("message", {
              data: JSON.stringify({
                type: "joined",
                roomId: msg.roomId,
                siteId: msg.siteId,
                memberCount: 1
              })
            });
          }, 5);
        } else {
          sentWire.push(msg);
        }
      }
      close() {
        this.readyState = 3;
        this._emit("close", { code: 1000, reason: "closed" });
      }
      _emit(type, evt) {
        for (const fn of this._listeners.get(type) ?? []) fn(evt);
      }
    }

    const replica = new ReplicaSession("siteA");
    const transport = new WebSocketTransportAdapter({
      url: "ws://127.0.0.1:9999",
      roomId: "room-bp",
      replica,
      WebSocketImpl: MockBackpressureWs,
      maxBufferedBytes: 1024
    });

    await transport.connect();
    assert.strictEqual(transport.isBackpressured(), true);
    assert.strictEqual(transport.canSend(), false);

    replica.insert(0, "Buffered");
    assert.strictEqual(sentWire.length, 0, "must pause send while socket buffer exceeds watermark");
    assert.strictEqual(replica.getPendingOutboundCount(), 8);
    assert.strictEqual(replica.getInFlightCount(), 0);
    assert.strictEqual(replica.getLastDeliveryError(), null);

    bufferedAmount = 0;
    await waitUntil(() => sentWire.length === 1);
    assert.strictEqual(sentWire[0].type, "operation_batch");
    assert.strictEqual(sentWire[0].envelopes.length, 8);
    assert.strictEqual(replica.getPendingOutboundCount(), 0);
    assert.strictEqual(replica.getInFlightCount(), 8);

    await transport.close();
  });

  test("J. markOperationsRejected isolates permanent rejections without discarding valid pending ops", () => {
    const replica = new ReplicaSession("siteA", {
      requiresAck: true,
      maxBatchOps: 2,
      maxInFlightBatches: 1,
      sendBatch() {
        return true;
      }
    });

    const envs = insertEnvs(replica, 0, "ABCD"); // [1,2] in flight, [3,4] pending
    assert.strictEqual(replica.getInFlightCount(), 2);
    assert.strictEqual(replica.getPendingOutboundCount(), 2);

    const err = new Error("ROOM_CAPACITY_EXCEEDED");
    replica.markOperationsRejected([envs[0].opId, envs[1].opId], err);

    assert.strictEqual(replica.getRejectedOutbound().length, 2);
    assert.strictEqual(replica.getRejectedOutbound()[0].error, err);
    assert.strictEqual(replica.getInFlightCount(), 0);
    assert.strictEqual(replica.getPendingOutboundCount(), 2);
    assert.deepStrictEqual(
      replica.getPendingOutbound().map((e) => e.seq),
      [3, 4]
    );
    assert.strictEqual(replica.getLastDeliveryError(), err);
  });
});

describe("Stage 5 Step 2 — Server Atomic Batch Application & Durability (K-S)", () => {
  test("K. valid operation_batch applies atomically, relays once, and sends single operation_ack with opIds", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const envs = insertEnvs(sender, 0, "Atomic Batch!");

        const rawA = await joinRawClient(url, "room-k", "siteA");
        const rawB = await joinRawClient(url, "room-k", "siteB");

        try {
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-k",
              envelopes: envs
            })
          );

          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));

          const ack = rawA.messages.find((m) => m.type === "operation_ack");
          assert.deepStrictEqual(ack.opIds, envs.map((o) => o.opId));
          assert.strictEqual(ack.durable, true);

          const relay = rawB.messages.find((m) => m.type === "operation_batch");
          assert.strictEqual(relay.envelopes.length, envs.length);
          assert.strictEqual(
            rawA.messages.some((m) => m.type === "operation_batch"),
            false,
            "origin sender must not receive its own batch relay"
          );

          const saved = await store.loadRoom("room-k");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "Atomic Batch!");
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("L. 50-op batch triggers exactly one roomStore.saveRoom call", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const envs = insertEnvs(sender, 0, "X".repeat(50));
        const rawA = await joinRawClient(url, "room-l", "siteA");

        try {
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-l",
              envelopes: envs
            })
          );

          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          assert.strictEqual(saveCount, 1);

          const saved = await innerStore.loadRoom("room-l");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "X".repeat(50));
        } finally {
          rawA.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("M. rejects empty, oversized op-count, and oversized byte-count operation_batch payloads cleanly", async () => {
    const server = createSyncWebSocketServer({
      port: 0,
      maxBatchOps: 3,
      maxBatchBytes: 900,
      maxMessageBytes: 64 * 1024
    });
    const { url } = await server.start();

    try {
      const rawA = await joinRawClient(url, "room-m", "siteA");
      const sender = new ReplicaSession("siteA");
      const envs = insertEnvs(sender, 0, "12345");

      try {
        rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-m", envelopes: [] }));
        await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_BATCH"));

        rawA.messages.length = 0;
        rawA.ws.send(
          JSON.stringify({ type: "operation_batch", roomId: "room-m", envelopes: envs.slice(0, 4) })
        );
        await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_BATCH"));

        const largeEnvs = [
          { ...envs[0], op: { ...envs[0].op, value: "A".repeat(600) } },
          { ...envs[1], op: { ...envs[1].op, value: "B".repeat(600) } }
        ];
        rawA.messages.length = 0;
        rawA.ws.send(
          JSON.stringify({ type: "operation_batch", roomId: "room-m", envelopes: largeEnvs })
        );
        await waitUntil(() => rawA.messages.some((m) => m.code === "PAYLOAD_TOO_LARGE"));
      } finally {
        rawA.ws.close();
      }
    } finally {
      await server.close();
    }
  });

  test("N. invalid operation in middle of batch rejects entire batch atomically without partial state or persistence", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const initial = insertEnvs(sender, 0, "OK");
        const nextEnvs = insertEnvs(sender, 2, "12345");
        const poisonedBatch = nextEnvs.map((env, idx) =>
          idx === 2
            ? {
                ...env,
                op: {
                  ...env.op,
                  id: { siteId: "siteA", counter: 9999 },
                  originId: "9999:siteA"
                }
              }
            : env
        );

        const rawA = await joinRawClient(url, "room-n", "siteA");
        const rawB = await joinRawClient(url, "room-n", "siteB");

        try {
          rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-n", envelopes: initial }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));

          const baselineSaves = saveCount;
          rawA.messages.length = 0;
          rawB.messages.length = 0;

          rawA.ws.send(
            JSON.stringify({ type: "operation_batch", roomId: "room-n", envelopes: poisonedBatch })
          );

          await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_OPERATION"));
          await new Promise((r) => setTimeout(r, 80));

          assert.strictEqual(saveCount, baselineSaves, "rejected batch must not persist partial state");
          assert.strictEqual(rawA.messages.some((m) => m.type === "operation_ack"), false);
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);

          const saved = await innerStore.loadRoom("room-n");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "OK");
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("O. batch exceeding maxRoomNodes rejects atomically with ROOM_CAPACITY_EXCEEDED", async () => {
    const server = createSyncWebSocketServer({ port: 0, maxRoomNodes: 6 });
    const { url } = await server.start();

    try {
      const sender = new ReplicaSession("siteA");
      const firstTwo = insertEnvs(sender, 0, "Hi");
      const overflowBatch = insertEnvs(sender, 2, "12345");

      const rawA = await joinRawClient(url, "room-o", "siteA");
      const rawB = await joinRawClient(url, "room-o", "siteB");

      try {
        rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-o", envelopes: firstTwo }));
        await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));

        rawA.messages.length = 0;
        rawB.messages.length = 0;

        rawA.ws.send(
          JSON.stringify({ type: "operation_batch", roomId: "room-o", envelopes: overflowBatch })
        );
        await waitUntil(() => rawA.messages.some((m) => m.code === "ROOM_CAPACITY_EXCEEDED"));
        await new Promise((r) => setTimeout(r, 60));

        assert.strictEqual(rawA.messages.some((m) => m.type === "operation_ack"), false);
        assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);
      } finally {
        rawA.ws.close();
        rawB.ws.close();
      }
    } finally {
      await server.close();
    }
  });

  test("P. saveRoom persistence failure leaves live room and disk state unchanged with no ack or relay", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let failSave = false;
      const flakyStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          if (failSave) {
            throw new Error("Simulated disk full");
          }
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: flakyStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const envs1 = insertEnvs(sender, 0, "Safe");
        const envs2 = insertEnvs(sender, 4, "LostOnFail");

        const rawA = await joinRawClient(url, "room-p", "siteA");
        const rawB = await joinRawClient(url, "room-p", "siteB");

        try {
          rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-p", envelopes: envs1 }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));

          failSave = true;
          rawA.messages.length = 0;
          rawB.messages.length = 0;

          rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-p", envelopes: envs2 }));
          await waitUntil(() => rawA.messages.some((m) => m.code === "PERSISTENCE_FAILED"));
          await new Promise((r) => setTimeout(r, 60));

          assert.strictEqual(rawA.messages.some((m) => m.type === "operation_ack"), false);
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);

          const c = new ReplicaSession("siteC");
          const tC = new WebSocketTransportAdapter({ url, roomId: "room-p", replica: c });
          await tC.connect();
          assert.strictEqual(c.getText(), "Safe");
          await tC.close();
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("Q. memory-only server (roomStore: null) accepts operation_batch with durable: false", async () => {
    const server = createSyncWebSocketServer({ port: 0, roomStore: null });
    const { url } = await server.start();

    try {
      const sender = new ReplicaSession("siteA");
      const envs = insertEnvs(sender, 0, "MemoryOnly");
      const rawA = await joinRawClient(url, "room-q", "siteA");
      const rawB = await joinRawClient(url, "room-q", "siteB");

      try {
        rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-q", envelopes: envs }));
        await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
        await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));

        const ack = rawA.messages.find((m) => m.type === "operation_ack");
        assert.strictEqual(ack.durable, false);
        assert.deepStrictEqual(ack.opIds, envs.map((o) => o.opId));
      } finally {
        rawA.ws.close();
        rawB.ws.close();
      }
    } finally {
      await server.close();
    }
  });

  test("R. duplicate retry and overlapping partial-retry batches deduplicate cleanly without extra saves or duplicates", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const envs1 = insertEnvs(sender, 0, "Hi");
        const envs2 = insertEnvs(sender, 2, "!");

        const rawA = await joinRawClient(url, "room-r", "siteA");
        const rawB = await joinRawClient(url, "room-r", "siteB");

        try {
          rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-r", envelopes: envs1 }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));
          assert.strictEqual(saveCount, 1);

          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(JSON.stringify({ type: "operation_batch", roomId: "room-r", envelopes: envs1 }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await new Promise((r) => setTimeout(r, 50));

          const dupAck = rawA.messages.find((m) => m.type === "operation_ack");
          assert.deepStrictEqual(dupAck.opIds, envs1.map((o) => o.opId));
          assert.strictEqual(saveCount, 1, "pure duplicate batch must not call saveRoom again");
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);

          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r",
              envelopes: [...envs1, ...envs2]
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));

          assert.strictEqual(saveCount, 2);
          const mixedAck = rawA.messages.find((m) => m.type === "operation_ack");
          assert.deepStrictEqual(mixedAck.opIds, [...envs1, ...envs2].map((o) => o.opId));

          const mixedRelay = rawB.messages.find((m) => m.type === "operation_batch");
          assert.deepStrictEqual(
            mixedRelay.envelopes.map((e) => e.opId),
            envs2.map((o) => o.opId)
          );
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("S. legacy single-operation wire messages remain backward compatible alongside operation_batch", async () => {
    const server = createSyncWebSocketServer({ port: 0, roomStore: null });
    const { url } = await server.start();

    try {
      const sender = new ReplicaSession("siteA");
      const [singleEnv] = insertEnvs(sender, 0, "Z");
      const rawA = await joinRawClient(url, "room-s", "siteA");
      const rawB = await joinRawClient(url, "room-s", "siteB");

      try {
        rawA.ws.send(
          JSON.stringify({ type: "operation", roomId: "room-s", envelope: singleEnv })
        );

        await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
        await waitUntil(() => rawB.messages.some((m) => m.type === "operation"));

        const ack = rawA.messages.find((m) => m.type === "operation_ack");
        assert.strictEqual(ack.opId, singleEnv.opId);
        assert.deepStrictEqual(ack.opIds, [singleEnv.opId]);
        assert.strictEqual(ack.durable, false);
      } finally {
        rawA.ws.close();
        rawB.ws.close();
      }
    } finally {
      await server.close();
    }
  });
});

describe("Stage 5 Step 2 — End-to-End Integration Under Realistic Load & Failures (T-Y)", () => {
  test("T. 2,500-character paste converges across two live WebSocket peers under strict rate limit without hitting limit", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: store,
        rateLimitMaxMessages: 60
      });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-paste", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-paste", replica: b });

        await tA.connect();
        await tB.connect();

        try {
          const hugeText = Array.from(
            { length: 250 },
            (_, i) => `[Line-${String(i).padStart(3, "0")}]`
          )
            .join("")
            .slice(0, 2500);
          assert.strictEqual(hugeText.length, 2500);

          a.insert(0, hugeText);

          await waitUntil(() => b.getText() === hugeText && a.getUnacknowledgedCount() === 0, 5000);
          assert.strictEqual(a.getText(), hugeText);
          assert.strictEqual(b.getText(), hugeText);
          assert.strictEqual(a.getPendingOutboundCount(), 0);
          assert.strictEqual(a.getInFlightCount(), 0);
          assert.strictEqual(tA.maxBatchOps, DEFAULT_MAX_BATCH_OPS);
          assert.strictEqual(tA.maxBatchBytes, DEFAULT_MAX_BATCH_BYTES);
        } finally {
          await tA.close();
          await tB.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("U. 2,500-character bulk deletion converges cleanly across live WebSocket peers", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: store,
        rateLimitMaxMessages: 100
      });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-del", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-del", replica: b });

        await tA.connect();
        await tB.connect();

        try {
          const text = "A".repeat(2500);
          a.insert(0, text);
          await waitUntil(() => b.getText().length === 2500 && a.getUnacknowledgedCount() === 0, 5000);

          for (let i = 0; i < 2500; i += 1) {
            b.delete(0);
          }

          await waitUntil(() => a.getText() === "" && b.getUnacknowledgedCount() === 0, 5000);
          assert.strictEqual(a.getText(), "");
          assert.strictEqual(b.getText(), "");
        } finally {
          await tA.close();
          await tB.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("V. concurrent multi-client batched pastes converge identically across both clients and persisted snapshot", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tA = new WebSocketTransportAdapter({ url, roomId: "room-conc", replica: a });
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-conc", replica: b });

        await tA.connect();
        await tB.connect();

        try {
          a.insert(0, "ALPHA-".repeat(60));
          b.insert(0, "BETA-".repeat(60));

          await waitUntil(
            () =>
              a.getUnacknowledgedCount() === 0 &&
              b.getUnacknowledgedCount() === 0 &&
              a.getText().length === 660 &&
              b.getText().length === 660,
            5000
          );

          assert.strictEqual(a.getText(), b.getText());
          const saved = await store.loadRoom("room-conc");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), a.getText());
        } finally {
          await tA.close();
          await tB.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("W. server restart and late join after batched edits preserves complete document state", async () => {
    await withTempDir(async (dir) => {
      const store1 = createFileRoomStore({ dir });
      const server1 = createSyncWebSocketServer({ port: 0, roomStore: store1 });
      const { url: url1 } = await server1.start();

      const text = "Paragraph-".repeat(40);
      try {
        const a = new ReplicaSession("siteA");
        const tA = new WebSocketTransportAdapter({ url: url1, roomId: "room-restart", replica: a });
        await tA.connect();
        a.insert(0, text);
        await waitUntil(() => a.getUnacknowledgedCount() === 0);
        await tA.close();
      } finally {
        await server1.close();
      }

      const store2 = createFileRoomStore({ dir });
      const server2 = createSyncWebSocketServer({ port: 0, roomStore: store2 });
      const { url: url2 } = await server2.start();
      try {
        const late = new ReplicaSession("siteLate");
        const tLate = new WebSocketTransportAdapter({
          url: url2,
          roomId: "room-restart",
          replica: late
        });
        await tLate.connect();
        await waitUntil(() => tLate.getSyncState() === "synchronized");
        assert.strictEqual(late.getText(), text);
        await tLate.close();
      } finally {
        await server2.close();
      }
    });
  });

  test("X. socket drop before ACK followed by reconnect retransmits unacked ops without duplicating text", async () => {
    await withTempDir(async (dir) => {
      const store = createFileRoomStore({ dir });
      const server = createSyncWebSocketServer({ port: 0, roomStore: store });
      const { url } = await server.start();

      try {
        const a = new ReplicaSession("siteA");
        const b = new ReplicaSession("siteB");
        const tB = new WebSocketTransportAdapter({ url, roomId: "room-retry", replica: b });
        await tB.connect();

        // Capture batches on a replica without ever feeding ACKs back to `a`
        const sentBatches = [];
        a.setTransport({
          requiresAck: true,
          maxBatchOps: 6,
          sendBatch(envelopes) {
            sentBatches.push(envelopes);
            return true;
          }
        });
        a.insert(0, "Hello Reliable Retry!");
        assert.strictEqual(a.getInFlightCount(), 21);

        // Deliver batch 1 (6 chars: "Hello ") to server + B, then drop socket before ACKs reach A
        const rawA = await joinRawClient(url, "room-retry", "siteA");
        rawA.ws.send(
          JSON.stringify({
            type: "operation_batch",
            roomId: "room-retry",
            envelopes: sentBatches[0]
          })
        );
        await waitUntil(() => b.getText() === "Hello ");
        rawA.ws.close();
        await new Promise((r) => setTimeout(r, 40));

        // A still believes all 21 ops are unacknowledged; on reconnect A reconciles with B's snapshot:
        // batch 1 (6 ops) is already present on server/B and skipped; remaining 15 ops are sent & acked.
        const ackedOnReconnect = [];
        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-retry",
          replica: a,
          onOperationAck(ack) {
            ackedOnReconnect.push(ack.opId);
          }
        });
        await tA.connect();

        await waitUntil(() => a.getUnacknowledgedCount() === 0 && b.getText() === "Hello Reliable Retry!", 4000);
        assert.strictEqual(ackedOnReconnect.length, 21 - sentBatches[0].length);
        assert.strictEqual(a.getText(), "Hello Reliable Retry!");
        assert.strictEqual(b.getText(), "Hello Reliable Retry!");

        await tA.close();
        await tB.close();
      } finally {
        await server.close();
      }
    });
  });

  test("Y. room isolation prevents operation_batch messages from leaking across rooms", async () => {
    const server = createSyncWebSocketServer({ port: 0, roomStore: null });
    const { url } = await server.start();

    try {
      const r1 = new ReplicaSession("site1");
      const r2 = new ReplicaSession("site2");
      const r3 = new ReplicaSession("site3");
      const t1 = new WebSocketTransportAdapter({ url, roomId: "room-alpha", replica: r1 });
      const t2 = new WebSocketTransportAdapter({ url, roomId: "room-beta", replica: r2 });
      const t3 = new WebSocketTransportAdapter({ url, roomId: "room-alpha", replica: r3 });

      await Promise.all([t1.connect(), t2.connect(), t3.connect()]);

      try {
        r1.insert(0, "Only Alpha");
        await waitUntil(() => r3.getText() === "Only Alpha" && r1.getUnacknowledgedCount() === 0);
        await new Promise((res) => setTimeout(res, 60));

        assert.strictEqual(r2.getText(), "");
        assert.strictEqual(r3.getText(), "Only Alpha");
      } finally {
        await Promise.all([t1.close(), t2.close(), t3.close()]);
      }
    } finally {
      await server.close();
    }
  });
});

describe("Stage 5 Step 2 Repair — Operation Identity Integrity, Callbacks & Permanent Rejection", () => {
  test("R1. client per-op ack callback fires once per known opId and ignores unknown opIds", async () => {
    const server = createSyncWebSocketServer({ port: 0, roomStore: null });
    const { url } = await server.start();

    try {
      const a = new ReplicaSession("siteA");
      const unsynced = new ReplicaSession("siteUnsynced");
      const unsyncedAdapter = new WebSocketTransportAdapter({
        url,
        roomId: "room-r1-unsync",
        replica: unsynced
      });
      unsynced.insert(0, "XY");
      assert.match(unsynced.getLastDeliveryError()?.message ?? "", /not synchronized/);
      assert.strictEqual(unsynced.getPendingOutboundCount(), 2);
      void unsyncedAdapter;

      const ackCallbacks = [];
      const tA = new WebSocketTransportAdapter({
        url,
        roomId: "room-r1",
        replica: a,
        onOperationAck(ack) {
          ackCallbacks.push(ack);
        }
      });
      await tA.connect();

      try {
        a.insert(0, "Batch");
        await waitUntil(() => ackCallbacks.length === 5 && a.getUnacknowledgedCount() === 0);
        const expectedIds = a.getOutboundLog().map((e) => e.opId);
        assert.deepStrictEqual(
          ackCallbacks.map((entry) => entry.opId),
          expectedIds
        );
        for (const entry of ackCallbacks) {
          assert.strictEqual(entry.roomId, "room-r1");
          assert.strictEqual(entry.durable, false);
        }

        // Unknown opIds never mark acknowledged or emit spurious callbacks
        assert.strictEqual(a.acknowledgeOperations(["ghost-op-1", "ghost-op-2"]), 0);
        assert.strictEqual(a.isOperationAcked("ghost-op-1"), false);
        assert.strictEqual(ackCallbacks.length, 5);
      } finally {
        await tA.close();
      }
    } finally {
      await server.close();
    }
  });

  test("R2. server enforces canonical operation identity across batch value, originId, seq, and sender reuse", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const senderA = new ReplicaSession("siteA");
        const initialEnvs = insertEnvs(senderA, 0, "AB"); // opIds for 'A' and 'B'

        const rawA = await joinRawClient(url, "room-r2", "siteA");
        const rawB = await joinRawClient(url, "room-r2", "siteB");

        try {
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r2",
              envelopes: initialEnvs
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));
          assert.strictEqual(saveCount, 1);

          const [firstEnv, secondEnv] = initialEnvs;

          // Case 1: Altered value under existing opId (even with a distinct op.id so RGA would have accepted!)
          const alteredValue = {
            ...firstEnv,
            op: { type: "insert", id: { counter: 50, siteId: "siteA" }, originId: "ROOT", value: "Z" }
          };
          // Case 2: Altered originId under existing opId
          const alteredOrigin = {
            ...secondEnv,
            op: { type: "insert", id: { counter: 51, siteId: "siteA" }, originId: firstEnv.op.originId, value: "B" }
          };
          // Case 3: Altered seq under existing opId
          const alteredSeq = { ...firstEnv, seq: 999 };

          for (const tampered of [alteredValue, alteredOrigin, alteredSeq]) {
            rawA.messages.length = 0;
            rawB.messages.length = 0;
            const beforeSaves = saveCount;

            rawA.ws.send(
              JSON.stringify({
                type: "operation_batch",
                roomId: "room-r2",
                envelopes: [tampered]
              })
            );

            await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_OPERATION"));
            await new Promise((r) => setTimeout(r, 50));

            assert.strictEqual(saveCount, beforeSaves);
            assert.strictEqual(rawA.messages.some((m) => m.type === "operation_ack"), false);
            assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);
          }

          // Case 4: Another connected site (siteB) attempting to reuse siteA's accepted opId with fromSiteId: "siteB"
          rawB.messages.length = 0;
          rawA.messages.length = 0;
          const reusedFromSiteB = {
            opId: firstEnv.opId,
            fromSiteId: "siteB",
            seq: 1,
            op: { type: "insert", id: { counter: 1, siteId: "siteB" }, originId: "ROOT", value: "A" }
          };
          rawB.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r2",
              envelopes: [reusedFromSiteB]
            })
          );
          await waitUntil(() => rawB.messages.some((m) => m.code === "INVALID_OPERATION"));
          await new Promise((r) => setTimeout(r, 50));
          assert.strictEqual(saveCount, 1);
          assert.strictEqual(rawA.messages.some((m) => m.type === "operation_batch"), false);

          // Verify live room and persisted disk snapshot remain strictly "AB"
          const saved = await innerStore.loadRoom("room-r2");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "AB");
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("R3. same-batch duplicate opIds and mixed valid/tampered batches enforce atomic identity checks", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const first = insertEnvs(sender, 0, "X");
        const second = insertEnvs(sender, 1, "Y");

        const rawA = await joinRawClient(url, "room-r3", "siteA");
        const rawB = await joinRawClient(url, "room-r3", "siteB");

        try {
          // 1. Conflicting duplicate opId inside one batch (valid first[0], followed by altered first[0]) rejects whole batch atomically!
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r3",
              envelopes: [
                first[0],
                {
                  ...first[0],
                  seq: first[0].seq + 10,
                  op: { type: "insert", id: { counter: 20, siteId: "siteA" }, originId: "ROOT", value: "Q" }
                }
              ]
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_OPERATION"));
          await new Promise((r) => setTimeout(r, 50));
          assert.strictEqual(saveCount, 0);
          assert.strictEqual(rawA.messages.some((m) => m.type === "operation_ack"), false);
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);

          // 2. Identical duplicate opId inside a single batch applies once, saves once, relays once
          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r3",
              envelopes: [first[0], first[0]]
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));
          assert.strictEqual(saveCount, 1);
          assert.strictEqual(rawB.messages.find((m) => m.type === "operation_batch").envelopes.length, 1);

          // 3. Mixed batch with identical accepted + tampered opId rejects whole batch atomically
          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r3",
              envelopes: [
                second[0], // genuinely new valid op
                { ...first[0], seq: 777 } // tampered existing op
              ]
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_OPERATION"));
          await new Promise((r) => setTimeout(r, 50));
          assert.strictEqual(saveCount, 1, "rejected mixed batch must roll back new op cleanly");
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation_batch"), false);

          // 4. Valid mixed batch (identical accepted first[0] + new second[0]) acks both and relays only second[0]
          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(
            JSON.stringify({
              type: "operation_batch",
              roomId: "room-r3",
              envelopes: [first[0], second[0]]
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation_batch"));
          assert.strictEqual(saveCount, 2);
          assert.deepStrictEqual(
            rawA.messages.find((m) => m.type === "operation_ack").opIds,
            [first[0].opId, second[0].opId]
          );
          assert.deepStrictEqual(
            rawB.messages.find((m) => m.type === "operation_batch").envelopes.map((e) => e.opId),
            [second[0].opId]
          );

          const saved = await innerStore.loadRoom("room-r3");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "XY");
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("R4. legacy single-operation path enforces identical dedup and rejects tampered identity reuse", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let saveCount = 0;
      const countingStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          saveCount += 1;
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({ port: 0, roomStore: countingStore });
      const { url } = await server.start();

      try {
        const sender = new ReplicaSession("siteA");
        const [env] = insertEnvs(sender, 0, "L");

        const rawA = await joinRawClient(url, "room-r4", "siteA");
        const rawB = await joinRawClient(url, "room-r4", "siteB");

        try {
          // Initial legacy op
          rawA.ws.send(JSON.stringify({ type: "operation", roomId: "room-r4", envelope: env }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await waitUntil(() => rawB.messages.some((m) => m.type === "operation"));
          assert.strictEqual(saveCount, 1);

          // Identical duplicate legacy op => ack without redundant save or peer relay
          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(JSON.stringify({ type: "operation", roomId: "room-r4", envelope: env }));
          await waitUntil(() => rawA.messages.some((m) => m.type === "operation_ack"));
          await new Promise((r) => setTimeout(r, 50));
          assert.strictEqual(saveCount, 1);
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation"), false);

          // Tampered value/seq legacy op under same opId => rejected
          rawA.messages.length = 0;
          rawB.messages.length = 0;
          rawA.ws.send(
            JSON.stringify({
              type: "operation",
              roomId: "room-r4",
              envelope: {
                ...env,
                seq: 42,
                op: { type: "insert", id: { counter: 42, siteId: "siteA" }, originId: "ROOT", value: "M" }
              }
            })
          );
          await waitUntil(() => rawA.messages.some((m) => m.code === "INVALID_OPERATION"));
          await new Promise((r) => setTimeout(r, 50));
          assert.strictEqual(saveCount, 1);
          assert.strictEqual(rawB.messages.some((m) => m.type === "operation"), false);

          const saved = await innerStore.loadRoom("room-r4");
          const check = new ReplicaSession("check");
          check.importSnapshot(saved.snapshot);
          assert.strictEqual(check.getText(), "L");
        } finally {
          rawA.ws.close();
          rawB.ws.close();
        }
      } finally {
        await server.close();
      }
    });
  });

  test("R5. PAYLOAD_TOO_LARGE and INVALID_BATCH permanently reject affected opIds while transient errors requeue safely", async () => {
    await withTempDir(async (dir) => {
      const innerStore = createFileRoomStore({ dir });
      let failSave = false;
      const flakyStore = {
        async loadRoom(roomId) {
          return innerStore.loadRoom(roomId);
        },
        async saveRoom(roomId, snapshot) {
          if (failSave) {
            throw new Error("Transient store outage");
          }
          return innerStore.saveRoom(roomId, snapshot);
        }
      };

      const server = createSyncWebSocketServer({
        port: 0,
        roomStore: flakyStore,
        maxBatchOps: 3,
        maxBatchBytes: 1200,
        maxMessageBytes: 64 * 1024
      });
      const { url } = await server.start();

      try {
        // 1. Server PAYLOAD_TOO_LARGE (>1200B frame) removes batch from retry queue cleanly
        const a = new ReplicaSession("siteA", null, { maxBatchOps: 100, maxBatchBytes: 64 * 1024 });
        const errorsA = [];
        const tA = new WebSocketTransportAdapter({
          url,
          roomId: "room-r5",
          replica: a,
          maxBatchOps: 100,
          maxBatchBytes: 64 * 1024,
          onError: (err) => errorsA.push(err)
        });
        await tA.connect();

        a.insert(0, "TOO_LARGE_FOR_SERVER"); // ~3KB > maxBatchBytes (1200B)
        await waitUntil(() => errorsA.some((e) => e.code === "PAYLOAD_TOO_LARGE"));
        assert.strictEqual(a.getInFlightCount(), 0);
        assert.strictEqual(a.getPendingOutboundCount(), 0);
        assert.strictEqual(a.getRejectedOutbound().length, 20);
        await tA.close();

        // 2. Server INVALID_BATCH (4 ops > maxBatchOps 3, while ~600B < maxBatchBytes 1200B) also rejects permanently
        const b = new ReplicaSession("siteB", null, { maxBatchOps: 10, maxBatchBytes: 64 * 1024 });
        const errorsB = [];
        const tB = new WebSocketTransportAdapter({
          url,
          roomId: "room-r5b",
          replica: b,
          maxBatchOps: 10,
          maxBatchBytes: 64 * 1024,
          onError: (err) => errorsB.push(err)
        });
        await tB.connect();
        b.insert(0, "ABCD");
        await waitUntil(() => errorsB.some((e) => e.code === "INVALID_BATCH"));
        assert.strictEqual(b.getInFlightCount(), 0);
        assert.strictEqual(b.getPendingOutboundCount(), 0);
        assert.strictEqual(b.getRejectedOutbound().length, 4);
        await tB.close();

        // 3. Transient PERSISTENCE_FAILED requeues in-flight ops instead of marking them permanently rejected
        const c = new ReplicaSession("siteC", null, { maxBatchOps: 3, maxBatchBytes: 1200 });
        const errorsC = [];
        const tC = new WebSocketTransportAdapter({
          url,
          roomId: "room-r5c",
          replica: c,
          maxBatchOps: 3,
          maxBatchBytes: 1200,
          onError: (err) => errorsC.push(err)
        });
        await tC.connect();
        failSave = true;
        c.insert(0, "Ret");
        await waitUntil(() => errorsC.some((e) => e.code === "PERSISTENCE_FAILED"));
        assert.strictEqual(c.getRejectedOutbound().length, 0);
        assert.strictEqual(c.getInFlightCount(), 0);
        assert.strictEqual(c.getPendingOutboundCount(), 3);
        await tC.close();
      } finally {
        await server.close();
      }
    });
  });
});
