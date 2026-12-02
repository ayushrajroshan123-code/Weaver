import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { DeterministicNetwork } from "../replication/network-simulator.js";

// ============================================================================
// Operation Capture (4 Tests)
// ============================================================================
describe("Replication: Operation Capture", () => {
  test("1. single-character local insertion captures the correct envelope", () => {
    const replica = new ReplicaSession("siteA");
    const ops = replica.insert(0, "H");

    assert.strictEqual(ops.length, 1);
    assert.deepStrictEqual(ops[0], {
      type: "insert",
      id: { counter: 1, siteId: "siteA" },
      originId: "ROOT",
      value: "H"
    });

    const log = replica.getOutboundLog();
    assert.strictEqual(log.length, 1);
    assert.deepStrictEqual(log[0], {
      opId: "ins:1:siteA",
      fromSiteId: "siteA",
      seq: 1,
      op: {
        type: "insert",
        id: { counter: 1, siteId: "siteA" },
        originId: "ROOT",
        value: "H"
      }
    });
  });

  test("2. multi-character local insertion captures a causal chain with sequential seq numbers", () => {
    const replica = new ReplicaSession("siteA");
    const ops = replica.insert(0, "Hi!");

    assert.strictEqual(ops.length, 3);
    const log = replica.getOutboundLog();
    assert.strictEqual(log.length, 3);

    assert.deepStrictEqual(log.map((e) => e.seq), [1, 2, 3]);
    assert.deepStrictEqual(log.map((e) => e.opId), ["ins:1:siteA", "ins:2:siteA", "ins:3:siteA"]);
    assert.deepStrictEqual(log.map((e) => e.op.originId), ["ROOT", "1:siteA", "2:siteA"]);
    assert.deepStrictEqual(log.map((e) => e.op.value), ["H", "i", "!"]);
  });

  test("3. local deletion captures the correct target ID and delete envelope", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "AB");
    const delOp = replica.delete(1);

    assert.deepStrictEqual(delOp, { type: "delete", targetId: "2:siteA" });

    const log = replica.getOutboundLog();
    assert.strictEqual(log.length, 3);
    assert.deepStrictEqual(log[2], {
      opId: "del:siteA:3:2:siteA",
      fromSiteId: "siteA",
      seq: 3,
      op: {
        type: "delete",
        targetId: "2:siteA"
      }
    });
  });

  test("4. empty insertions generate no unnecessary envelopes", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    const ops = a.insert(0, "");
    assert.deepStrictEqual(ops, []);
    assert.deepStrictEqual(a.getOutboundLog(), []);
    assert.strictEqual(network.getPendingDeliveries().length, 0);
    assert.strictEqual(a.getCounter(), 0);
  });
});

// ============================================================================
// Two-Replica Replication (6 Tests)
// ============================================================================
describe("Replication: Two-Replica Synchronization", () => {
  test("5. FIFO delivery synchronizes two replicas", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "Hello");
    assert.strictEqual(a.getText(), "Hello");
    assert.strictEqual(b.getText(), "");
    assert.strictEqual(network.getPendingDeliveries().length, 5);

    network.deliverAllInOrder();

    assert.strictEqual(b.getText(), "Hello");
    assert.deepStrictEqual(b.getVisibleNodes(), a.getVisibleNodes());
    assert.deepStrictEqual(b.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
  });

  test("6. replica can edit after receiving synchronized content and synchronize back", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "Hello");
    network.deliverAllInOrder();

    // B edits synchronized content
    b.insert(5, " World");
    b.delete(0); // delete 'H'
    assert.strictEqual(b.getText(), "ello World");

    network.deliverAllInOrder();

    assert.strictEqual(a.getText(), "ello World");
    assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
    assert.strictEqual(a.getCounter(), b.getCounter());
  });

  test("7. concurrent insertion at the same index converges under swapped delivery order", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "A");
    b.insert(0, "B");

    // Queue has: [0: A->B, 1: B->A]
    const pending = network.getPendingDeliveries();
    assert.strictEqual(pending.length, 2);

    // Deliver B->A first, then A->B
    network.deliverAt(1);
    network.deliverAt(0);

    assert.strictEqual(a.getText(), "BA");
    assert.strictEqual(b.getText(), "BA");
    assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
  });

  test("8. reverse delivery of a multi-character insertion chain eventually converges", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "SYNC");
    // Deliver C, N, Y, S in reverse order
    network.deliverAt(3);
    assert.strictEqual(b.getText(), "");
    assert.strictEqual(b.getPendingCount().operations, 1);

    network.deliverAt(2);
    assert.strictEqual(b.getPendingCount().operations, 2);

    network.deliverAt(1);
    assert.strictEqual(b.getPendingCount().operations, 3);

    network.deliverAt(0);
    assert.strictEqual(b.getText(), "SYNC");
    assert.deepStrictEqual(b.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    assert.deepStrictEqual(b.getVisibleNodes(), a.getVisibleNodes());
  });

  test("9. delete-before-insert delivery resolves correctly", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "X");
    a.delete(0);
    assert.strictEqual(a.getText(), "");

    // Deliver delete before insert via reverse drain
    network.deliverAllReverse();

    assert.strictEqual(b.getText(), "");
    assert.strictEqual(b.getNode("1:siteA").deleted, true);
    assert.deepStrictEqual(b.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
  });

  test("10. duplicate delivery of inserts and deletes does not change document state incorrectly", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "AB");
    a.delete(0); // delete 'A'

    const pending = network.getPendingDeliveries();
    const insADeliveryId = pending[0].deliveryId;
    const delADeliveryId = pending[2].deliveryId;

    network.deliverAllInOrder();
    assert.strictEqual(b.getText(), "B");
    const snapshotBefore = b.getVisibleNodes();
    const counterBefore = b.getCounter();

    // Duplicate both insert and delete deliveries and flush
    network.duplicate(insADeliveryId);
    network.duplicate(delADeliveryId);
    network.deliverAllInOrder();

    assert.strictEqual(b.getText(), "B");
    assert.deepStrictEqual(b.getVisibleNodes(), snapshotBefore);
    assert.strictEqual(b.getCounter(), counterBefore);
  });
});

// ============================================================================
// Three-Replica Replication (2 Tests)
// ============================================================================
describe("Replication: Three-Replica Convergence", () => {
  test("11. three replicas concurrently edit and converge after exchanging operations", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const c = new ReplicaSession("siteC");
    network.register(a);
    network.register(b);
    network.register(c);

    // Base state synchronized across all 3
    a.insert(0, "X");
    network.deliverAllInOrder();

    // Concurrent edits from all 3 replicas
    a.insert(1, "a");
    b.insert(1, "b");
    c.insert(1, "c");

    network.deliverAllInOrder();

    const expected = "Xcba";
    for (const replica of [a, b, c]) {
      assert.strictEqual(replica.getText(), expected);
      assert.deepStrictEqual(replica.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    }
    assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
    assert.deepStrictEqual(b.getVisibleNodes(), c.getVisibleNodes());
  });

  test("12. all three replicas converge under a deterministic shuffled delivery schedule", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const c = new ReplicaSession("siteC");
    network.register(a);
    network.register(b);
    network.register(c);

    // Concurrent multi-character inserts and a delete
    a.insert(0, "Hi");
    b.insert(0, "Yo");
    c.insert(0, "!");
    a.delete(0); // delete 'H'

    const pending = network.getPendingDeliveries();
    // 6 ops generated * 2 other peers = 12 queued deliveries
    assert.strictEqual(pending.length, 12);

    // Deterministic shuffled permutation delivering chains & deletes out of order
    const permutation = [11, 4, 0, 9, 2, 7, 10, 5, 1, 8, 3, 6];
    network.deliverPermuted(permutation);

    const textA = a.getText();
    assert.strictEqual(b.getText(), textA);
    assert.strictEqual(c.getText(), textA);

    for (const replica of [a, b, c]) {
      assert.strictEqual(replica.getNode("1:siteA").deleted, true);
      assert.deepStrictEqual(replica.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    }
    assert.deepStrictEqual(a.getVisibleNodes(), b.getVisibleNodes());
    assert.deepStrictEqual(b.getVisibleNodes(), c.getVisibleNodes());
  });
});

// ============================================================================
// State and Bookkeeping (2 Tests)
// ============================================================================
describe("Replication: State and Bookkeeping", () => {
  test("13. outbound logs are accurate and defensively isolated", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "AB");
    replica.delete(1);

    const logSnapshot = replica.getOutboundLog();
    assert.strictEqual(logSnapshot.length, 3);

    // Mutate returned snapshot
    logSnapshot[0].seq = 999;
    logSnapshot[0].op.value = "MUTATED";
    logSnapshot[0].op.id.counter = 999;
    logSnapshot.pop();

    const freshLog = replica.getOutboundLog();
    assert.strictEqual(freshLog.length, 3);
    assert.strictEqual(freshLog[0].seq, 1);
    assert.strictEqual(freshLog[0].op.value, "A");
    assert.strictEqual(freshLog[0].op.id.counter, 1);
  });

  test("14. exchange statistics reflect delivered, applied, buffered and duplicate operations", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "AB"); // 2 inserts: seq 1 ('A'), seq 2 ('B')

    const pendingBefore = network.getPendingDeliveries();
    const insADeliveryId = pendingBefore[0].deliveryId;

    // Deliver 'B' before 'A' -> buffered
    network.deliverAt(1);
    assert.deepStrictEqual(b.getExchangeStats(), {
      sent: 0,
      received: 1,
      applied: 0,
      buffered: 1,
      duplicate: 0,
      duplicateEnvelopes: 0,
      uniqueReceived: 1
    });

    // Deliver 'A' -> applied (unbuffers 'B' inside RGADocument)
    network.deliverAt(0);
    assert.deepStrictEqual(b.getExchangeStats(), {
      sent: 0,
      received: 2,
      applied: 1,
      buffered: 1,
      duplicate: 0,
      duplicateEnvelopes: 0,
      uniqueReceived: 2
    });

    // Duplicate delivery of 'A' -> duplicate
    network.duplicate(insADeliveryId);
    network.deliverNext();

    assert.deepStrictEqual(b.getExchangeStats(), {
      sent: 0,
      received: 3,
      applied: 1,
      buffered: 1,
      duplicate: 1,
      duplicateEnvelopes: 1,
      uniqueReceived: 2
    });

    assert.deepStrictEqual(a.getExchangeStats(), {
      sent: 2,
      received: 0,
      applied: 0,
      buffered: 0,
      duplicate: 0,
      duplicateEnvelopes: 0,
      uniqueReceived: 0
    });

    assert.deepStrictEqual(network.getStats(), {
      enqueued: 3,
      delivered: 3,
      duplicated: 1,
      pending: 0
    });
  });
});
