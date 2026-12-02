import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { DeterministicNetwork } from "../replication/network-simulator.js";

/**
 * Deterministic seeded PRNG (Mulberry32) for reproducible permutation schedules.
 * @param {number} seed
 * @returns {() => number}
 */
function createSeededRng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Generates a deterministic permutation of [0 .. length - 1] using a fixed seed.
 * @param {number} length
 * @param {number} seed
 * @returns {number[]}
 */
function createDeterministicPermutation(length, seed) {
  const rng = createSeededRng(seed);
  const indices = Array.from({ length }, (_, i) => i);
  for (let i = indices.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [indices[i], indices[j]] = [indices[j], indices[i]];
  }
  return indices;
}

/**
 * Asserts full convergence across all provided replicas on text, visible nodes,
 * and empty pending buffers.
 * @param {ReplicaSession[]} replicas
 * @param {string} [expectedText]
 */
function assertConverged(replicas, expectedText) {
  const baselineText = replicas[0].getText();
  const baselineNodes = replicas[0].getVisibleNodes();

  if (expectedText !== undefined) {
    assert.strictEqual(baselineText, expectedText);
  }

  for (const replica of replicas) {
    assert.strictEqual(replica.getText(), baselineText);
    assert.deepStrictEqual(replica.getVisibleNodes(), baselineNodes);
    assert.deepStrictEqual(replica.getPendingCount(), {
      origins: 0,
      operations: 0,
      deletions: 0
    });
  }
}

describe("Replication: Adversarial Deterministic Validation", () => {
  test("1. concurrent insertions and deletions from two replicas converge under interleaved reverse schedule", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    // Synchronize initial state "ABCDE"
    a.insert(0, "ABCDE");
    network.deliverAllInOrder();
    assertConverged([a, b], "ABCDE");

    // Concurrent edits while isolated:
    // siteA: delete 'B' (index 1), delete 'D' (index 2), insert 'X' after 'A' (index 1), insert 'Y' after 'E' (index 4)
    a.delete(1);
    a.delete(2);
    a.insert(1, "X");
    a.insert(4, "Y");
    assert.strictEqual(a.getText(), "AXCEY");

    // siteB: delete 'C' (index 2), delete 'E' (index 3), insert 'M' at 0, insert 'N' after 'D' (index 3)
    b.delete(2);
    b.delete(3);
    b.insert(0, "M");
    b.insert(3, "N");
    assert.strictEqual(b.getText(), "MABND");

    // Queue has 8 pending deliveries (4 from A->B, 4 from B->A).
    // Deliver in reverse order so deletes and child inserts arrive before earlier edits.
    assert.strictEqual(network.getPendingDeliveries().length, 8);
    network.deliverAllReverse();

    assertConverged([a, b], "MAXNY");
    for (const key of ["2:siteA", "3:siteA", "4:siteA", "5:siteA"]) {
      assert.strictEqual(a.getNode(key).deleted, true);
      assert.strictEqual(b.getNode(key).deleted, true);
    }
  });

  test("2. three replicas creating independent multi-character chains concurrently converge under seeded shuffle", () => {
    const SEED = 20261201;
    const network = new DeterministicNetwork();
    const r1 = new ReplicaSession("site1");
    const r2 = new ReplicaSession("site2");
    const r3 = new ReplicaSession("site3");
    network.register(r1);
    network.register(r2);
    network.register(r3);

    r1.insert(0, "alpha"); // 5 ops -> 10 deliveries
    r2.insert(0, "beta");  // 4 ops -> 8 deliveries
    r3.insert(0, "gamma"); // 5 ops -> 10 deliveries

    const totalPending = network.getPendingDeliveries().length;
    assert.strictEqual(totalPending, 28);

    const schedule = createDeterministicPermutation(totalPending, SEED);
    network.deliverPermuted(schedule);

    // All three chains anchor at ROOT with head counter 1; tie-break descending: site3 > site2 > site1
    assertConverged([r1, r2, r3], "gammabetaalpha");
  });

  test("3. reordered delivery combined with duplicate pending and delivered envelopes converges safely", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "WORLD");
    a.delete(1); // delete 'O'
    a.delete(3); // delete 'D'
    b.insert(0, "HI");

    // Initial queue: 7 from A->B (indices 0..6), 2 from B->A (indices 7..8)
    const initialPending = network.getPendingDeliveries();
    assert.strictEqual(initialPending.length, 9);

    // Duplicate a buffered-to-be insert ('L' at index 3), a delete ('O' at index 5), and B's 'I' (index 8)
    const dupInsertL = network.duplicateAt(3);
    const dupDeleteO = network.duplicateAt(5);
    const dupInsertI = network.duplicateAt(8);
    assert.strictEqual(network.getPendingDeliveries().length, 12);

    // Deliver the duplicated out-of-order messages FIRST, then remaining in reverse
    network.deliverAt(11); // dupInsertI (buffered at A)
    network.deliverAt(10); // dupDeleteO (pending deletion at B)
    network.deliverAt(9);  // dupInsertL (buffered at B)

    assert.ok(a.getPendingCount().operations > 0);
    assert.ok(b.getPendingCount().operations > 0);
    assert.ok(b.getPendingCount().deletions > 0);

    // Deliver remaining 9 in reverse order
    network.deliverAllReverse();

    // Duplicate an already-delivered message ('W' at initialPending[0]) and deliver it too
    network.duplicate(initialPending[0].deliveryId);
    network.duplicate(dupInsertI);
    network.duplicate(dupDeleteO);
    network.deliverAllInOrder();

    // Under ROOT: 'H'(1:siteB) -> 'I'(2:siteB) precedes 'W'(1:siteA) -> 'R' -> 'L' (siteB > siteA)
    assertConverged([a, b], "HIWRL");
    assert.strictEqual(b.getExchangeStats().duplicate >= 2, true);
    assert.strictEqual(b.getExchangeStats().duplicateEnvelopes >= 3, true);
  });

  test("4. buffered insertion chain whose origin and intermediate dependencies arrive late", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    network.register(a);
    network.register(b);

    a.insert(0, "123456"); // queue indices 0..5 for nodes 1..6
    a.delete(2);           // delete '3', queue index 6

    assert.strictEqual(network.getPendingDeliveries().length, 7);

    // Fixed adversarial arrival order at B:
    // '6' (index 5), '4' (index 3), '2' (index 1), delete '3' (index 6), '5' (index 4), '3' (index 2), then '1' (index 0)
    const deliveryIds = network.getPendingDeliveries().map((d) => d.deliveryId);
    assert.strictEqual(deliveryIds.length, 7);

    // Deliver indices [5, 3, 1, 6, 4, 2, 0] via permute
    // Check intermediate buffering state by delivering step-by-step
    network.deliverAt(5); // '6' (origin 5:siteA) -> buffered
    network.deliverAt(3); // '4' (origin 3:siteA) -> buffered
    network.deliverAt(1); // '2' (origin 1:siteA) -> buffered
    assert.deepStrictEqual(b.getPendingCount(), { origins: 3, operations: 3, deletions: 0 });

    // Queue now holds: [0:'1', 1:'3', 2:'5', 3:del '3']
    network.deliverAt(3); // del '3' -> buffered deletion
    network.deliverAt(2); // '5' (origin 4:siteA) -> buffered
    network.deliverAt(1); // '3' (origin 2:siteA) -> buffered
    assert.deepStrictEqual(b.getPendingCount(), { origins: 5, operations: 5, deletions: 1 });
    assert.strictEqual(b.getText(), "");

    // Now deliver '1' (origin ROOT) -> iterative cascade unbuffers 2, 3(tombstone), 4, 5, 6
    network.deliverNext();

    assertConverged([a, b], "12456");
    assert.strictEqual(b.getNode("3:siteA").deleted, true);
  });

  test("5. one replica deletes anchor content while another inserts adjacent to the same content", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const c = new ReplicaSession("siteC");
    network.register(a);
    network.register(b);
    network.register(c);

    // Initial base "ABC" on all 3 replicas
    a.insert(0, "ABC");
    network.deliverAllInOrder();
    assertConverged([a, b, c], "ABC");

    // siteA deletes 'B' (node 2:siteA)
    a.delete(1);
    assert.strictEqual(a.getText(), "AC");

    // Concurrently, siteB inserts "12" right after 'B' (index 2 -> origin 2:siteA)
    // and inserts "0" right before 'B' (index 1 -> origin 1:siteA)
    b.insert(2, "12");
    b.insert(1, "0");
    assert.strictEqual(b.getText(), "A0B12C");

    // Pending deliveries:
    // del 'B' -> B, C (indices 0, 1)
    // ins '1' -> A, C (indices 2, 3)
    // ins '2' -> A, C (indices 4, 5)
    // ins '0' -> A, C (indices 6, 7)
    assert.strictEqual(network.getPendingDeliveries().length, 8);

    // Deliver to C in reverse-causal order (0, 2, 1, del 'B'), and to A in forward order
    // Exact permutation: [0 (del->B), 7 (0->C), 5 (2->C), 3 (1->C), 1 (del->C), 2 (1->A), 4 (2->A), 6 (0->A)]
    network.deliverPermuted([0, 7, 5, 3, 1, 2, 4, 6]);

    assertConverged([a, b, c], "A012C");
    for (const replica of [a, b, c]) {
      assert.strictEqual(replica.getNode("2:siteA").deleted, true);
    }
  });

  test("6. multiple operations delivered in deliberately different per-replica orders across three replicas", () => {
    const network = new DeterministicNetwork();
    const a = new ReplicaSession("siteA");
    const b = new ReplicaSession("siteB");
    const c = new ReplicaSession("siteC");
    network.register(a);
    network.register(b);
    network.register(c);

    // Wave 1: shared base "XY"
    a.insert(0, "XY");
    network.deliverAllInOrder();
    assertConverged([a, b, c], "XY");

    // Wave 2: all three replicas perform multi-step local edits concurrently
    a.insert(1, "a1"); // between X and Y
    a.delete(0);       // delete X

    b.insert(2, "b1"); // after Y
    b.delete(1);       // delete Y

    c.insert(0, "c1"); // before X
    c.insert(2, "c2"); // between c1 and X

    const pending = network.getPendingDeliveries();
    // Ops: a(3), b(3), c(4) = 10 ops * 2 peers each = 20 deliveries
    assert.strictEqual(pending.length, 20);

    // Partition pending deliveries by target replica and deliver in three distinct orders:
    // - siteA receives its incoming deliveries in FIFO order
    // - siteB receives its incoming deliveries in reverse (LIFO) order
    // - siteC receives its incoming deliveries in a fixed deterministic permutation (seed 0xBEEF)
    const forA = [];
    const forB = [];
    const forC = [];
    pending.forEach((item, idx) => {
      if (item.toSiteId === "siteA") forA.push(idx);
      else if (item.toSiteId === "siteB") forB.push(idx);
      else if (item.toSiteId === "siteC") forC.push(idx);
    });

    const forBReversed = [...forB].reverse();
    const cPerm = createDeterministicPermutation(forC.length, 0xbeef).map((p) => forC[p]);

    // Interleave the three per-replica delivery streams deterministically
    const combinedSchedule = [];
    const maxLen = Math.max(forA.length, forBReversed.length, cPerm.length);
    for (let i = 0; i < maxLen; i++) {
      if (i < forA.length) combinedSchedule.push(forA[i]);
      if (i < forBReversed.length) combinedSchedule.push(forBReversed[i]);
      if (i < cPerm.length) combinedSchedule.push(cPerm[i]);
    }

    network.deliverPermuted(combinedSchedule);

    assertConverged([a, b, c]);
    // Verify deleted nodes ('X' = 1:siteA, 'Y' = 2:siteA) are tombstoned across all 3
    for (const replica of [a, b, c]) {
      assert.strictEqual(replica.getNode("1:siteA").deleted, true);
      assert.strictEqual(replica.getNode("2:siteA").deleted, true);
    }
  });
});
