import { test, describe } from "node:test";
import assert from "node:assert/strict";
import * as rgaModule from "../core/rga.js";

// Target class: RGADocument (with fallback to placeholder export during Red phase)
const RGADocument = rgaModule.RGADocument || rgaModule.RGA;

// ============================================================================
// Category A: Local API & Baseline Behavior (7 Tests)
// ============================================================================
describe("Category A: Local API & Baseline Behavior", () => {
  test("A.1: should initialize empty document with ROOT sentinel", () => {
    const doc = new RGADocument("siteA");
    assert.strictEqual(doc.getText(), "");
    assert.deepStrictEqual(doc.getVisibleNodes(), []);
    assert.deepStrictEqual(doc.getNode("ROOT"), {
      key: "ROOT",
      id: { counter: 0, siteId: "" },
      originId: null,
      value: null,
      deleted: true,
      children: []
    });
    assert.strictEqual(doc.getCounter(), 0);
    assert.strictEqual(doc.getSiteId(), "siteA");
  });

  test("A.2: should insert single character at index 0", () => {
    const doc = new RGADocument("siteA");
    const ops = doc.insert(0, "H");
    assert.strictEqual(ops.length, 1);
    assert.deepStrictEqual(ops[0], {
      type: "insert",
      id: { counter: 1, siteId: "siteA" },
      originId: "ROOT",
      value: "H"
    });
    assert.strictEqual(doc.getText(), "H");
    assert.deepStrictEqual(doc.getVisibleNodes(), [
      { key: "1:siteA", id: { counter: 1, siteId: "siteA" }, originId: "ROOT", value: "H" }
    ]);
    assert.strictEqual(doc.getCounter(), 1);
  });

  test("A.3: should insert sequential single characters at increasing indices", () => {
    const doc = new RGADocument("siteA");
    doc.insert(0, "A");
    doc.insert(1, "B");
    doc.insert(2, "C");
    assert.strictEqual(doc.getText(), "ABC");
    assert.strictEqual(doc.getCounter(), 3);
  });

  test("A.4: should insert multi-character string at index 0 as causal chain", () => {
    const doc = new RGADocument("siteA");
    const ops = doc.insert(0, "Sync");
    assert.strictEqual(ops.length, 4);
    assert.deepStrictEqual(ops[0], {
      type: "insert",
      id: { counter: 1, siteId: "siteA" },
      originId: "ROOT",
      value: "S"
    });
    assert.deepStrictEqual(ops[1], {
      type: "insert",
      id: { counter: 2, siteId: "siteA" },
      originId: "1:siteA",
      value: "y"
    });
    assert.deepStrictEqual(ops[2], {
      type: "insert",
      id: { counter: 3, siteId: "siteA" },
      originId: "2:siteA",
      value: "n"
    });
    assert.deepStrictEqual(ops[3], {
      type: "insert",
      id: { counter: 4, siteId: "siteA" },
      originId: "3:siteA",
      value: "c"
    });
    assert.strictEqual(doc.getText(), "Sync");
  });

  test("A.5: should insert character mid-document by visible index", () => {
    const doc = new RGADocument("siteA");
    doc.insert(0, "AC");
    doc.insert(1, "B");
    assert.strictEqual(doc.getText(), "ABC");
  });

  test("A.6: should append character to end of document (index === text.length)", () => {
    const doc = new RGADocument("siteA");
    doc.insert(0, "AB");
    doc.insert(2, "C");
    assert.strictEqual(doc.getText(), "ABC");
  });

  test("A.7: should advance local clock on local insert following immediate remote integration", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "A"); // counter = 1
    doc.insert(1, "B"); // counter = 2
    doc.applyRemote({
      type: "insert",
      id: { counter: 10, siteId: "site2" },
      originId: "ROOT",
      value: "X"
    });
    assert.strictEqual(doc.getCounter(), 10);
    const ops = doc.insert(0, "M");
    assert.strictEqual(ops[0].id.counter, 11);
    assert.strictEqual(doc.getCounter(), 11);
  });
});

// ============================================================================
// Category B: Sibling Ordering & Traversal (6 Tests)
// ============================================================================
describe("Category B: Sibling Ordering & Traversal", () => {
  test("B.1: should sort siblings in descending counter order", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "siteA" },
      originId: "ROOT",
      value: "A"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "siteB" },
      originId: "ROOT",
      value: "B"
    });
    assert.strictEqual(doc.getText(), "BA");
  });

  test("B.2: should tie-break siblings with identical counters by descending siteId", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "alpha" },
      originId: "ROOT",
      value: "A"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "beta" },
      originId: "ROOT",
      value: "B"
    });
    assert.strictEqual(doc.getText(), "BA");
  });

  test("B.3: should order 3 concurrent siblings by descending siteId (Scenario A)", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "root" },
      originId: "ROOT",
      value: "X"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "alpha" },
      originId: "1:root",
      value: "a"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "beta" },
      originId: "1:root",
      value: "b"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "gamma" },
      originId: "1:root",
      value: "c"
    });
    assert.strictEqual(doc.getText(), "Xcba");
  });

  test("B.4: should resolve descendants trap preserving subtree before sibling (Scenario B)", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s1" },
      originId: "ROOT",
      value: "X"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s1" },
      originId: "1:s1",
      value: "Y"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "s2" },
      originId: "1:s1",
      value: "Z"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 4, siteId: "s2" },
      originId: "3:s2",
      value: "z"
    });
    assert.strictEqual(doc.getText(), "XZzY");
  });

  test("B.5: should skip tombstones during traversal while preserving descendant subtrees", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "s" },
      originId: "2:s",
      value: "C"
    });
    doc.applyRemote({ type: "delete", targetId: "2:s" });
    assert.strictEqual(doc.getText(), "AC");
    assert.strictEqual(doc.getNode("2:s").deleted, true);
    assert.deepStrictEqual(doc.getNode("2:s").children, ["3:s"]);
  });

  test("B.6: should maintain strict depth-first pre-order under multiple nested forks", () => {
    const doc = new RGADocument("local");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "s" },
      originId: "1:s",
      value: "C"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 4, siteId: "s" },
      originId: "2:s",
      value: "D"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "s" },
      originId: "3:s",
      value: "E"
    });
    assert.strictEqual(doc.getText(), "ACEBD");
  });
});

// ============================================================================
// Category C: Visible Index Deletion & Tombstones (6 Tests)
// ============================================================================
describe("Category C: Visible Index Deletion & Tombstones", () => {
  test("C.1: should delete visible character at index 0", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "A");
    const op = doc.delete(0);
    assert.deepStrictEqual(op, { type: "delete", targetId: "1:site1" });
    assert.strictEqual(doc.getText(), "");
    assert.deepStrictEqual(doc.getVisibleNodes(), []);
  });

  test("C.2: should delete visible character mid-document", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "ABC");
    const op = doc.delete(1);
    assert.deepStrictEqual(op, { type: "delete", targetId: "2:site1" });
    assert.strictEqual(doc.getText(), "AC");
  });

  test("C.3: should handle idempotent deletion on already deleted node ID", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "A");
    doc.delete(0);
    const res = doc.applyRemote({ type: "delete", targetId: "1:site1" });
    assert.strictEqual(res.applied, true);
    assert.strictEqual(doc.getText(), "");
  });

  test("C.4: should preserve visibility of descendants when parent node is deleted", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "ABC");
    doc.delete(0);
    assert.strictEqual(doc.getText(), "BC");
    assert.strictEqual(doc.getNode("1:site1").deleted, true);
  });

  test("C.5: should apply delete-before-insert delivery marking late arrival as tombstone (Scenario C)", () => {
    const doc = new RGADocument("site1");
    const r1 = doc.applyRemote({ type: "delete", targetId: "1:s1" });
    assert.strictEqual(r1.status, "buffered");
    const r2 = doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s1" },
      originId: "1:s1",
      value: "B"
    });
    assert.strictEqual(r2.status, "buffered");
    const r3 = doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s1" },
      originId: "ROOT",
      value: "A"
    });
    assert.strictEqual(r3.status, "applied");
    assert.strictEqual(doc.getText(), "B");
    assert.strictEqual(doc.getNode("1:s1").deleted, true);
    assert.strictEqual(doc.getNode("2:s1").deleted, false);
  });

  test("C.6: should throw RangeError when deleting out-of-bounds visible index", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "A");
    assert.throws(() => doc.delete(-1), RangeError);
    assert.throws(() => doc.delete(1), RangeError);
    assert.throws(() => doc.delete(10), RangeError);
  });
});

// ============================================================================
// Category D: Dependency Buffering & Unbuffering (6 Tests)
// ============================================================================
describe("Category D: Dependency Buffering & Unbuffering", () => {
  test("D.1: should buffer insertion operation when origin node is missing", () => {
    const doc = new RGADocument("site1");
    const res = doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s1" },
      originId: "1:s1",
      value: "B"
    });
    assert.deepStrictEqual(res, { applied: false, status: "buffered" });
    assert.strictEqual(doc.getText(), "");
    assert.strictEqual(doc.getPendingCount().operations, 1);
    assert.strictEqual(doc.getPendingCount().origins, 1);
  });

  test("D.2: should unbuffer single dependent child upon parent arrival", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s1" },
      originId: "1:s1",
      value: "B"
    });
    const res = doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s1" },
      originId: "ROOT",
      value: "A"
    });
    assert.strictEqual(res.applied, true);
    assert.strictEqual(doc.getText(), "AB");
    assert.strictEqual(doc.getPendingCount().operations, 0);
  });

  test("D.3: should unbuffer multiple siblings in descending order upon parent arrival", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s1" },
      originId: "1:s",
      value: "X"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "s2" },
      originId: "1:s",
      value: "Y"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "P"
    });
    assert.strictEqual(doc.getText(), "PYX");
    assert.strictEqual(doc.getPendingCount().operations, 0);
  });

  test("D.4: should resolve reverse-delivered causal chain (Scenario E)", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 4, siteId: "s" },
      originId: "3:s",
      value: "D"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 3, siteId: "s" },
      originId: "2:s",
      value: "C"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    assert.strictEqual(doc.getText(), "ABCD");
    assert.strictEqual(doc.getPendingCount().operations, 0);
  });

  test("D.5: should ignore duplicate insertion arriving while buffered", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    const res = doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    assert.deepStrictEqual(res, { applied: false, status: "duplicate" });
    assert.strictEqual(doc.getPendingCount().operations, 1);
  });

  test("D.6: should throw invariant error on conflicting insertion arriving while buffered", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 2, siteId: "s" },
      originId: "1:s",
      value: "B"
    });
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 2, siteId: "s" },
          originId: "1:s",
          value: "Z"
        }),
      /Conflicting duplicate ID/
    );
  });

  test("D.7: should isolate buffered insertion from caller mutations after buffering", () => {
    const doc = new RGADocument("site1");
    const bufferedOp = {
      type: "insert",
      id: { counter: 2, siteId: "site2" },
      originId: "1:site2",
      value: "B"
    };

    const bufferedRes = doc.applyRemote(bufferedOp);
    assert.deepStrictEqual(bufferedRes, { applied: false, status: "buffered" });
    assert.deepStrictEqual(doc.getPendingCount(), { origins: 1, operations: 1, deletions: 0 });

    // Mutate caller-owned operation and nested id after buffering
    bufferedOp.id.counter = 999;
    bufferedOp.id.siteId = "mutated";
    bufferedOp.originId = "ROOT";
    bufferedOp.value = "Z";

    const snapshot = doc.exportSnapshot();
    assert.deepStrictEqual(snapshot.pendingOperations, [
      {
        type: "insert",
        id: { counter: 2, siteId: "site2" },
        originId: "1:site2",
        value: "B"
      }
    ]);

    const parentRes = doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "site2" },
      originId: "ROOT",
      value: "A"
    });
    assert.deepStrictEqual(parentRes, { applied: true, status: "applied" });
    assert.strictEqual(doc.getText(), "AB");
    assert.strictEqual(doc.getNode("2:site2")?.originId, "1:site2");
    assert.strictEqual(doc.getNode("2:site2")?.value, "B");
    assert.deepStrictEqual(doc.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
  });
});

// ============================================================================
// Category E: Invariant Enforcement & Replay Rejection (7 Tests)
// ============================================================================
describe("Category E: Invariant Enforcement & Replay Rejection", () => {
  test("E.1: should treat identical insertion replay as idempotent no-op without altering clock", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    const cBefore = doc.getCounter();
    const res = doc.applyRemote({
      type: "insert",
      id: { counter: 5, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    assert.deepStrictEqual(res, { applied: false, status: "duplicate" });
    assert.strictEqual(doc.getCounter(), cBefore);
    assert.strictEqual(doc.getText(), "A");
  });

  test("E.2: should throw invariant error on conflicting insertion with different value", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 1, siteId: "s" },
          originId: "ROOT",
          value: "Z"
        }),
      /Conflicting duplicate ID/
    );
  });

  test("E.3: should throw invariant error on conflicting insertion with different origin", () => {
    const doc = new RGADocument("site1");
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "A"
    });
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 1, siteId: "s" },
          originId: "other:s",
          value: "A"
        }),
      /Conflicting duplicate ID/
    );
  });

  test("E.4: should reject non-safe integer or non-positive counters without altering clock", () => {
    const doc = new RGADocument("site1");
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: NaN, siteId: "s" },
          originId: "ROOT",
          value: "A"
        }),
      TypeError
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: Infinity, siteId: "s" },
          originId: "ROOT",
          value: "A"
        }),
      TypeError
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: -1, siteId: "s" },
          originId: "ROOT",
          value: "A"
        }),
      TypeError
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 0, siteId: "s" },
          originId: "ROOT",
          value: "A"
        }),
      TypeError
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 1.5, siteId: "s" },
          originId: "ROOT",
          value: "A"
        }),
      TypeError
    );
    assert.strictEqual(doc.getCounter(), 0);
  });

  test("E.5: should reject invalid siteId across constructor and remote operations", () => {
    assert.throws(() => new RGADocument(""), Error);
    assert.throws(() => new RGADocument("site:name"), Error);
    assert.throws(() => new RGADocument(null), TypeError);
    const doc = new RGADocument("site1");
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 1, siteId: "" },
          originId: "ROOT",
          value: "A"
        }),
      Error
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 1, siteId: "bad:site" },
          originId: "ROOT",
          value: "A"
        }),
      Error
    );
  });

  test("E.6: should reject self-referential insertion origin", () => {
    const doc = new RGADocument("site1");
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 5, siteId: "siteA" },
          originId: "5:siteA",
          value: "X"
        }),
      /Self-referential origin/
    );
  });

  test("E.7: should reject causal counter inversion (child counter <= origin counter for non-ROOT origin)", () => {
    const doc = new RGADocument("site1");
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 3, siteId: "siteA" },
          originId: "5:siteB",
          value: "X"
        }),
      /Causal counter violation/
    );
    assert.throws(
      () =>
        doc.applyRemote({
          type: "insert",
          id: { counter: 5, siteId: "siteA" },
          originId: "5:siteB",
          value: "X"
        }),
      /Causal counter violation/
    );
  });
});

// ============================================================================
// Category F: Unicode Code Points (5 Tests)
// ============================================================================
describe("Category F: Unicode Code Points", () => {
  test("F.1: should handle basic ASCII string", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "Hello World");
    assert.strictEqual(doc.getText(), "Hello World");
    assert.strictEqual(doc.getText().length, 11);
  });

  test("F.2: should handle multi-byte BMP characters", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "Café München");
    assert.strictEqual(doc.getText(), "Café München");
    assert.strictEqual(doc.getText().length, 12);
  });

  test("F.3: should handle astral plane emojis as single atomic code-point nodes", () => {
    const doc = new RGADocument("site1");
    const ops = doc.insert(0, "😀🚀");
    assert.strictEqual(ops.length, 2);
    assert.strictEqual(ops[0].value, "😀");
    assert.strictEqual(ops[1].value, "🚀");
    assert.strictEqual(doc.getText(), "😀🚀");
    assert.strictEqual(doc.getVisibleNodes().length, 2);
  });

  test("F.4: should delete emoji safely without surrogate pair splitting", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "A😀B");
    doc.delete(1);
    assert.strictEqual(doc.getText(), "AB");
    assert.strictEqual(doc.getVisibleNodes().length, 2);
  });

  test("F.5: should preserve combining mark sequence verbatim without normalization", () => {
    const doc = new RGADocument("site1");
    const ops = doc.insert(0, "e\u0301");
    assert.strictEqual(ops.length, 2);
    assert.strictEqual(ops[0].value, "e");
    assert.strictEqual(ops[1].value, "\u0301");
    assert.strictEqual(doc.getText(), "e\u0301");
    assert.strictEqual(doc.getText().length, 2);
  });
});

// ============================================================================
// Category G: Multi-Replica Convergence (6 Tests)
// ============================================================================
describe("Category G: Multi-Replica Convergence", () => {
  test("G.1: should converge under swapped network arrival orders", () => {
    const doc1 = new RGADocument("site1");
    const doc2 = new RGADocument("site2");
    const op1 = doc1.insert(0, "A")[0];
    const op2 = doc2.insert(0, "B")[0];
    doc1.applyRemote(op2);
    doc2.applyRemote(op1);
    assert.strictEqual(doc1.getText(), "BA");
    assert.strictEqual(doc2.getText(), "BA");
    assert.deepStrictEqual(doc1.getVisibleNodes(), doc2.getVisibleNodes());
  });

  test("G.2: should converge under concurrent insert and delete of same anchor node", () => {
    const doc1 = new RGADocument("site1");
    const doc2 = new RGADocument("site2");
    const opX = {
      type: "insert",
      id: { counter: 1, siteId: "init" },
      originId: "ROOT",
      value: "X"
    };
    doc1.applyRemote(opX);
    doc2.applyRemote(opX);
    const delOp = doc1.delete(0);
    const insOp = doc2.insert(1, "Y")[0];
    doc1.applyRemote(insOp);
    doc2.applyRemote(delOp);
    assert.strictEqual(doc1.getText(), "Y");
    assert.strictEqual(doc2.getText(), "Y");
    assert.deepStrictEqual(doc1.getVisibleNodes(), doc2.getVisibleNodes());
  });

  test("G.3: should converge across 3 replicas under 3 distinct permutations", () => {
    const docA = new RGADocument("A");
    const docB = new RGADocument("B");
    const docC = new RGADocument("C");
    const opA = docA.insert(0, "1")[0];
    const opB = docB.insert(0, "2")[0];
    const opC = docC.insert(0, "3")[0];
    docA.applyRemote(opB);
    docA.applyRemote(opC);
    docB.applyRemote(opC);
    docB.applyRemote(opA);
    docC.applyRemote(opA);
    docC.applyRemote(opB);
    assert.strictEqual(docA.getText(), "321");
    assert.strictEqual(docB.getText(), "321");
    assert.strictEqual(docC.getText(), "321");
  });

  test("G.4: should converge with full structural and buffer assertions across 3 replicas", () => {
    const docA = new RGADocument("siteA");
    const docB = new RGADocument("siteB");
    const docC = new RGADocument("siteC");

    const opA = docA.insert(0, "A")[0];
    const opB = docB.insert(0, "B")[0];
    const opC = docC.insert(0, "C")[0];

    // Distinct arrival sequences
    docA.applyRemote(opB);
    docA.applyRemote(opC);

    docB.applyRemote(opC);
    docB.applyRemote(opA);

    docC.applyRemote(opA);
    docC.applyRemote(opB);

    for (const doc of [docA, docB, docC]) {
      assert.strictEqual(doc.getText(), "CBA");
      assert.strictEqual(doc.getVisibleNodes().length, 3);
      assert.strictEqual(doc.getNode("ROOT").children.length, 3);
      assert.deepStrictEqual(doc.getNode("ROOT").children, ["1:siteC", "1:siteB", "1:siteA"]);
      assert.strictEqual(doc.getNode("1:siteA").deleted, false);
      assert.strictEqual(doc.getNode("1:siteB").deleted, false);
      assert.strictEqual(doc.getNode("1:siteC").deleted, false);
      assert.deepStrictEqual(doc.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    }
  });

  test("G.5: should converge after isolated partition, concurrent edits, and reverse-delivered exchange", () => {
    const doc1 = new RGADocument("site1");
    const doc2 = new RGADocument("site2");

    // Initial synchronized state: "AB"
    const opA = { type: "insert", id: { counter: 1, siteId: "root" }, originId: "ROOT", value: "A" };
    const opB = { type: "insert", id: { counter: 2, siteId: "root" }, originId: "1:root", value: "B" };
    doc1.applyRemote(opA);
    doc1.applyRemote(opB);
    doc2.applyRemote(opA);
    doc2.applyRemote(opB);

    assert.strictEqual(doc1.getText(), "AB");
    assert.strictEqual(doc2.getText(), "AB");

    // Partition edits:
    // doc1 inserts "X" after "A" (index 1), then deletes "B" (index 2)
    const opX = doc1.insert(1, "X")[0]; // id: { counter: 3, siteId: "site1" }, originId: "1:root"
    const opDelB = doc1.delete(2);       // targetId: "2:root"
    assert.strictEqual(doc1.getText(), "AX");

    // doc2 inserts "Y" after "A" (index 1), then inserts "Z" after "Y" (index 2)
    const opY = doc2.insert(1, "Y")[0]; // id: { counter: 3, siteId: "site2" }, originId: "1:root"
    const opZ = doc2.insert(2, "Z")[0]; // id: { counter: 4, siteId: "site2" }, originId: "3:site2"
    assert.strictEqual(doc2.getText(), "AYZB");

    // Reconnection & exchange:
    // doc1 receives opZ then opY (out of order!)
    doc1.applyRemote(opZ);
    doc1.applyRemote(opY);

    // doc2 receives opDelB then opX
    doc2.applyRemote(opDelB);
    doc2.applyRemote(opX);

    for (const doc of [doc1, doc2]) {
      assert.strictEqual(doc.getText(), "AYZX");
      assert.strictEqual(doc.getVisibleNodes().length, 4);
      assert.strictEqual(doc.getNode("2:root").deleted, true);
      assert.strictEqual(doc.getNode("3:site1").deleted, false);
      assert.strictEqual(doc.getNode("3:site2").deleted, false);
      assert.strictEqual(doc.getNode("4:site2").deleted, false);
      assert.deepStrictEqual(doc.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    }
  });

  test("G.6: should converge under multi-character splitting with internal edits (Scenario F)", () => {
    const docA = new RGADocument("siteA");
    const docB = new RGADocument("siteB");

    // docA types "CAT"
    const opsCAT = docA.insert(0, "CAT");
    assert.strictEqual(docA.getText(), "CAT");

    // docB receives 'C' only
    docB.applyRemote(opsCAT[0]);
    assert.strictEqual(docB.getText(), "C");

    // docB inserts 'D' after 'C' (index 1)
    const opD = docB.insert(1, "D")[0];
    assert.strictEqual(docB.getText(), "CD");

    // Cross-replicate missing operations
    docA.applyRemote(opD);
    docB.applyRemote(opsCAT[1]); // 'A'
    docB.applyRemote(opsCAT[2]); // 'T'

    for (const doc of [docA, docB]) {
      assert.strictEqual(doc.getText(), "CDAT");
      assert.strictEqual(doc.getVisibleNodes().length, 4);
      assert.deepStrictEqual(doc.getNode("1:siteA").children, ["2:siteB", "2:siteA"]);
      assert.deepStrictEqual(doc.getPendingCount(), { origins: 0, operations: 0, deletions: 0 });
    }
  });
});

// ============================================================================
// Category R: Robustness, Isolation & Clock Edge Cases (6 Tests)
// ============================================================================
describe("Category R: Robustness, Isolation & Clock Edge Cases", () => {
  test("R.1: should isolate snapshots: mutating getVisibleNodes does not affect internal state", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "ABC");
    const nodes = doc.getVisibleNodes();
    nodes[0].value = "MUTATED";
    nodes.reverse();
    assert.strictEqual(doc.getText(), "ABC");
    assert.strictEqual(doc.getVisibleNodes()[0].value, "A");
  });

  test("R.2: should isolate snapshots: mutating getNode snapshot does not affect internal state", () => {
    const doc = new RGADocument("site1");
    doc.insert(0, "ABC");
    const nodeA = doc.getNode("1:site1");
    nodeA.value = "MUTATED";
    nodeA.deleted = true;
    nodeA.children.push("FAKE_KEY");
    assert.strictEqual(doc.getText(), "ABC");
    assert.strictEqual(doc.getNode("1:site1").value, "A");
    assert.strictEqual(doc.getNode("1:site1").deleted, false);
    assert.deepStrictEqual(doc.getNode("1:site1").children, ["2:site1"]);
  });

  test("R.3: should execute deep linear document traversal (10,000 nodes) iteratively without stack overflow", () => {
    const doc = new RGADocument("site1");
    // Generate linear chain of 10,000 characters
    let prevKey = "ROOT";
    for (let i = 1; i <= 10000; i++) {
      doc.applyRemote({
        type: "insert",
        id: { counter: i, siteId: "s" },
        originId: prevKey,
        value: "x"
      });
      prevKey = `${i}:s`;
    }
    assert.doesNotThrow(() => doc.getText());
    assert.strictEqual(doc.getText().length, 10000);
  });

  test("R.4: should resolve deep reverse-delivered cascade (5,000 nodes) iteratively without stack overflow", () => {
    const doc = new RGADocument("site1");
    // Feed 5,000 reverse-delivered operations (5000 down to 2)
    for (let i = 5000; i >= 2; i--) {
      doc.applyRemote({
        type: "insert",
        id: { counter: i, siteId: "s" },
        originId: `${i - 1}:s`,
        value: "a"
      });
    }
    // Apply node 1 (origin ROOT) to unbuffer the entire cascade
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "s" },
      originId: "ROOT",
      value: "a"
    });
    assert.doesNotThrow(() => doc.getText());
    assert.strictEqual(doc.getText().length, 5000);
    assert.strictEqual(doc.getPendingCount().operations, 0);
  });

  test("R.5: should track pending deletions faithfully and apply upon late arrival", () => {
    const doc = new RGADocument("site1");
    for (let i = 1; i <= 50; i++) {
      doc.applyRemote({ type: "delete", targetId: `${i}:unknownSite` });
    }
    assert.strictEqual(doc.getPendingCount().deletions, 50);

    // Now insert target for del_1
    doc.applyRemote({
      type: "insert",
      id: { counter: 1, siteId: "unknownSite" },
      originId: "ROOT",
      value: "A"
    });
    assert.strictEqual(doc.getText(), "");
    assert.strictEqual(doc.getNode("1:unknownSite").deleted, true);
  });

  test("R.6: should advance Lamport clock on buffered remote insertion", () => {
    const doc = new RGADocument("site1");
    const res = doc.applyRemote({
      type: "insert",
      id: { counter: 100, siteId: "site2" },
      originId: "99:site2",
      value: "Z"
    });
    assert.strictEqual(res.status, "buffered");
    assert.strictEqual(doc.getPendingCount().operations, 1);
    assert.strictEqual(doc.getCounter(), 100);

    const ops = doc.insert(0, "A");
    assert.strictEqual(ops[0].id.counter, 101);
    assert.strictEqual(doc.getCounter(), 101);
    assert.strictEqual(doc.getText(), "A");
  });

  test("R.7: parseKey strictly accepts ROOT and canonical positive safe-integer keys", () => {
    assert.deepStrictEqual(rgaModule.parseKey("ROOT"), { counter: 0, siteId: "" });
    assert.deepStrictEqual(rgaModule.parseKey("1:siteA"), { counter: 1, siteId: "siteA" });
    assert.deepStrictEqual(rgaModule.parseKey("9007199254740991:siteA"), {
      counter: 9007199254740991,
      siteId: "siteA"
    });

    const invalidKeys = [
      "01:siteA",
      " 1:siteA",
      "1 :siteA",
      "1e2:siteA",
      "+1:siteA",
      "0:siteA",
      "-1:siteA",
      "0x1:siteA",
      "1.0:siteA",
      "9007199254740992:siteA",
      ":siteA",
      "1:",
      null,
      undefined,
      123,
      {}
    ];
    for (const badKey of invalidKeys) {
      assert.throws(() => rgaModule.parseKey(badKey), /canonical key/i, `Expected rejection for ${String(badKey)}`);
    }
  });

  test("R.8: applyRemote and importSnapshot reject noncanonical counter keys across all paths", () => {
    const malformedCounterKeys = [
      "01:siteA",
      " 1:siteA",
      "1 :siteA",
      "1e2:siteA",
      "+1:siteA",
      "0:siteA",
      "-1:siteA",
      "0x1:siteA",
      "1.0:siteA"
    ];

    for (const badKey of malformedCounterKeys) {
      const doc = new RGADocument("siteB");
      assert.throws(() => {
        doc.applyRemote({
          type: "insert",
          id: { counter: 200, siteId: "siteA" },
          originId: badKey,
          value: "X"
        });
      }, `applyRemote insert should reject originId=${badKey}`);

      assert.throws(() => {
        doc.applyRemote({
          type: "delete",
          targetId: badKey
        });
      }, `applyRemote delete should reject targetId=${badKey}`);

      assert.throws(() => {
        const snapDoc = new RGADocument("snap");
        snapDoc.importSnapshot({
          version: 1,
          counter: 200,
          nodes: [{ id: { counter: 200, siteId: "siteA" }, originId: badKey, value: "X", deleted: false }],
          pendingDeletions: [],
          pendingOperations: []
        });
      }, `importSnapshot should reject node originId=${badKey}`);

      assert.throws(() => {
        const snapDoc = new RGADocument("snap");
        snapDoc.importSnapshot({
          version: 1,
          counter: 1,
          nodes: [],
          pendingDeletions: [badKey],
          pendingOperations: []
        });
      }, `importSnapshot should reject pendingDeletions entry=${badKey}`);

      assert.throws(() => {
        const snapDoc = new RGADocument("snap");
        snapDoc.importSnapshot({
          version: 1,
          counter: 200,
          nodes: [],
          pendingDeletions: [],
          pendingOperations: [
            {
              type: "insert",
              id: { counter: 200, siteId: "siteA" },
              originId: badKey,
              value: "X"
            }
          ]
        });
      }, `importSnapshot should reject pendingOperations[].originId=${badKey}`);
    }
  });
});
