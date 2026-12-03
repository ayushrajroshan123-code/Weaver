import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import {
  diffCodePoints,
  applyTextDiff,
  adjustSelectionForRemoteUpdate,
  countCodePoints,
  countWords
} from "../frontend/text-diff.js";

describe("Frontend Text Diff & Cursor Integration", () => {
  test("1. inserting text into an empty document produces insert at index 0", () => {
    const replica = new ReplicaSession("siteA");
    const changed = applyTextDiff(replica, "", "Hello");

    assert.strictEqual(changed, true);
    assert.strictEqual(replica.getText(), "Hello");
    assert.strictEqual(replica.getOutboundLog().length, 5);
  });

  test("2. deleting text removes the exact code-point range", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "Hello World");

    const changed = applyTextDiff(replica, "Hello World", "Hello");
    assert.strictEqual(changed, true);
    assert.strictEqual(replica.getText(), "Hello");
  });

  test("3. replacing text deletes old slice and inserts new slice", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "Hello World");

    const diff = diffCodePoints("Hello World", "Hello Sync");
    assert.deepStrictEqual(diff, {
      start: 6,
      deleteCount: 5,
      insertText: "Sync"
    });

    applyTextDiff(replica, "Hello World", "Hello Sync");
    assert.strictEqual(replica.getText(), "Hello Sync");
  });

  test("4. inserting text in the middle updates only the middle span", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "AC");

    const diff = diffCodePoints("AC", "ABC");
    assert.deepStrictEqual(diff, {
      start: 1,
      deleteCount: 0,
      insertText: "B"
    });

    applyTextDiff(replica, "AC", "ABC");
    assert.strictEqual(replica.getText(), "ABC");
  });

  test("5. deleting down to an empty document clears all visible text", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "Sync");

    const changed = applyTextDiff(replica, "Sync", "");
    assert.strictEqual(changed, true);
    assert.strictEqual(replica.getText(), "");
    assert.strictEqual(replica.getVisibleNodes().length, 0);
  });

  test("6. handles Unicode code points and surrogate pairs without splitting", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "A😀B");

    // Replace 😀 with 🚀 (note: UTF-16 shares high surrogate \uD83D, code-point diff must NOT split it)
    const diff = diffCodePoints("A😀B", "A🚀B");
    assert.deepStrictEqual(diff, {
      start: 1,
      deleteCount: 1,
      insertText: "🚀"
    });

    applyTextDiff(replica, "A😀B", "A🚀B");
    assert.strictEqual(replica.getText(), "A🚀B");
    assert.strictEqual(countCodePoints("A🚀B"), 3);
  });

  test("7. no-change input generates zero CRDT operations", () => {
    const replica = new ReplicaSession("siteA");
    replica.insert(0, "Same");
    const logCountBefore = replica.getOutboundLog().length;

    const changed = applyTextDiff(replica, "Same", "Same");
    assert.strictEqual(changed, false);
    assert.strictEqual(replica.getOutboundLog().length, logCountBefore);
  });

  test("8. adjusts selection offsets cleanly when remote edits occur before or after cursor", () => {
    // Remote insert before cursor (at index 0): "World" -> "Hi World" (+3 UTF-16 units)
    const afterBefore = adjustSelectionForRemoteUpdate("World", "Hi World", 2, 5);
    assert.deepStrictEqual(afterBefore, { selectionStart: 5, selectionEnd: 8 });

    // Remote insert after cursor (at index 5): "Hello" -> "Hello!" (cursor at 2 stays 2)
    const afterAfter = adjustSelectionForRemoteUpdate("Hello", "Hello!", 2, 2);
    assert.deepStrictEqual(afterAfter, { selectionStart: 2, selectionEnd: 2 });

    // Remote emoji insert before cursor: "B" -> "😀B" (+2 UTF-16 units)
    const afterEmoji = adjustSelectionForRemoteUpdate("B", "😀B", 1, 1);
    assert.deepStrictEqual(afterEmoji, { selectionStart: 3, selectionEnd: 3 });
  });

  test("9. counts words accurately across whitespace, newlines, and empty input", () => {
    assert.strictEqual(countWords(""), 0);
    assert.strictEqual(countWords("   \n\t  "), 0);
    assert.strictEqual(countWords("Hello"), 1);
    assert.strictEqual(countWords("Hello,   Sync\nworld!"), 3);
    assert.strictEqual(countWords("🚀 Launch ready"), 3);
  });
});
