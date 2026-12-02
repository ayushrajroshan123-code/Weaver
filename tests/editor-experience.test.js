import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import {
  applyTextDiff,
  adjustSelectionForRemoteUpdate,
  countCodePoints
} from "../frontend/text-diff.js";
import { normalizeDocumentTitle } from "../frontend/document-store.js";

describe("Editor Experience: Text, Newlines, Emoji, Whitespace & Caret Preservation", () => {
  test("1. preserves newlines, blank lines, and whitespace-only document content verbatim", () => {
    const replica = new ReplicaSession("site-ws");

    // Typing pure whitespace / blank lines must not be trimmed or collapsed
    applyTextDiff(replica, "", "   ");
    applyTextDiff(replica, "   ", "   \n\n  ");
    assert.strictEqual(replica.getText(), "   \n\n  ");
    assert.strictEqual(countCodePoints(replica.getText()), 7);

    // Pasting multi-paragraph text at middle
    applyTextDiff(replica, "   \n\n  ", "   \nPara 1\n\nPara 2\n  ");
    assert.strictEqual(replica.getText(), "   \nPara 1\n\nPara 2\n  ");

    // Title normalization stays strictly independent from document body whitespace
    assert.strictEqual(normalizeDocumentTitle("   \n  "), "Untitled document");
    assert.strictEqual(replica.getText(), "   \nPara 1\n\nPara 2\n  ");
  });

  test("2. handles beginning, middle, end edits, multi-emoji replacements, and paste via applyTextDiff", () => {
    const replica = new ReplicaSession("site-edit");

    // Beginning + end + middle typing
    applyTextDiff(replica, "", "Middle");
    applyTextDiff(replica, "Middle", "Start Middle");
    applyTextDiff(replica, "Start Middle", "Start Middle End");
    assert.strictEqual(replica.getText(), "Start Middle End");

    // Replace range containing multi-byte astral emojis with a single replacement emoji + accents
    applyTextDiff(replica, "Start Middle End", "Start 😀🎉 End");
    assert.strictEqual(replica.getText(), "Start 😀🎉 End");
    applyTextDiff(replica, "Start 😀🎉 End", "Start 🚀 café End");
    assert.strictEqual(replica.getText(), "Start 🚀 café End");

    // Simulated Backspace (char before caret) and Delete (char after caret)
    applyTextDiff(replica, "Start 🚀 café End", "Start 🚀 caf End");
    assert.strictEqual(replica.getText(), "Start 🚀 caf End");
  });

  test("3. adjustSelectionForRemoteUpdate does not move caret unnecessarily and handles overlapping remote edits", () => {
    // Remote edit strictly AFTER selection: caret stays pinned
    const afterLaterEdit = adjustSelectionForRemoteUpdate("Hello", "Hello world", 2, 4);
    assert.deepStrictEqual(afterLaterEdit, { selectionStart: 2, selectionEnd: 4 });

    // Remote edit at or after exact caret position (pos <= utf16Start): caret stays pinned before peer's addition
    const afterAtEnd = adjustSelectionForRemoteUpdate("Hello", "Hello!", 5, 5);
    assert.deepStrictEqual(afterAtEnd, { selectionStart: 5, selectionEnd: 5 });

    // Remote delete spanning across current selection collapses cleanly to edit point
    const afterDeleteOverlap = adjustSelectionForRemoteUpdate("ABCDEF", "AF", 1, 5);
    assert.deepStrictEqual(afterDeleteOverlap, { selectionStart: 1, selectionEnd: 1 });

    // Remote replacement of emoji + newline before caret adjusts exact UTF-16 offset
    const prev = "A\nB😀C";
    const next = "A\n🚀C";
    // "B😀" (3 UTF-16 units) replaced with "🚀" (2 UTF-16 units): delta = -1
    const afterMixed = adjustSelectionForRemoteUpdate(prev, next, prev.length, prev.length);
    assert.deepStrictEqual(afterMixed, {
      selectionStart: next.length,
      selectionEnd: next.length
    });
  });
});
