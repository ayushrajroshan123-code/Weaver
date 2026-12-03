import { test, describe } from "node:test";
import assert from "node:assert/strict";
import {
  isMacPlatform,
  formatShortcutHint,
  matchGlobalShortcut,
  filterCommands,
  stepSelectedIndex
} from "../frontend/command-palette.js";

const SAMPLE_COMMANDS = [
  { id: "new-document", label: "New document", keywords: ["create", "blank", "write"] },
  { id: "go-recent", label: "Go to Recent", keywords: ["home", "cards"] },
  { id: "go-documents", label: "Go to Documents", keywords: ["library", "list", "files"] },
  { id: "search-documents", label: "Search documents", keywords: ["find", "filter"] },
  { id: "toggle-sidebar", label: "Toggle sidebar", keywords: ["collapse", "expand", "navigation"] }
];

describe("Command Palette & Keyboard Shortcut Helpers", () => {
  test("1. isMacPlatform and formatShortcutHint detect platform cleanly", () => {
    assert.strictEqual(isMacPlatform({ platform: "MacIntel" }), true);
    assert.strictEqual(isMacPlatform({ userAgentData: { platform: "macOS" } }), true);
    assert.strictEqual(isMacPlatform({ platform: "Win32" }), false);
    assert.strictEqual(isMacPlatform({ platform: "Linux x86_64" }), false);
    assert.strictEqual(isMacPlatform(null), false);

    assert.strictEqual(formatShortcutHint("K", true), "⌘K");
    assert.strictEqual(formatShortcutHint("K", false), "Ctrl+K");
    assert.strictEqual(formatShortcutHint("\\", true), "⌘\\");
    assert.strictEqual(formatShortcutHint("\\", false), "Ctrl+\\");
  });

  test("2. matchGlobalShortcut handles Ctrl/Cmd+K and Ctrl/Cmd+\\ without interfering with typing or IME", () => {
    // Windows/Linux Ctrl+K and Ctrl+\
    assert.strictEqual(
      matchGlobalShortcut({ key: "k", ctrlKey: true, metaKey: false, altKey: false, shiftKey: false }, false),
      "open-command-palette"
    );
    assert.strictEqual(
      matchGlobalShortcut({ key: "K", ctrlKey: true, metaKey: false, altKey: false, shiftKey: false }, false),
      "open-command-palette"
    );
    assert.strictEqual(
      matchGlobalShortcut({ key: "\\", code: "Backslash", ctrlKey: true, metaKey: false }, false),
      "toggle-sidebar"
    );

    // macOS Cmd+K and Cmd+\
    assert.strictEqual(
      matchGlobalShortcut({ key: "k", metaKey: true, ctrlKey: false }, true),
      "open-command-palette"
    );
    assert.strictEqual(
      matchGlobalShortcut({ key: "\\", metaKey: true, ctrlKey: false }, true),
      "toggle-sidebar"
    );

    // Rejects wrong-platform modifier, extra modifiers, ordinary typing, and IME composition
    assert.strictEqual(matchGlobalShortcut({ key: "k", metaKey: true, ctrlKey: false }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "k", ctrlKey: true, metaKey: false }, true), null);
    assert.strictEqual(matchGlobalShortcut({ key: "k", ctrlKey: true, shiftKey: true }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "k", ctrlKey: true, altKey: true }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "k", ctrlKey: true, isComposing: true }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "k" }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "c", ctrlKey: true }, false), null);
    assert.strictEqual(matchGlobalShortcut({ key: "f", ctrlKey: true }, false), null);
  });

  test("3. filterCommands returns existing workspace commands and ranks matches cleanly", () => {
    assert.strictEqual(filterCommands(SAMPLE_COMMANDS, "").length, 5);
    assert.strictEqual(filterCommands(SAMPLE_COMMANDS, "   ").length, 5);

    const docMatches = filterCommands(SAMPLE_COMMANDS, "doc");
    assert.deepStrictEqual(
      docMatches.map((c) => c.id),
      ["new-document", "go-documents", "search-documents"]
    );

    const searchMatches = filterCommands(SAMPLE_COMMANDS, "find");
    assert.deepStrictEqual(
      searchMatches.map((c) => c.id),
      ["search-documents"]
    );

    const goMatches = filterCommands(SAMPLE_COMMANDS, "go to");
    assert.deepStrictEqual(
      goMatches.map((c) => c.id),
      ["go-recent", "go-documents"]
    );

    assert.deepStrictEqual(filterCommands(SAMPLE_COMMANDS, "settings"), []);
  });

  test("4. stepSelectedIndex wraps cleanly across bounds and handles empty lists", () => {
    assert.strictEqual(stepSelectedIndex(0, 1, 5), 1);
    assert.strictEqual(stepSelectedIndex(4, 1, 5), 0);
    assert.strictEqual(stepSelectedIndex(0, -1, 5), 4);
    assert.strictEqual(stepSelectedIndex(2, -1, 5), 1);
    assert.strictEqual(stepSelectedIndex(-1, 1, 5), 0);
    assert.strictEqual(stepSelectedIndex(-1, -1, 5), 4);
    assert.strictEqual(stepSelectedIndex(0, 1, 0), -1);
  });
});
