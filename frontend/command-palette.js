/**
 * WEAVER — Command Palette & Keyboard Shortcut Helpers
 *
 * Pure helpers for platform modifier detection, shortcut matching,
 * command filtering, and keyboard selection navigation.
 */

/**
 * Detects whether the current runtime environment is Apple/macOS.
 * @param {{ userAgentData?: { platform?: string }, platform?: string, userAgent?: string } | null} [nav]
 * @returns {boolean}
 */
export function isMacPlatform(nav = globalThis.navigator) {
  if (!nav || typeof nav !== "object") {
    return false;
  }
  const platformHint =
    nav.userAgentData?.platform ?? nav.platform ?? nav.userAgent ?? "";
  return /mac|iphone|ipad|ipod/i.test(String(platformHint));
}

/**
 * Formats a key combination for display using Cmd on macOS and Ctrl elsewhere.
 * @param {string} keyLabel
 * @param {boolean} isMac
 * @returns {string}
 */
export function formatShortcutHint(keyLabel, isMac) {
  return isMac ? `⌘${keyLabel}` : `Ctrl+${keyLabel}`;
}

/**
 * Matches global application shortcuts without intercepting browser chords or IME composition.
 * Supported shortcuts:
 * - Ctrl+K / Cmd+K -> "open-command-palette"
 * - Ctrl+\ / Cmd+\ -> "toggle-sidebar"
 *
 * @param {{
 *   key?: string,
 *   code?: string,
 *   ctrlKey?: boolean,
 *   metaKey?: boolean,
 *   altKey?: boolean,
 *   shiftKey?: boolean,
 *   isComposing?: boolean
 * }} event
 * @param {boolean} isMac
 * @returns {"open-command-palette" | "toggle-sidebar" | null}
 */
export function matchGlobalShortcut(event, isMac) {
  if (!event || event.isComposing) {
    return null;
  }
  if (event.altKey || event.shiftKey) {
    return null;
  }

  const hasPrimaryModifier = isMac
    ? Boolean(event.metaKey) && !event.ctrlKey
    : Boolean(event.ctrlKey) && !event.metaKey;

  if (!hasPrimaryModifier) {
    return null;
  }

  const key = typeof event.key === "string" ? event.key : "";
  if (key.toLowerCase() === "k") {
    return "open-command-palette";
  }

  if (key === "\\" || event.code === "Backslash") {
    return "toggle-sidebar";
  }

  return null;
}

/**
 * Filters commands case-insensitively against label and optional keywords.
 * Prefix matches are ranked ahead of substring/keyword matches while preserving order within tiers.
 *
 * @template {{ id: string, label: string, keywords?: string[] }} T
 * @param {T[]} commands
 * @param {string} rawQuery
 * @returns {T[]}
 */
export function filterCommands(commands, rawQuery = "") {
  if (!Array.isArray(commands)) {
    return [];
  }
  const query = typeof rawQuery === "string" ? rawQuery.trim().toLowerCase() : "";
  if (query.length === 0) {
    return [...commands];
  }

  const prefixMatches = [];
  const otherMatches = [];

  for (const cmd of commands) {
    if (!cmd || typeof cmd.label !== "string") continue;
    const labelLower = cmd.label.toLowerCase();
    if (labelLower.startsWith(query)) {
      prefixMatches.push(cmd);
      continue;
    }
    const keywordsText = Array.isArray(cmd.keywords) ? cmd.keywords.join(" ").toLowerCase() : "";
    if (labelLower.includes(query) || keywordsText.includes(query)) {
      otherMatches.push(cmd);
    }
  }

  return [...prefixMatches, ...otherMatches];
}

/**
 * Steps the active command index up or down with wrap-around.
 * Returns -1 if count <= 0.
 *
 * @param {number} currentIndex
 * @param {1 | -1} delta
 * @param {number} count
 * @returns {number}
 */
export function stepSelectedIndex(currentIndex, delta, count) {
  if (!Number.isInteger(count) || count <= 0) {
    return -1;
  }
  if (!Number.isInteger(currentIndex) || currentIndex < 0 || currentIndex >= count) {
    return delta >= 0 ? 0 : count - 1;
  }
  return (currentIndex + delta + count) % count;
}
