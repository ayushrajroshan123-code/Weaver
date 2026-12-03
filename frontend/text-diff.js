/**
 * WEAVER — Code-Point-Aware Text Diff & Cursor Helpers
 *
 * Computes minimal single-range edits between two plain-text states using
 * Unicode code points so surrogate pairs (e.g. emojis) are never split, and
 * applies those edits to ReplicaSession via delete() and insert().
 */

/**
 * Computes a single contiguous common-prefix / common-suffix diff in Unicode
 * code-point coordinates.
 *
 * @param {string} prevText
 * @param {string} nextText
 * @returns {{ start: number, deleteCount: number, insertText: string }}
 */
export function diffCodePoints(prevText, nextText) {
  if (typeof prevText !== "string" || typeof nextText !== "string") {
    throw new TypeError("prevText and nextText must be strings");
  }
  if (prevText === nextText) {
    return { start: 0, deleteCount: 0, insertText: "" };
  }

  const prev = Array.from(prevText);
  const next = Array.from(nextText);

  let prefix = 0;
  const minLen = Math.min(prev.length, next.length);
  while (prefix < minLen && prev[prefix] === next[prefix]) {
    prefix += 1;
  }

  let prevEnd = prev.length;
  let nextEnd = next.length;
  while (
    prevEnd > prefix &&
    nextEnd > prefix &&
    prev[prevEnd - 1] === next[nextEnd - 1]
  ) {
    prevEnd -= 1;
    nextEnd -= 1;
  }

  return {
    start: prefix,
    deleteCount: prevEnd - prefix,
    insertText: next.slice(prefix, nextEnd).join("")
  };
}

/**
 * Diffs `prevText` -> `nextText` and applies the resulting deletes and inserts
 * to `replica` using its visible code-point index API.
 *
 * @param {{ delete: (index: number) => any, insert: (index: number, text: string) => any[] }} replica
 * @param {string} prevText
 * @param {string} nextText
 * @returns {boolean} True if at least one CRDT operation was generated.
 */
export function applyTextDiff(replica, prevText, nextText) {
  const { start, deleteCount, insertText } = diffCodePoints(prevText, nextText);
  if (deleteCount === 0 && insertText.length === 0) {
    return false;
  }

  for (let i = 0; i < deleteCount; i += 1) {
    replica.delete(start);
  }
  if (insertText.length > 0) {
    replica.insert(start, insertText);
  }
  return true;
}

/**
 * Best-effort adjustment of a textarea's UTF-16 selection range when a remote
 * CRDT operation updates the document text from `prevText` to `nextText`.
 *
 * @param {string} prevText
 * @param {string} nextText
 * @param {number} selectionStart
 * @param {number} selectionEnd
 * @returns {{ selectionStart: number, selectionEnd: number }}
 */
export function adjustSelectionForRemoteUpdate(prevText, nextText, selectionStart, selectionEnd) {
  if (prevText === nextText) {
    return { selectionStart, selectionEnd };
  }

  const { start, deleteCount, insertText } = diffCodePoints(prevText, nextText);
  const prevCps = Array.from(prevText);

  const utf16Start = prevCps.slice(0, start).join("").length;
  const utf16Deleted = prevCps.slice(start, start + deleteCount).join("").length;
  const utf16Inserted = insertText.length;
  const delta = utf16Inserted - utf16Deleted;

  const shiftPos = (pos) => {
    if (pos <= utf16Start) {
      return pos;
    }
    if (pos >= utf16Start + utf16Deleted) {
      return pos + delta;
    }
    return utf16Start + utf16Inserted;
  };

  const clamp = (pos) => Math.max(0, Math.min(nextText.length, pos));

  return {
    selectionStart: clamp(shiftPos(selectionStart)),
    selectionEnd: clamp(shiftPos(selectionEnd))
  };
}

/**
 * Returns the Unicode code-point count of a string.
 * @param {string} text
 * @returns {number}
 */
export function countCodePoints(text) {
  return Array.from(text).length;
}

/**
 * Returns the whitespace-delimited word count of a string.
 * @param {string} text
 * @returns {number}
 */
export function countWords(text) {
  const trimmed = text.trim();
  if (trimmed.length === 0) {
    return 0;
  }
  return trimmed.split(/\s+/).length;
}
