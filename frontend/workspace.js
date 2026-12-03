/**
 * WEAVER — Workspace Filtering, Sorting & Document Action Helpers
 *
 * Pure functions operating on persisted document metadata records without
 * mutating records or interfering with active CRDT / WebSocket sessions.
 */

import { MAX_TITLE_LENGTH } from "./document-store.js";

export const SORT_MODES = Object.freeze({
  UPDATED_DESC: "updated_desc",
  TITLE_ASC: "title_asc"
});

export const DEFAULT_SORT_MODE = SORT_MODES.UPDATED_DESC;
export const DEFAULT_RECENT_LIMIT = 5;

/**
 * Filters documents by case-insensitive title match.
 * Empty / whitespace-only queries restore the full collection without mutating inputs.
 * @param {Array<any>} docs
 * @param {string} [query=""]
 * @returns {Array<any>}
 */
export function filterDocumentsByTitle(docs, query = "") {
  if (!Array.isArray(docs)) return [];
  const normalizedQuery = typeof query === "string" ? query.trim().toLowerCase() : "";
  if (normalizedQuery.length === 0) {
    return [...docs];
  }
  return docs.filter((doc) => {
    const title = typeof doc?.title === "string" ? doc.title.toLowerCase() : "";
    return title.includes(normalizedQuery);
  });
}

/**
 * Returns a sorted shallow copy of documents according to the requested mode.
 * Supports `"updated_desc"` (most recently modified) and `"title_asc"` (alphabetical).
 * @param {Array<any>} docs
 * @param {string} [sortMode=DEFAULT_SORT_MODE]
 * @returns {Array<any>}
 */
export function sortDocuments(docs, sortMode = DEFAULT_SORT_MODE) {
  if (!Array.isArray(docs)) return [];
  const copy = [...docs];
  if (sortMode === SORT_MODES.TITLE_ASC) {
    copy.sort((a, b) => {
      const titleA = typeof a?.title === "string" ? a.title : "";
      const titleB = typeof b?.title === "string" ? b.title : "";
      const cmp = titleA.localeCompare(titleB, undefined, { sensitivity: "base" });
      if (cmp !== 0) return cmp;
      const caseCmp = titleA.localeCompare(titleB);
      if (caseCmp !== 0) return caseCmp;
      if ((b?.updatedAt ?? 0) !== (a?.updatedAt ?? 0)) {
        return (b?.updatedAt ?? 0) - (a?.updatedAt ?? 0);
      }
      return String(a?.id ?? "").localeCompare(String(b?.id ?? ""));
    });
    return copy;
  }

  copy.sort((a, b) => {
    if ((b?.updatedAt ?? 0) !== (a?.updatedAt ?? 0)) {
      return (b?.updatedAt ?? 0) - (a?.updatedAt ?? 0);
    }
    if ((b?.createdAt ?? 0) !== (a?.createdAt ?? 0)) {
      return (b?.createdAt ?? 0) - (a?.createdAt ?? 0);
    }
    return String(a?.id ?? "").localeCompare(String(b?.id ?? ""));
  });
  return copy;
}

/**
 * Selects the most recently modified documents ordered by `updatedAt` descending.
 * @param {Array<any>} docs
 * @param {number} [limit=DEFAULT_RECENT_LIMIT]
 * @returns {Array<any>}
 */
export function getRecentDocuments(docs, limit = DEFAULT_RECENT_LIMIT) {
  if (!Array.isArray(docs) || limit <= 0) return [];
  return sortDocuments(docs, SORT_MODES.UPDATED_DESC).slice(0, limit);
}

/**
 * Validates and normalizes an explicit document rename request.
 * Rejects blank or whitespace-only titles rather than silently replacing existing names.
 * @param {any} rawTitle
 * @returns {{ ok: boolean, title: string | null, error: string | null }}
 */
export function validateExplicitRename(rawTitle) {
  if (typeof rawTitle !== "string") {
    return { ok: false, title: null, error: "Title must be text." };
  }
  const cleaned = rawTitle.replace(/[\r\n\t]+/g, " ").trim().slice(0, MAX_TITLE_LENGTH).trim();
  if (cleaned.length === 0) {
    return { ok: false, title: null, error: "Document title cannot be blank." };
  }
  return { ok: true, title: cleaned, error: null };
}

/**
 * Builds a clean default title for a duplicated document while honoring `MAX_TITLE_LENGTH`.
 * @param {string} sourceTitle
 * @returns {string}
 */
export function buildDuplicateTitle(sourceTitle) {
  const base =
    typeof sourceTitle === "string" && sourceTitle.trim().length > 0
      ? sourceTitle.trim()
      : "Untitled document";
  const suffix = " (copy)";
  if (base.length + suffix.length <= MAX_TITLE_LENGTH) {
    return `${base}${suffix}`;
  }
  return `${base.slice(0, MAX_TITLE_LENGTH - suffix.length).trimEnd()}${suffix}`;
}

export const HOME_CARD_COLORS = Object.freeze([
  "blue",
  "sage",
  "lavender",
  "peach",
  "yellow",
  "rose"
]);

function hashDocumentId(docId) {
  const text = typeof docId === "string" ? docId : String(docId ?? "");
  let hash = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return hash >>> 0;
}

/**
 * Deterministically assigns each document in `docs` a pastel colour key from
 * `HOME_CARD_COLORS` based on its `id`, probing forward across the 6-colour
 * palette so visible neighbouring cards do not share the same colour.
 *
 * @param {Array<any>} docs
 * @returns {Map<string, string>} Map of `doc.id` -> pastel colour name
 */
export function assignDocumentCardColors(docs) {
  const assignments = new Map();
  if (!Array.isArray(docs) || docs.length === 0) {
    return assignments;
  }

  const paletteSize = HOME_CARD_COLORS.length;
  const usedInCycle = new Set();
  let prevIndex = -1;

  for (const doc of docs) {
    if (!doc || typeof doc.id !== "string" || doc.id.length === 0) {
      continue;
    }
    if (usedInCycle.size >= paletteSize) {
      usedInCycle.clear();
    }

    const baseIndex = hashDocumentId(doc.id) % paletteSize;
    let chosenIndex = baseIndex;

    if (usedInCycle.has(chosenIndex) || chosenIndex === prevIndex) {
      for (let offset = 1; offset < paletteSize; offset += 1) {
        const candidate = (baseIndex + offset) % paletteSize;
        if (!usedInCycle.has(candidate) && candidate !== prevIndex) {
          chosenIndex = candidate;
          break;
        }
      }
    }

    usedInCycle.add(chosenIndex);
    prevIndex = chosenIndex;
    assignments.set(doc.id, HOME_CARD_COLORS[chosenIndex]);
  }

  return assignments;
}
