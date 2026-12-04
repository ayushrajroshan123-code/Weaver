/**
 * WEAVER — Collaboration Experience Helpers
 *
 * Pure protocol-accurate connection/sync state descriptors, snapshot divergence
 * compatibility checking (preventing silent offline data loss), room-joining
 * resolution helpers, invite URL parsing/building, and honest Clipboard wrapping.
 */

import { RGADocument } from "../core/rga.js";
import { isValidDocumentRoomId } from "./document-store.js";

/**
 * Checks whether `localSnapshot` is safely contained within `remoteSnapshot`
 * (every local node, tombstone deletion, and pending item is already reflected
 * in `remoteSnapshot` without invariant conflicts).
 *
 * When `false`, applying `remoteSnapshot` in place would silently discard
 * divergent local edits.
 *
 * @param {any} localSnapshot
 * @param {any} remoteSnapshot
 * @returns {{
 *   compatible: boolean,
 *   reason: string,
 *   identical: boolean,
 *   localNodeCount: number,
 *   remoteNodeCount: number,
 *   remoteText: string
 * }}
 */
export function checkSnapshotCompatibility(localSnapshot, remoteSnapshot, options = {}) {
  if (!localSnapshot || typeof localSnapshot !== "object") {
    throw new TypeError("localSnapshot must be an object");
  }
  if (!remoteSnapshot || typeof remoteSnapshot !== "object") {
    throw new TypeError("remoteSnapshot must be an object");
  }

  const unackedInsertByKey = new Map();
  const unackedDeleteTargets = new Set();
  if (Array.isArray(options?.unacknowledgedOps)) {
    for (const env of options.unacknowledgedOps) {
      if (!env || typeof env !== "object" || !env.op) continue;
      if (env.op.type === "insert" && env.op.id) {
        unackedInsertByKey.set(`${env.op.id.counter}:${env.op.id.siteId}`, env.op);
      } else if (env.op.type === "delete" && typeof env.op.targetId === "string") {
        unackedDeleteTargets.add(env.op.targetId);
      }
    }
  }

  // Validate remote snapshot cleanly via RGADocument and compute visible remote text
  const remoteChecker = new RGADocument("_compat-remote");
  remoteChecker.importSnapshot(remoteSnapshot);
  const remoteText = remoteChecker.getText();

  const localNodes = Array.isArray(localSnapshot.nodes) ? localSnapshot.nodes : [];
  const localPendingOps = Array.isArray(localSnapshot.pendingOperations)
    ? localSnapshot.pendingOperations
    : [];
  const localPendingDels = Array.isArray(localSnapshot.pendingDeletions)
    ? localSnapshot.pendingDeletions
    : [];

  const remoteNodes = Array.isArray(remoteSnapshot.nodes) ? remoteSnapshot.nodes : [];
  const remotePendingOps = Array.isArray(remoteSnapshot.pendingOperations)
    ? remoteSnapshot.pendingOperations
    : [];
  const remotePendingDels = Array.isArray(remoteSnapshot.pendingDeletions)
    ? remoteSnapshot.pendingDeletions
    : [];

  const isLocalEmpty =
    localNodes.length === 0 &&
    localPendingOps.length === 0 &&
    localPendingDels.length === 0 &&
    (localSnapshot.counter ?? 0) === 0;

  if (isLocalEmpty) {
    return {
      compatible: true,
      reason: "local_empty",
      identical: remoteNodes.length === 0 && remotePendingOps.length === 0 && remotePendingDels.length === 0,
      localNodeCount: 0,
      remoteNodeCount: remoteNodes.length,
      remoteText
    };
  }

  const remoteByKey = new Map();
  for (const rn of remoteNodes) {
    remoteByKey.set(`${rn.id.counter}:${rn.id.siteId}`, rn);
  }

  for (const ln of localNodes) {
    const key = `${ln.id.counter}:${ln.id.siteId}`;
    const rn = remoteByKey.get(key);
    if (!rn) {
      const unackedOp = unackedInsertByKey.get(key);
      if (unackedOp && unackedOp.originId === ln.originId && unackedOp.value === ln.value) {
        if (!ln.deleted || unackedDeleteTargets.has(key)) {
          continue;
        }
        return {
          compatible: false,
          reason: "local_unshared_deletions",
          identical: false,
          localNodeCount: localNodes.length,
          remoteNodeCount: remoteNodes.length,
          remoteText
        };
      }
      return {
        compatible: false,
        reason: "local_unshared_nodes",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
    if (rn.originId !== ln.originId || rn.value !== ln.value) {
      return {
        compatible: false,
        reason: "invariant_mismatch",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
    if (ln.deleted && !rn.deleted && !unackedDeleteTargets.has(key)) {
      return {
        compatible: false,
        reason: "local_unshared_deletions",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
  }

  const remotePendingOpsByKey = new Map();
  for (const op of remotePendingOps) {
    remotePendingOpsByKey.set(`${op.id.counter}:${op.id.siteId}`, op);
  }
  for (const op of localPendingOps) {
    const key = `${op.id.counter}:${op.id.siteId}`;
    const target = remoteByKey.get(key) || remotePendingOpsByKey.get(key);
    if (!target) {
      const unackedOp = unackedInsertByKey.get(key);
      if (unackedOp && unackedOp.originId === op.originId && unackedOp.value === op.value) {
        continue;
      }
      return {
        compatible: false,
        reason: "local_pending_operations",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
    if (target.originId !== op.originId || target.value !== op.value) {
      return {
        compatible: false,
        reason: "invariant_mismatch",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
  }

  const remotePendingDelSet = new Set(remotePendingDels);
  for (const targetId of localPendingDels) {
    const rn = remoteByKey.get(targetId);
    const resolvedRemotely = rn && rn.deleted === true;
    if (!resolvedRemotely && !remotePendingDelSet.has(targetId) && !unackedDeleteTargets.has(targetId)) {
      return {
        compatible: false,
        reason: "local_pending_deletions",
        identical: false,
        localNodeCount: localNodes.length,
        remoteNodeCount: remoteNodes.length,
        remoteText
      };
    }
  }

  let remoteMatchesAllTombstones = remoteNodes.length === localNodes.length;
  if (remoteMatchesAllTombstones) {
    const localByKey = new Map(localNodes.map((n) => [`${n.id.counter}:${n.id.siteId}`, n]));
    for (const rn of remoteNodes) {
      const key = `${rn.id.counter}:${rn.id.siteId}`;
      const ln = localByKey.get(key);
      if (!ln || Boolean(ln.deleted) !== Boolean(rn.deleted)) {
        remoteMatchesAllTombstones = false;
        break;
      }
    }
  }

  const identical =
    remoteMatchesAllTombstones &&
    remotePendingOps.length === localPendingOps.length &&
    remotePendingDels.length === localPendingDels.length &&
    (remoteSnapshot.counter ?? 0) === (localSnapshot.counter ?? 0);

  return {
    compatible: true,
    reason: identical ? "exact_match" : "safe_fast_forward",
    identical,
    localNodeCount: localNodes.length,
    remoteNodeCount: remoteNodes.length,
    remoteText
  };
}

/**
 * Validates and normalizes user-provided room input for joining a room.
 * @param {any} rawRoomId
 * @returns {{ ok: boolean, roomId: string | null, error: string | null }}
 */
export function normalizeJoinRoomInput(rawRoomId) {
  if (typeof rawRoomId !== "string") {
    return { ok: false, roomId: null, error: "Enter a room ID to join." };
  }
  const trimmed = rawRoomId.trim();
  if (!isValidDocumentRoomId(trimmed)) {
    return {
      ok: false,
      roomId: null,
      error: "Room ID must be 1–128 characters without line breaks."
    };
  }
  return { ok: true, roomId: trimmed, error: null };
}

/**
 * Finds local documents associated with a target collaboration `roomId`, ordered most recent first.
 * @param {Array<any>} documents
 * @param {string} roomId
 * @returns {Array<any>}
 */
export function findDocumentsForRoom(documents, roomId) {
  if (!Array.isArray(documents) || typeof roomId !== "string") {
    return [];
  }
  return documents
    .filter((d) => d && d.roomId === roomId)
    .sort((a, b) => (b.updatedAt ?? 0) - (a.updatedAt ?? 0));
}

/**
 * Builds a clean shareable invite URL containing `?room=ROOM_ID`.
 * @param {string} baseUrl
 * @param {string} roomId
 * @returns {string}
 */
export function buildRoomInviteUrl(baseUrl, roomId) {
  const normalized = normalizeJoinRoomInput(roomId);
  if (!normalized.ok) {
    throw new TypeError(normalized.error);
  }
  const url = new URL(baseUrl);
  url.search = "";
  url.hash = "";
  url.searchParams.set("room", normalized.roomId);
  return url.toString();
}

/**
 * Parses an optional `?room=ROOM_ID` parameter from an invite URL or search query string.
 * @param {string} urlOrSearch
 * @returns {{ hasInvite: boolean, valid: boolean, roomId: string | null, error: string | null }}
 */
export function parseInviteRoomFromUrl(urlOrSearch) {
  if (typeof urlOrSearch !== "string" || urlOrSearch.length === 0) {
    return { hasInvite: false, valid: false, roomId: null, error: null };
  }

  let searchParams;
  try {
    if (urlOrSearch.startsWith("?") || !urlOrSearch.includes("://")) {
      const cleaned = urlOrSearch.startsWith("?") ? urlOrSearch : `?${urlOrSearch}`;
      searchParams = new URLSearchParams(cleaned);
    } else {
      searchParams = new URL(urlOrSearch).searchParams;
    }
  } catch {
    return { hasInvite: false, valid: false, roomId: null, error: null };
  }

  if (!searchParams.has("room")) {
    return { hasInvite: false, valid: false, roomId: null, error: null };
  }

  const rawRoom = searchParams.get("room") ?? "";
  const validated = normalizeJoinRoomInput(rawRoom);
  if (!validated.ok) {
    return {
      hasInvite: true,
      valid: false,
      roomId: null,
      error: `Invite link contains an invalid room ID: ${validated.error}`
    };
  }

  return {
    hasInvite: true,
    valid: true,
    roomId: validated.roomId,
    error: null
  };
}

/**
 * Copies text using the Clipboard API and reports honest success or failure.
 * @param {string} text
 * @param {{ writeText?: (value: string) => Promise<void> } | null} [clipboard]
 * @returns {Promise<{ ok: boolean, error: string | null }>}
 */
export async function copyTextToClipboard(text, clipboard = globalThis.navigator?.clipboard) {
  if (typeof text !== "string" || text.length === 0) {
    return { ok: false, error: "Nothing available to copy." };
  }
  if (!clipboard || typeof clipboard.writeText !== "function") {
    return {
      ok: false,
      error: "Clipboard access is unavailable in this browser context. Copy the value manually."
    };
  }
  try {
    await clipboard.writeText(text);
    return { ok: true, error: null };
  } catch (err) {
    return {
      ok: false,
      error: err?.message
        ? `Unable to copy to clipboard (${err.message}). Copy manually.`
        : "Unable to copy to clipboard. Copy manually."
    };
  }
}

/**
 * Maps IndexedDB local autosave state into honest browser-persistence labels.
 * Kept strictly independent from WebSocket collaboration state.
 * @param {{
 *   state: "saving" | "saved" | "error",
 *   detail?: string
 * }} params
 * @returns {{
 *   label: string,
 *   title: string,
 *   isError: boolean
 * }}
 */
export function describeLocalSaveStatus({ state, detail = "" } = {}) {
  switch (state) {
    case "saving":
      return {
        label: "Saving…",
        title: detail || "Saving changes locally to this browser…",
        isError: false
      };
    case "error":
      return {
        label: "Save error",
        title: detail
          ? `Local save error: ${detail}`
          : "Unable to save changes locally in this browser.",
        isError: true
      };
    case "saved":
    default:
      return {
        label: "Saved to browser",
        title: detail || "Saved locally in this browser (IndexedDB); does not confirm server delivery.",
        isError: false
      };
  }
}

/**
 * Maps protocol state into honest UI connection & room-session readouts.
 * Does not claim continuous per-edit synchronization or durable server acks.
 * @param {{
 *   phase: "disconnected" | "connecting" | "connected" | "synchronizing" | "synchronized" | "error" | "conflict",
 *   roomId?: string,
 *   siteId?: string,
 *   soloAtJoin?: boolean,
 *   detail?: string
 * }} params
 * @returns {{
 *   badgeState: string,
 *   badgeLabel: string,
 *   connectionText: string,
 *   syncText: string,
 *   explanation: string,
 *   isError: boolean
 * }}
 */
export function describeCollaborationStatus({
  phase,
  roomId = "",
  siteId = "",
  soloAtJoin = false,
  detail = ""
}) {
  switch (phase) {
    case "connecting":
      return {
        badgeState: "connecting",
        badgeLabel: "Connecting",
        connectionText: "Connecting",
        syncText: "Opening connection…",
        explanation: detail || "Opening WebSocket connection to collaboration server…",
        isError: false
      };
    case "connected":
      return {
        badgeState: "connecting",
        badgeLabel: "Connected",
        connectionText: "Connected",
        syncText: "Joining room…",
        explanation: detail || `WebSocket open; joining room "${roomId}"…`,
        isError: false
      };
    case "synchronizing":
      return {
        badgeState: "synchronizing",
        badgeLabel: "Synchronizing",
        connectionText: "Connected",
        syncText: "Synchronizing snapshot…",
        explanation:
          detail || `Connected to room "${roomId}"; downloading initial document snapshot from an active peer…`,
        isError: false
      };
    case "synchronized":
      return {
        badgeState: "connected",
        badgeLabel: "Connected",
        connectionText: "Connected",
        syncText: soloAtJoin ? "Joined room (no other active peers)" : "Room joined (live relay)",
        explanation:
          detail ||
          (soloAtJoin
            ? `Connected to "${roomId}" as "${siteId}". No other active peer was present at join; local edits save in this browser.`
            : `Connected to "${roomId}" as "${siteId}". Initial join complete; live edits relay while connected (operation acknowledgements are not tracked).`),
        isError: false
      };
    case "conflict":
      return {
        badgeState: "error",
        badgeLabel: "Offline conflict",
        connectionText: "Disconnected",
        syncText: "Paused — local edits differ from room",
        explanation:
          detail ||
          "Local document has offline edits not present in the active room. Connection stopped safely without discarding local changes.",
        isError: true
      };
    case "error":
      return {
        badgeState: "error",
        badgeLabel: "Connection error",
        connectionText: "Connection error",
        syncText: "Offline (local edits save to browser)",
        explanation:
          detail || "Collaboration server unreachable. Changes continue saving to this browser and you can reconnect later.",
        isError: true
      };
    case "disconnected":
    default:
      return {
        badgeState: "disconnected",
        badgeLabel: "Disconnected",
        connectionText: "Disconnected",
        syncText: "Offline (local edits save to browser)",
        explanation:
          detail || "Disconnected from collaboration. Changes continue saving only to this browser.",
        isError: false
      };
  }
}

/**
 * Resolves the default WebSocket endpoint URL.
 * Uses explicit `VITE_WS_URL` when configured. Only falls back to port 8080 on
 * local development/loopback origins so production builds never silently
 * target an invalid `wss://<frontend-host>:8080` endpoint.
 *
 * @param {{
 *   env?: { VITE_WS_URL?: string, PROD?: boolean },
 *   location?: { hostname?: string, protocol?: string }
 * }} [options]
 * @returns {string}
 */
export function resolveDefaultWsUrl({
  env = {},
  location = globalThis.window?.location
} = {}) {
  const rawHost = typeof location?.hostname === "string" ? location.hostname.trim() : "";
  const isLoopback =
    rawHost === "" || rawHost === "localhost" || rawHost === "127.0.0.1" || rawHost === "::1";
  const isHttps = location?.protocol === "https:";
  const requireWss = isHttps || (env?.PROD === true && !isLoopback);

  const configured = typeof env?.VITE_WS_URL === "string" ? env.VITE_WS_URL.trim() : "";
  if (configured.length > 0) {
    let parsedUrl;
    try {
      parsedUrl = new URL(configured);
    } catch {
      return "";
    }
    if (parsedUrl.protocol !== "ws:" && parsedUrl.protocol !== "wss:") {
      return "";
    }
    if (requireWss && parsedUrl.protocol !== "wss:") {
      return "";
    }
    return configured;
  }

  if (env?.PROD === true && !isLoopback) {
    return "";
  }

  const host = !rawHost || rawHost === "localhost" ? "127.0.0.1" : rawHost;
  const protocol = isHttps ? "wss:" : "ws:";
  return `${protocol}//${host}:8080`;
}
