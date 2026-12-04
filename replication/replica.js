/**
 * WEAVER — Replication Layer: ReplicaSession
 *
 * Wraps an RGADocument instance to capture locally generated CRDT operations
 * as replication envelopes, dispatch them via a transport adapter, receive
 * remote envelopes, and track exchange statistics without coupling the CRDT
 * core to any specific transport mechanism.
 */

import { RGADocument } from "../core/rga.js";

export const DEFAULT_MAX_BATCH_OPS = 128;
export const DEFAULT_MAX_BATCH_BYTES = 49152;
export const DEFAULT_MAX_IN_FLIGHT_BATCHES = 4;
export const DEFAULT_MAX_TRACKED_ACKED_OP_IDS = 2048;
export const REPLICATION_STATE_SCHEMA_VERSION = 1;
const DEFAULT_MAX_PENDING_OPS = 50000;
const BATCH_WRAPPER_OVERHEAD_BYTES = 192;
const MAX_SITE_OR_OP_ID_LENGTH = 128;
const CANONICAL_NODE_KEY_RE = /^([1-9]\d*):[^:]+$/;
const textEncoder = new TextEncoder();

function hasValidInsertCausality(op) {
  const selfKey = `${op.id.counter}:${op.id.siteId}`;
  if (op.originId === selfKey) {
    return false;
  }
  if (op.originId !== "ROOT") {
    const match = CANONICAL_NODE_KEY_RE.exec(op.originId);
    if (!match) {
      return false;
    }
    const originCounter = Number(match[1]);
    if (!Number.isSafeInteger(originCounter) || op.id.counter <= originCounter) {
      return false;
    }
  }
  return true;
}

function isValidSiteIdString(siteId) {
  return (
    typeof siteId === "string" &&
    siteId.length > 0 &&
    siteId.length <= MAX_SITE_OR_OP_ID_LENGTH &&
    !siteId.includes(":")
  );
}

function isValidPersistedEnvelope(envelope, expectedSiteId) {
  if (!envelope || typeof envelope !== "object" || Array.isArray(envelope)) {
    return false;
  }
  if (
    typeof envelope.opId !== "string" ||
    envelope.opId.length === 0 ||
    envelope.opId.length > MAX_SITE_OR_OP_ID_LENGTH
  ) {
    return false;
  }
  if (envelope.fromSiteId !== expectedSiteId) {
    return false;
  }
  if (typeof envelope.seq !== "number" || !Number.isSafeInteger(envelope.seq) || envelope.seq <= 0) {
    return false;
  }
  const op = envelope.op;
  if (!op || typeof op !== "object" || Array.isArray(op)) {
    return false;
  }
  if (op.type === "insert") {
    if (!op.id || typeof op.id !== "object" || Array.isArray(op.id)) return false;
    if (typeof op.id.counter !== "number" || !Number.isSafeInteger(op.id.counter) || op.id.counter <= 0) {
      return false;
    }
    if (!isValidSiteIdString(op.id.siteId)) return false;
    if (
      typeof op.originId !== "string" ||
      op.originId.length === 0 ||
      op.originId.length > MAX_SITE_OR_OP_ID_LENGTH ||
      (op.originId !== "ROOT" && !CANONICAL_NODE_KEY_RE.test(op.originId))
    ) {
      return false;
    }
    if (typeof op.value !== "string" || Array.from(op.value).length !== 1) return false;
    return true;
  }
  if (op.type === "delete") {
    return (
      typeof op.targetId === "string" &&
      op.targetId.length > 0 &&
      op.targetId.length <= MAX_SITE_OR_OP_ID_LENGTH &&
      op.targetId !== "ROOT" &&
      CANONICAL_NODE_KEY_RE.test(op.targetId)
    );
  }
  return false;
}

/**
 * Validates and defensively normalizes a persisted replication recovery payload.
 * Optionally cross-checks insert envelopes against an expected RGA snapshot to
 * detect corrupted or mismatched recovery state before applying.
 *
 * @param {any} raw
 * @param {any} [expectedSnapshot=null]
 */
export function validateAndNormalizeReplicationState(raw, expectedSnapshot = null) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    const err = new Error("Malformed replication recovery state: expected an object");
    err.code = "CORRUPTED_RECOVERY_STATE";
    throw err;
  }
  if (raw.version !== REPLICATION_STATE_SCHEMA_VERSION) {
    const err = new Error(`Unsupported replication state version: ${String(raw.version)}`);
    err.code = "CORRUPTED_RECOVERY_STATE";
    throw err;
  }
  if (!isValidSiteIdString(raw.siteId)) {
    const err = new Error("Malformed replication recovery state: invalid siteId");
    err.code = "CORRUPTED_RECOVERY_STATE";
    throw err;
  }
  if (
    typeof raw.outboundSeq !== "number" ||
    !Number.isSafeInteger(raw.outboundSeq) ||
    raw.outboundSeq < 0
  ) {
    const err = new Error("Malformed replication recovery state: invalid outboundSeq");
    err.code = "CORRUPTED_RECOVERY_STATE";
    throw err;
  }
  if (!Array.isArray(raw.pendingEnvelopes)) {
    const err = new Error("Malformed replication recovery state: pendingEnvelopes must be an array");
    err.code = "CORRUPTED_RECOVERY_STATE";
    throw err;
  }

  const snapshotNodesByKey = new Map();
  const snapshotIntegratedByKey = new Map();
  const hasExpectedSnapshot = Boolean(expectedSnapshot && typeof expectedSnapshot === "object");
  if (hasExpectedSnapshot) {
    for (const node of expectedSnapshot.nodes ?? []) {
      if (node?.id) {
        const key = `${node.id.counter}:${node.id.siteId}`;
        snapshotNodesByKey.set(key, node);
        snapshotIntegratedByKey.set(key, node);
      }
    }
    for (const op of expectedSnapshot.pendingOperations ?? []) {
      if (op?.id) {
        snapshotNodesByKey.set(`${op.id.counter}:${op.id.siteId}`, op);
      }
    }
  }

  const seenOpIds = new Set();
  const seenSeqs = new Set();
  const seenInsertKeys = new Set();
  const normalizedPending = [];

  for (const env of raw.pendingEnvelopes) {
    if (!isValidPersistedEnvelope(env, raw.siteId)) {
      const err = new Error("Malformed replication recovery state: invalid pending envelope");
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    if (env.seq > raw.outboundSeq) {
      const err = new Error("Malformed replication recovery state: envelope seq exceeds outboundSeq");
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    if (seenSeqs.has(env.seq)) {
      const err = new Error(`Malformed replication recovery state: duplicate envelope seq ${env.seq}`);
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    seenSeqs.add(env.seq);
    if (seenOpIds.has(env.opId)) {
      const err = new Error(`Malformed replication recovery state: duplicate pending opId ${env.opId}`);
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    seenOpIds.add(env.opId);

    if (env.op.type === "insert") {
      if (!hasValidInsertCausality(env.op)) {
        const err = new Error(
          `Malformed replication recovery state: invalid insert causality for ${env.op.id.counter}:${env.op.id.siteId}`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      const key = `${env.op.id.counter}:${env.op.id.siteId}`;
      if (seenInsertKeys.has(key)) {
        const err = new Error(`Malformed replication recovery state: duplicate pending insert key ${key}`);
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      seenInsertKeys.add(key);

      if (hasExpectedSnapshot) {
        const snapTarget = snapshotNodesByKey.get(key);
        if (!snapTarget) {
          const err = new Error(
            `Malformed replication recovery state: pending insert ${key} missing from snapshot`
          );
          err.code = "CORRUPTED_RECOVERY_STATE";
          throw err;
        }
        if (snapTarget.originId !== env.op.originId || snapTarget.value !== env.op.value) {
          const err = new Error(
            `Malformed replication recovery state: pending insert ${key} conflicts with snapshot`
          );
          err.code = "CORRUPTED_RECOVERY_STATE";
          throw err;
        }
      }
    } else if (env.op.type === "delete" && hasExpectedSnapshot) {
      const snapTarget = snapshotIntegratedByKey.get(env.op.targetId);
      if (snapTarget && snapTarget.deleted !== true) {
        const err = new Error(
          `Malformed replication recovery state: pending delete ${env.op.targetId} targets undeleted node in snapshot`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
    }

    normalizedPending.push(cloneEnvelope(env));
  }
  normalizedPending.sort((a, b) => a.seq - b.seq);

  const normalizedRejected = [];
  if (raw.rejectedOps !== undefined) {
    if (!Array.isArray(raw.rejectedOps)) {
      const err = new Error("Malformed replication recovery state: rejectedOps must be an array");
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    for (const item of raw.rejectedOps) {
      if (!item || typeof item !== "object" || !isValidPersistedEnvelope(item.envelope, raw.siteId)) {
        const err = new Error("Malformed replication recovery state: invalid rejectedOps entry");
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      if (item.envelope.seq > raw.outboundSeq) {
        const err = new Error("Malformed replication recovery state: rejected envelope seq exceeds outboundSeq");
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      if (seenSeqs.has(item.envelope.seq)) {
        const err = new Error(
          `Malformed replication recovery state: duplicate seq ${item.envelope.seq} across pending/rejected`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      seenSeqs.add(item.envelope.seq);
      if (seenOpIds.has(item.envelope.opId)) {
        const err = new Error(
          `Malformed replication recovery state: opId ${item.envelope.opId} overlaps pending and rejected`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      seenOpIds.add(item.envelope.opId);
      if (item.envelope.op.type === "insert" && !hasValidInsertCausality(item.envelope.op)) {
        const err = new Error(
          `Malformed replication recovery state: invalid rejected insert causality for ${item.envelope.op.id.counter}:${item.envelope.op.id.siteId}`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      normalizedRejected.push({
        envelope: cloneEnvelope(item.envelope),
        errorMessage:
          typeof item.errorMessage === "string" && item.errorMessage.length > 0
            ? item.errorMessage
            : "Operation rejected",
        errorCode: typeof item.errorCode === "string" && item.errorCode.length > 0 ? item.errorCode : null
      });
    }
    normalizedRejected.sort((a, b) => a.envelope.seq - b.envelope.seq);
  }

  const normalizedAcked = [];
  const seenAcked = new Set();
  if (raw.ackedOpIds !== undefined) {
    if (!Array.isArray(raw.ackedOpIds)) {
      const err = new Error("Malformed replication recovery state: ackedOpIds must be an array");
      err.code = "CORRUPTED_RECOVERY_STATE";
      throw err;
    }
    for (const opId of raw.ackedOpIds) {
      if (typeof opId !== "string" || opId.length === 0 || opId.length > MAX_SITE_OR_OP_ID_LENGTH) {
        const err = new Error("Malformed replication recovery state: invalid ackedOpIds entry");
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      if (seenOpIds.has(opId)) {
        const err = new Error(
          `Malformed replication recovery state: opId ${opId} cannot be both unacked/rejected and acked`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
      if (!seenAcked.has(opId)) {
        seenAcked.add(opId);
        normalizedAcked.push(opId);
      }
    }
  }
  const boundedAcked =
    normalizedAcked.length > DEFAULT_MAX_TRACKED_ACKED_OP_IDS
      ? normalizedAcked.slice(-DEFAULT_MAX_TRACKED_ACKED_OP_IDS)
      : normalizedAcked;

  return {
    version: REPLICATION_STATE_SCHEMA_VERSION,
    siteId: raw.siteId,
    outboundSeq: raw.outboundSeq,
    pendingEnvelopes: normalizedPending,
    rejectedOps: normalizedRejected,
    ackedOpIds: boundedAcked
  };
}

function getUtf8ByteLength(str) {
  return textEncoder.encode(str).length;
}

function parsePositiveLimit(value, fallback) {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

/**
 * Defensively clones a CRDT operation object.
 * @param {any} op
 * @returns {any}
 */
export function cloneOp(op) {
  if (!op || typeof op !== "object") {
    throw new TypeError("Malformed operation: op must be an object");
  }
  if (op.type === "insert") {
    return {
      type: "insert",
      id: op.id && typeof op.id === "object"
        ? { counter: op.id.counter, siteId: op.id.siteId }
        : op.id,
      originId: op.originId,
      value: op.value
    };
  }
  if (op.type === "delete") {
    return {
      type: "delete",
      targetId: op.targetId
    };
  }
  throw new TypeError(`Malformed operation: unknown type "${op.type}"`);
}

/**
 * Defensively clones a replication envelope.
 * @param {any} envelope
 * @returns {any}
 */
export function cloneEnvelope(envelope) {
  if (!envelope || typeof envelope !== "object") {
    throw new TypeError("Malformed envelope: must be an object");
  }
  return {
    opId: envelope.opId,
    fromSiteId: envelope.fromSiteId,
    seq: envelope.seq,
    op: cloneOp(envelope.op)
  };
}

export class ReplicaSession {
  /**
   * @param {string} siteId Globally unique replica site identifier.
   * @param {{ send: (envelope: any) => void } | null} [transport=null] Optional transport adapter.
   * @param {{
   *   maxBatchOps?: number,
   *   maxBatchBytes?: number,
   *   maxInFlightBatches?: number,
   *   maxPendingOps?: number
   * }} [options]
   */
  constructor(siteId, transport = null, options = {}) {
    this._doc = new RGADocument(siteId);
    this._transport = null;

    this._maxBatchOps = parsePositiveLimit(options?.maxBatchOps, DEFAULT_MAX_BATCH_OPS);
    this._maxBatchBytes = parsePositiveLimit(options?.maxBatchBytes, DEFAULT_MAX_BATCH_BYTES);
    this._maxInFlightBatches = parsePositiveLimit(
      options?.maxInFlightBatches,
      DEFAULT_MAX_IN_FLIGHT_BATCHES
    );
    this._maxPendingOps = parsePositiveLimit(options?.maxPendingOps, DEFAULT_MAX_PENDING_OPS);

    this._outboundSeq = 0;
    /** @type {Array<any>} */
    this._outboundLog = [];
    /** @type {Array<any>} */
    this._pendingOutbound = [];
    /** @type {Map<number, { batchId: number, opIds: string[], envelopes: Array<any> }>} */
    this._inFlightBatches = new Map();
    /** @type {Map<string, { batchId: number, envelope: any }>} */
    this._inFlightOps = new Map();
    /** @type {Set<string>} */
    this._knownOutboundOpIds = new Set();
    /** @type {Set<string>} */
    this._ackedOpIds = new Set();
    /** @type {Array<{ envelope: any, error: Error }>} */
    this._rejectedOps = [];
    this._nextBatchId = 1;
    /** @type {Error | null} */
    this._lastDeliveryError = null;
    /** @type {Set<string>} */
    this._receivedOpIds = new Set();

    this._receivedCount = 0;
    this._appliedCount = 0;
    this._bufferedCount = 0;
    this._duplicateCount = 0;
    this._duplicateEnvelopeCount = 0;

    if (transport !== null) {
      this.setTransport(transport);
    }
  }

  /**
   * Attaches or replaces the transport adapter used to send outbound envelopes.
   * Requeues any unacknowledged in-flight operations from a previous transport so
   * they can be safely retransmitted without regenerating IDs or sequence numbers.
   * @param {{ send: (envelope: any) => void } | null} transport
   */
  setTransport(transport) {
    if (
      transport !== null &&
      (typeof transport !== "object" ||
        (typeof transport.send !== "function" && typeof transport.sendBatch !== "function"))
    ) {
      throw new TypeError(
        "Transport must be null or an object with a send(envelope) or sendBatch(envelopes) method"
      );
    }
    const previous = this._transport;
    if (previous !== transport) {
      this.requeueInFlight();
    }
    this._transport = transport;
    this._lastDeliveryError = null;

    if (
      transport !== null &&
      this._pendingOutbound.length > 0 &&
      (typeof transport.canSend !== "function" || transport.canSend())
    ) {
      this.flushOutbound();
    }
  }

  /**
   * Inserts text locally at the given 0-based visible index, enqueues resulting
   * replication envelopes locally first, and attempts non-blocking transport delivery.
   * @param {number} index
   * @param {string} text
   * @returns {Array<any>} Defensively cloned array of generated InsertOperations.
   */
  insert(index, text) {
    const ops = this._doc.insert(index, text);
    for (const op of ops) {
      this._enqueueOutbound(op);
    }
    this.flushOutbound();
    return ops.map(cloneOp);
  }

  /**
   * Deletes the visible character locally at the given 0-based index, enqueues
   * the resulting delete envelope locally first, and attempts non-blocking transport delivery.
   * @param {number} index
   * @returns {any} Defensively cloned DeleteOperation.
   */
  delete(index) {
    const op = this._doc.delete(index);
    this._enqueueOutbound(op);
    this.flushOutbound();
    return cloneOp(op);
  }

  /**
   * Receives a remote replication envelope and applies its operation via RGADocument.applyRemote().
   * @param {any} envelope
   * @returns {{ applied: boolean, status: "applied" | "buffered" | "duplicate" }}
   */
  receive(envelope) {
    if (!envelope || typeof envelope !== "object") {
      throw new TypeError("Malformed envelope: must be an object");
    }
    if (typeof envelope.opId !== "string" || envelope.opId.length === 0) {
      throw new TypeError("Malformed envelope: opId must be a non-empty string");
    }
    if (typeof envelope.fromSiteId !== "string" || envelope.fromSiteId.length === 0) {
      throw new TypeError("Malformed envelope: fromSiteId must be a non-empty string");
    }
    if (typeof envelope.seq !== "number" || !Number.isSafeInteger(envelope.seq) || envelope.seq <= 0) {
      throw new TypeError("Malformed envelope: seq must be a positive safe integer");
    }

    const opCopy = cloneOp(envelope.op);
    const result = this._doc.applyRemote(opCopy);

    this._receivedCount += 1;
    if (this._receivedOpIds.has(envelope.opId)) {
      this._duplicateEnvelopeCount += 1;
    } else {
      this._receivedOpIds.add(envelope.opId);
    }

    if (result.status === "applied") {
      this._appliedCount += 1;
    } else if (result.status === "buffered") {
      this._bufferedCount += 1;
    } else if (result.status === "duplicate") {
      this._duplicateCount += 1;
    }

    return { applied: result.applied, status: result.status };
  }

  /**
   * Returns a defensive snapshot of all locally generated outbound envelopes.
   * @returns {Array<any>}
   */
  getOutboundLog() {
    return this._outboundLog.map(cloneEnvelope);
  }

  /**
   * Returns a defensive snapshot of outbound envelopes currently awaiting transport send.
   * @returns {Array<any>}
   */
  getPendingOutbound() {
    return this._pendingOutbound.map(cloneEnvelope);
  }

  /**
   * Returns the count of outbound envelopes currently queued for transport send.
   * @returns {number}
   */
  getPendingOutboundCount() {
    return this._pendingOutbound.length;
  }

  /**
   * Returns a defensive snapshot of outbound envelopes sent and awaiting server acknowledgement.
   * @returns {Array<any>}
   */
  getInFlightOutbound() {
    return Array.from(this._inFlightOps.values())
      .map((entry) => entry.envelope)
      .sort((a, b) => a.seq - b.seq)
      .map(cloneEnvelope);
  }

  /**
   * Returns active in-flight batch descriptors (`batchId`, `opIds`).
   * @returns {Array<{ batchId: number, opIds: string[] }>}
   */
  getInFlightBatches() {
    return Array.from(this._inFlightBatches.values()).map((batch) => ({
      batchId: batch.batchId,
      opIds: [...batch.opIds]
    }));
  }

  /**
   * Returns the count of in-flight operations awaiting server acknowledgement.
   * @returns {number}
   */
  getInFlightCount() {
    return this._inFlightOps.size;
  }

  /**
   * Returns total unacknowledged outbound operations (pending + in-flight).
   * @returns {number}
   */
  getUnacknowledgedCount() {
    return this._pendingOutbound.length + this._inFlightOps.size;
  }

  /**
   * Returns all unacknowledged outbound envelopes (in-flight + pending) deduplicated
   * by opId and sorted in causal ascending `seq` order.
   * @returns {Array<any>}
   */
  getUnacknowledgedOutbound() {
    const byId = new Map();
    for (const entry of this._inFlightOps.values()) {
      byId.set(entry.envelope.opId, entry.envelope);
    }
    for (const env of this._pendingOutbound) {
      if (!byId.has(env.opId)) {
        byId.set(env.opId, env);
      }
    }
    return Array.from(byId.values())
      .sort((a, b) => a.seq - b.seq)
      .map(cloneEnvelope);
  }

  /**
   * Reconciles this session against an authoritative remote RGA snapshot without
   * discarding unacknowledged local operations (`_inFlightOps` + `_pendingOutbound`).
   *
   * Rejects atomically if the remote snapshot is invalid, introduces a CRDT invariant
   * conflict, or if the local document contains unshared edits not accounted for by
   * unacknowledged outbound operations. Operations already reflected in `remoteSnapshot`
   * are marked acknowledged locally without resending; remaining unacknowledged operations
   * stay queued in ascending `seq` order with original `opId`/`fromSiteId`/`seq`/`op`.
   *
   * @param {any} remoteSnapshot
   * @returns {{
   *   alreadyAcceptedCount: number,
   *   pendingToSendCount: number,
   *   replayedCount: number
   * }}
   */
  reconcileWithRemoteSnapshot(remoteSnapshot) {
    const siteId = this._doc.getSiteId();
    const candidateDoc = new RGADocument(siteId);
    candidateDoc.importSnapshot(remoteSnapshot);

    const remoteCleanSnap = candidateDoc.exportSnapshot();
    const localSnap = this._doc.exportSnapshot();
    const unackedEnvs = this.getUnacknowledgedOutbound();

    const unackedInsertByKey = new Map();
    const unackedDeleteTargets = new Set();
    for (const env of unackedEnvs) {
      if (env.op.type === "insert") {
        unackedInsertByKey.set(`${env.op.id.counter}:${env.op.id.siteId}`, env.op);
      } else if (env.op.type === "delete") {
        unackedDeleteTargets.add(env.op.targetId);
      }
    }

    const remoteNodeByKey = new Map();
    for (const rn of remoteCleanSnap.nodes) {
      remoteNodeByKey.set(`${rn.id.counter}:${rn.id.siteId}`, rn);
    }
    const remotePendingOpByKey = new Map();
    for (const rp of remoteCleanSnap.pendingOperations) {
      remotePendingOpByKey.set(`${rp.id.counter}:${rp.id.siteId}`, rp);
    }
    const remotePendingDelSet = new Set(remoteCleanSnap.pendingDeletions);

    const makeConflictError = (reason, message) => {
      const err = new Error(message);
      err.code = "SYNC_DIVERGENCE_CONFLICT";
      err.conflict = {
        reason,
        localSnapshot: localSnap,
        remoteSnapshot: remoteCleanSnap
      };
      return err;
    };

    for (const ln of localSnap.nodes) {
      const key = `${ln.id.counter}:${ln.id.siteId}`;
      const rn = remoteNodeByKey.get(key);
      const rp = remotePendingOpByKey.get(key);
      const remoteEntry = rn || rp;

      if (remoteEntry) {
        if (remoteEntry.originId !== ln.originId || remoteEntry.value !== ln.value) {
          throw makeConflictError(
            "invariant_mismatch",
            `Remote snapshot conflicts with local node ${key}`
          );
        }
        const resolvedDeleteRemotely = Boolean((rn && rn.deleted) || remotePendingDelSet.has(key));
        if (ln.deleted && !resolvedDeleteRemotely && !unackedDeleteTargets.has(key)) {
          throw makeConflictError(
            "local_unshared_deletions",
            `Local document contains deletion of ${key} not present in remote snapshot or outbound queue`
          );
        }
      } else {
        const unackedOp = unackedInsertByKey.get(key);
        if (
          !unackedOp ||
          unackedOp.originId !== ln.originId ||
          unackedOp.value !== ln.value
        ) {
          throw makeConflictError(
            "local_unshared_nodes",
            `Local document contains node ${key} not present in remote snapshot or outbound queue`
          );
        }
        if (ln.deleted && !unackedDeleteTargets.has(key)) {
          throw makeConflictError(
            "local_unshared_deletions",
            `Local document contains deletion of ${key} not present in remote snapshot or outbound queue`
          );
        }
      }
    }

    for (const lp of localSnap.pendingOperations) {
      const key = `${lp.id.counter}:${lp.id.siteId}`;
      const remoteTarget = remoteNodeByKey.get(key) || remotePendingOpByKey.get(key);
      if (remoteTarget) {
        if (remoteTarget.originId !== lp.originId || remoteTarget.value !== lp.value) {
          throw makeConflictError(
            "invariant_mismatch",
            `Remote snapshot conflicts with local pending operation ${key}`
          );
        }
      } else {
        const unackedOp = unackedInsertByKey.get(key);
        if (
          !unackedOp ||
          unackedOp.originId !== lp.originId ||
          unackedOp.value !== lp.value
        ) {
          throw makeConflictError(
            "local_pending_operations",
            `Local pending operation ${key} is incompatible with remote snapshot`
          );
        }
      }
    }

    for (const targetId of localSnap.pendingDeletions) {
      const rn = remoteNodeByKey.get(targetId);
      const resolvedRemotely = Boolean((rn && rn.deleted) || remotePendingDelSet.has(targetId));
      if (!resolvedRemotely && !unackedDeleteTargets.has(targetId)) {
        throw makeConflictError(
          "local_pending_deletions",
          `Local pending deletion ${targetId} is incompatible with remote snapshot`
        );
      }
    }

    const alreadyOnRemoteOpIds = [];
    const pendingToSendEnvs = [];

    for (const env of unackedEnvs) {
      try {
        candidateDoc.applyRemote(cloneOp(env.op));
      } catch (applyErr) {
        throw makeConflictError(
          "invariant_mismatch",
          `Unable to replay unacknowledged operation ${env.opId}: ${applyErr.message}`
        );
      }

      if (env.op.type === "insert") {
        const key = `${env.op.id.counter}:${env.op.id.siteId}`;
        const remoteTarget = remoteNodeByKey.get(key) || remotePendingOpByKey.get(key);
        if (
          remoteTarget &&
          remoteTarget.originId === env.op.originId &&
          remoteTarget.value === env.op.value
        ) {
          alreadyOnRemoteOpIds.push(env.opId);
        } else {
          pendingToSendEnvs.push(cloneEnvelope(env));
        }
      } else if (env.op.type === "delete") {
        const rn = remoteNodeByKey.get(env.op.targetId);
        const alreadyDeletedRemotely = Boolean(
          (rn && rn.deleted === true) || remotePendingDelSet.has(env.op.targetId)
        );
        if (alreadyDeletedRemotely) {
          alreadyOnRemoteOpIds.push(env.opId);
        } else {
          pendingToSendEnvs.push(cloneEnvelope(env));
        }
      }
    }

    candidateDoc.counter = Math.max(candidateDoc.getCounter(), this._doc.getCounter());

    // Commit reconciled state atomically
    this._doc = candidateDoc;
    this._inFlightBatches.clear();
    this._inFlightOps.clear();
    for (const opId of alreadyOnRemoteOpIds) {
      if (this._knownOutboundOpIds.has(opId)) {
        this._recordAckedOpId(opId);
      }
    }
    this._pendingOutbound = pendingToSendEnvs;
    this._lastDeliveryError = null;

    return {
      alreadyAcceptedCount: alreadyOnRemoteOpIds.length,
      pendingToSendCount: pendingToSendEnvs.length,
      replayedCount: unackedEnvs.length
    };
  }

  /**
   * Returns whether a specific opId has been confirmed by the server.
   * @param {string} opId
   * @returns {boolean}
   */
  isOperationAcked(opId) {
    return this._ackedOpIds.has(opId);
  }

  /**
   * Returns defensive copies of any operations permanently rejected by the server.
   * @returns {Array<{ envelope: any, error: Error }>}
   */
  getRejectedOutbound() {
    return this._rejectedOps.map((item) => ({
      envelope: cloneEnvelope(item.envelope),
      error: item.error
    }));
  }

  /**
   * Returns the most recent transport delivery error encountered during flushOutbound(), if any.
   * @returns {Error | null}
   */
  getLastDeliveryError() {
    return this._lastDeliveryError;
  }

  /**
   * Confirms acknowledgement for matching operation IDs and removes them from
   * in-flight (and pending if applicable) queues. Idempotent for duplicate ACKs.
   * @param {string[]} opIds
   * @param {{ durable?: boolean }} [meta]
   * @returns {number} Number of newly cleared operations.
   */
  acknowledgeOperations(opIds, { durable = false } = {}) {
    void durable;
    if (!Array.isArray(opIds) || opIds.length === 0) {
      return 0;
    }

    const ackSet = new Set();
    let cleared = 0;

    for (const opId of opIds) {
      if (typeof opId !== "string" || opId.length === 0) continue;
      if (!this._knownOutboundOpIds.has(opId)) continue;
      ackSet.add(opId);
      this._recordAckedOpId(opId);
      if (this._inFlightOps.delete(opId)) {
        cleared += 1;
      }
    }

    if (this._pendingOutbound.length > 0 && ackSet.size > 0) {
      const before = this._pendingOutbound.length;
      this._pendingOutbound = this._pendingOutbound.filter((env) => !ackSet.has(env.opId));
      cleared += before - this._pendingOutbound.length;
    }

    if (ackSet.size > 0 && this._inFlightBatches.size > 0) {
      for (const [batchId, batch] of this._inFlightBatches.entries()) {
        batch.opIds = batch.opIds.filter((id) => !ackSet.has(id));
        batch.envelopes = batch.envelopes.filter((env) => !ackSet.has(env.opId));
        if (batch.opIds.length === 0) {
          this._inFlightBatches.delete(batchId);
        }
      }
    }

    if (
      this._pendingOutbound.length > 0 &&
      this._transport !== null &&
      (typeof this._transport.canSend !== "function" || this._transport.canSend())
    ) {
      this.flushOutbound();
    }

    return cleared;
  }

  /**
   * Moves any unacknowledged in-flight operations back to the front of `_pendingOutbound`
   * in strict ascending `seq` order so they can be retransmitted safely.
   * @param {string[] | null} [onlyOpIds=null] Optional subset of opIds to requeue.
   * @returns {number}
   */
  requeueInFlight(onlyOpIds = null) {
    if (this._inFlightOps.size === 0) {
      return 0;
    }

    const targetSet = Array.isArray(onlyOpIds) ? new Set(onlyOpIds) : null;
    const restored = [];

    for (const [opId, entry] of this._inFlightOps.entries()) {
      if (targetSet && !targetSet.has(opId)) continue;
      this._inFlightOps.delete(opId);
      if (!this._ackedOpIds.has(opId)) {
        restored.push(entry.envelope);
      }
    }

    if (targetSet) {
      for (const [batchId, batch] of this._inFlightBatches.entries()) {
        batch.opIds = batch.opIds.filter((id) => !targetSet.has(id));
        batch.envelopes = batch.envelopes.filter((env) => !targetSet.has(env.opId));
        if (batch.opIds.length === 0) {
          this._inFlightBatches.delete(batchId);
        }
      }
    } else {
      this._inFlightBatches.clear();
    }

    if (restored.length === 0) {
      return 0;
    }

    const existingIds = new Set(this._pendingOutbound.map((env) => env.opId));
    const merged = [...restored.filter((env) => !existingIds.has(env.opId)), ...this._pendingOutbound];
    merged.sort((a, b) => a.seq - b.seq);
    this._pendingOutbound = merged;
    return restored.length;
  }

  /**
   * Records explicit permanent server rejection for matching operations so they are
   * removed from retry/in-flight tracking without being confused with acknowledged ops.
   * @param {string[]} opIds
   * @param {Error} error
   */
  markOperationsRejected(opIds, error) {
    if (!Array.isArray(opIds) || opIds.length === 0) {
      return;
    }
    const rejectSet = new Set(opIds);
    const err = error instanceof Error ? error : new Error(String(error ?? "Operation rejected"));

    for (const opId of rejectSet) {
      this._knownOutboundOpIds.delete(opId);
      const inFlight = this._inFlightOps.get(opId);
      if (inFlight) {
        this._inFlightOps.delete(opId);
        this._rejectedOps.push({ envelope: inFlight.envelope, error: err });
      }
    }

    if (this._pendingOutbound.length > 0) {
      const remaining = [];
      for (const env of this._pendingOutbound) {
        if (rejectSet.has(env.opId)) {
          this._rejectedOps.push({ envelope: env, error: err });
        } else {
          remaining.push(env);
        }
      }
      this._pendingOutbound = remaining;
    }

    for (const [batchId, batch] of this._inFlightBatches.entries()) {
      batch.opIds = batch.opIds.filter((id) => !rejectSet.has(id));
      batch.envelopes = batch.envelopes.filter((env) => !rejectSet.has(env.opId));
      if (batch.opIds.length === 0) {
        this._inFlightBatches.delete(batchId);
      }
    }

    this._lastDeliveryError = err;
  }

  /**
   * Attempts to flush pending outbound envelopes through the attached transport in FIFO order.
   * For ack-capable / batch-capable transports, sends bounded batches and keeps them in-flight
   * until `acknowledgeOperations()` confirms receipt. Never throws on transport errors.
   * @returns {{ delivered: number, batched: number, pending: number, inFlight: number, error: Error | null }}
   */
  flushOutbound() {
    this._lastDeliveryError = null;
    const transport = this._transport;
    if (transport === null || this._pendingOutbound.length === 0) {
      return {
        delivered: 0,
        batched: 0,
        pending: this._pendingOutbound.length,
        inFlight: this._inFlightOps.size,
        error: null
      };
    }

    const usesAckBatches =
      transport.requiresAck === true || typeof transport.sendBatch === "function";

    if (!usesAckBatches) {
      let delivered = 0;
      try {
        while (delivered < this._pendingOutbound.length) {
          const nextEnvelope = this._pendingOutbound[delivered];
          transport.send(cloneEnvelope(nextEnvelope));
          delivered += 1;
        }
        this._pendingOutbound.length = 0;
        return {
          delivered,
          batched: 0,
          pending: 0,
          inFlight: 0,
          error: null
        };
      } catch (err) {
        if (delivered > 0) {
          this._pendingOutbound.splice(0, delivered);
        }
        const deliveryError = err instanceof Error ? err : new Error(String(err));
        this._lastDeliveryError = deliveryError;
        return {
          delivered,
          batched: 0,
          pending: this._pendingOutbound.length,
          inFlight: 0,
          error: deliveryError
        };
      }
    }

    const maxOps = parsePositiveLimit(transport.maxBatchOps, this._maxBatchOps);
    const maxBytes = parsePositiveLimit(transport.maxBatchBytes, this._maxBatchBytes);
    const maxInFlightBatches = parsePositiveLimit(
      transport.maxInFlightBatches,
      this._maxInFlightBatches
    );

    let delivered = 0;
    let batched = 0;

    while (
      this._pendingOutbound.length > 0 &&
      this._inFlightBatches.size < maxInFlightBatches
    ) {
      const batchCount = this._computeBatchCount(maxOps, maxBytes);
      const batchEnvelopes = this._pendingOutbound.splice(0, batchCount);
      const batchId = this._nextBatchId++;
      const opIds = batchEnvelopes.map((env) => env.opId);

      const batchRecord = {
        batchId,
        opIds: [...opIds],
        envelopes: batchEnvelopes
      };
      this._inFlightBatches.set(batchId, batchRecord);
      for (const env of batchEnvelopes) {
        this._inFlightOps.set(env.opId, { batchId, envelope: env });
      }

      try {
        const result =
          typeof transport.sendBatch === "function"
            ? transport.sendBatch(batchEnvelopes.map(cloneEnvelope))
            : transport.send(cloneEnvelope(batchEnvelopes[0]));

        if (result === false) {
          this._restoreFailedBatch(batchId, batchEnvelopes);
          break;
        }

        delivered += batchEnvelopes.length;
        batched += 1;
      } catch (err) {
        this._restoreFailedBatch(batchId, batchEnvelopes);
        const deliveryError = err instanceof Error ? err : new Error(String(err));
        this._lastDeliveryError = deliveryError;
        return {
          delivered,
          batched,
          pending: this._pendingOutbound.length,
          inFlight: this._inFlightOps.size,
          error: deliveryError
        };
      }
    }

    return {
      delivered,
      batched,
      pending: this._pendingOutbound.length,
      inFlight: this._inFlightOps.size,
      error: null
    };
  }

  /**
   * Computes how many leading envelopes from `_pendingOutbound` fit within `maxOps` and `maxBytes`.
   * @private
   */
  _computeBatchCount(maxOps, maxBytes) {
    let count = 0;
    let runningBytes = BATCH_WRAPPER_OVERHEAD_BYTES;
    const limit = Math.min(maxOps, this._pendingOutbound.length);

    while (count < limit) {
      const env = this._pendingOutbound[count];
      const envBytes = getUtf8ByteLength(JSON.stringify(env)) + (count > 0 ? 1 : 0);
      if (count > 0 && runningBytes + envBytes > maxBytes) {
        break;
      }
      runningBytes += envBytes;
      count += 1;
    }

    return Math.max(1, count);
  }

  /**
   * Restores a batch whose synchronous send failed/deferred back to the front of `_pendingOutbound`.
   * @private
   */
  _restoreFailedBatch(batchId, batchEnvelopes) {
    this._inFlightBatches.delete(batchId);
    for (const env of batchEnvelopes) {
      this._inFlightOps.delete(env.opId);
    }
    this._pendingOutbound.unshift(...batchEnvelopes);
  }

  /**
   * Returns a defensive snapshot of exchange statistics for this replica.
   * @returns {{ sent: number, received: number, applied: number, buffered: number, duplicate: number, duplicateEnvelopes: number, uniqueReceived: number }}
   */
  getExchangeStats() {
    return {
      sent: this._outboundLog.length,
      received: this._receivedCount,
      applied: this._appliedCount,
      buffered: this._bufferedCount,
      duplicate: this._duplicateCount,
      duplicateEnvelopes: this._duplicateEnvelopeCount,
      uniqueReceived: this._receivedOpIds.size
    };
  }

  // ==========================================================================
  // Read-Only Document Delegations
  // ==========================================================================

  getSiteId() {
    return this._doc.getSiteId();
  }

  getText() {
    return this._doc.getText();
  }

  getVisibleNodes() {
    return this._doc.getVisibleNodes();
  }

  getNode(key) {
    return this._doc.getNode(key);
  }

  getPendingCount() {
    return this._doc.getPendingCount();
  }

  getCounter() {
    return this._doc.getCounter();
  }

  /**
   * Exports a structural CRDT snapshot of the underlying RGADocument.
   */
  exportSnapshot() {
    return this._doc.exportSnapshot();
  }

  /**
   * Imports a structural CRDT snapshot into the underlying RGADocument.
   * @param {any} snapshot
   */
  importSnapshot(snapshot) {
    this._doc.importSnapshot(snapshot);
  }

  /**
   * Exports durable outbound replication state (unacknowledged pending + in-flight
   * envelopes, sequence counter, permanent rejections, and confirmed ACKs).
   * In-flight operations remain included in `pendingEnvelopes` until confirmed by
   * the server so a reload between send and ACK never loses them.
   */
  exportReplicationState() {
    return {
      version: REPLICATION_STATE_SCHEMA_VERSION,
      siteId: this._doc.getSiteId(),
      outboundSeq: this._outboundSeq,
      pendingEnvelopes: this.getUnacknowledgedOutbound(),
      rejectedOps: this._rejectedOps.map((item) => ({
        envelope: cloneEnvelope(item.envelope),
        errorMessage: item.error?.message || "Operation rejected",
        errorCode: typeof item.error?.code === "string" ? item.error.code : null
      })),
      ackedOpIds: Array.from(this._ackedOpIds)
    };
  }

  /**
   * Atomically restores both the RGA snapshot and durable outbound replication state
   * (e.g., on page reload from IndexedDB). Rejects explicitly on corruption or
   * siteId mismatch without mutating this session.
   *
   * @param {any} snapshot
   * @param {any} [replicationState=null]
   * @returns {{ restoredPendingCount: number, restoredRejectedCount: number, restoredAckedCount: number }}
   */
  restorePersistedState(snapshot, replicationState = null) {
    const siteId = this._doc.getSiteId();
    const candidateDoc = new RGADocument(siteId);
    candidateDoc.importSnapshot(snapshot);
    const validatedSnap = candidateDoc.exportSnapshot();

    let normalizedRep = {
      version: REPLICATION_STATE_SCHEMA_VERSION,
      siteId,
      outboundSeq: 0,
      pendingEnvelopes: [],
      rejectedOps: [],
      ackedOpIds: []
    };

    if (replicationState !== null && replicationState !== undefined) {
      normalizedRep = validateAndNormalizeReplicationState(replicationState, validatedSnap);
      if (normalizedRep.siteId !== siteId) {
        const err = new Error(
          `Replication recovery siteId "${normalizedRep.siteId}" does not match session "${siteId}"`
        );
        err.code = "CORRUPTED_RECOVERY_STATE";
        throw err;
      }
    }

    this._doc = candidateDoc;
    this._outboundSeq = normalizedRep.outboundSeq;
    this._inFlightBatches.clear();
    this._inFlightOps.clear();
    this._pendingOutbound = normalizedRep.pendingEnvelopes.map(cloneEnvelope);
    // Persisted recovery state stores only unacknowledged/in-flight envelopes (already-ACKed
    // operations are not retained as full envelopes), so restored _outboundLog reflects
    // pending recovery outbound entries for this session while _knownOutboundOpIds preserves
    // both unacknowledged and recently ACKed opIds.
    this._outboundLog = normalizedRep.pendingEnvelopes.map(cloneEnvelope);
    this._knownOutboundOpIds = new Set([
      ...normalizedRep.pendingEnvelopes.map((env) => env.opId),
      ...normalizedRep.ackedOpIds
    ]);
    this._ackedOpIds = new Set(normalizedRep.ackedOpIds);
    this._rejectedOps = normalizedRep.rejectedOps.map((entry) => {
      const rejErr = new Error(entry.errorMessage);
      if (entry.errorCode) {
        rejErr.code = entry.errorCode;
      }
      return {
        envelope: cloneEnvelope(entry.envelope),
        error: rejErr
      };
    });
    this._lastDeliveryError = null;

    return {
      restoredPendingCount: this._pendingOutbound.length,
      restoredRejectedCount: this._rejectedOps.length,
      restoredAckedCount: this._ackedOpIds.size
    };
  }

  // ==========================================================================
  // Internal Helpers
  // ==========================================================================

  /**
   * Records a confirmed operation acknowledgement while capping retained ACK history
   * to a fixed LRU window so long-lived documents do not grow IndexedDB payloads unboundedly.
   * Only settled ACKs (already cleared from pending/in-flight queues) live in `_ackedOpIds`.
   * @private
   * @param {string} opId
   */
  _recordAckedOpId(opId) {
    if (this._ackedOpIds.has(opId)) {
      this._ackedOpIds.delete(opId);
    }
    this._ackedOpIds.add(opId);
    while (this._ackedOpIds.size > DEFAULT_MAX_TRACKED_ACKED_OP_IDS) {
      const oldest = this._ackedOpIds.values().next().value;
      this._ackedOpIds.delete(oldest);
    }
  }

  /**
   * Wraps an operation in a deterministic envelope and records it into both the
   * historical outbound log and the pending outbound delivery queue without dispatching.
   * @private
   * @param {any} op
   */
  _enqueueOutbound(op) {
    this._outboundSeq += 1;
    const seq = this._outboundSeq;
    const fromSiteId = this._doc.getSiteId();
    const opId = op.type === "insert"
      ? `ins:${op.id.counter}:${op.id.siteId}`
      : `del:${fromSiteId}:${seq}:${op.targetId}`;

    const envelope = {
      opId,
      fromSiteId,
      seq,
      op: cloneOp(op)
    };

    this._outboundLog.push(envelope);
    this._knownOutboundOpIds.add(opId);
    this._pendingOutbound.push(cloneEnvelope(envelope));
  }
}
