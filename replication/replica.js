/**
 * WEAVER — Replication Layer: ReplicaSession
 *
 * Wraps an RGADocument instance to capture locally generated CRDT operations
 * as replication envelopes, dispatch them via a transport adapter, receive
 * remote envelopes, and track exchange statistics without coupling the CRDT
 * core to any specific transport mechanism.
 */

import { RGADocument } from "../core/rga.js";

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
   */
  constructor(siteId, transport = null) {
    this._doc = new RGADocument(siteId);
    this._transport = null;
    if (transport !== null) {
      this.setTransport(transport);
    }

    this._outboundSeq = 0;
    /** @type {Array<any>} */
    this._outboundLog = [];
    /** @type {Set<string>} */
    this._receivedOpIds = new Set();

    this._receivedCount = 0;
    this._appliedCount = 0;
    this._bufferedCount = 0;
    this._duplicateCount = 0;
    this._duplicateEnvelopeCount = 0;
  }

  /**
   * Attaches or replaces the transport adapter used to send outbound envelopes.
   * @param {{ send: (envelope: any) => void } | null} transport
   */
  setTransport(transport) {
    if (transport !== null && (typeof transport !== "object" || typeof transport.send !== "function")) {
      throw new TypeError("Transport must be null or an object with a send(envelope) method");
    }
    this._transport = transport;
  }

  /**
   * Inserts text locally at the given 0-based visible index and emits envelopes.
   * @param {number} index
   * @param {string} text
   * @returns {Array<any>} Defensively cloned array of generated InsertOperations.
   */
  insert(index, text) {
    const ops = this._doc.insert(index, text);
    for (const op of ops) {
      this._recordAndSend(op);
    }
    return ops.map(cloneOp);
  }

  /**
   * Deletes the visible character locally at the given 0-based index and emits an envelope.
   * @param {number} index
   * @returns {any} Defensively cloned DeleteOperation.
   */
  delete(index) {
    const op = this._doc.delete(index);
    this._recordAndSend(op);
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

  // ==========================================================================
  // Internal Helpers
  // ==========================================================================

  /**
   * Wraps an operation in a deterministic envelope, logs it, and dispatches via transport.
   * @private
   * @param {any} op
   */
  _recordAndSend(op) {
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

    if (this._transport !== null) {
      this._transport.send(cloneEnvelope(envelope));
    }
  }
}
