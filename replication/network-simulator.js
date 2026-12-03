/**
 * WEAVER — Replication Layer: Deterministic In-Memory Network Simulator
 *
 * Queues replication envelopes sent by registered ReplicaSession instances
 * and delivers them strictly on explicit caller schedule (FIFO, reverse,
 * indexed, permuted, or duplicated). Never touches RGADocument internals.
 */

import { cloneEnvelope } from "./replica.js";

export class DeterministicNetwork {
  constructor() {
    /** @type {Map<string, any>} */
    this._replicas = new Map();
    /** @type {Array<{ deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any }>} */
    this._queue = [];
    /** @type {Array<{ deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any }>} */
    this._deliveredHistory = [];
    this._nextDeliveryId = 1;

    this._enqueuedCount = 0;
    this._deliveredCount = 0;
    this._duplicatedCount = 0;
  }

  /**
   * Registers a ReplicaSession with this network and binds a transport adapter to it.
   * @param {any} replica
   */
  register(replica) {
    if (!replica || typeof replica.getSiteId !== "function" || typeof replica.receive !== "function" || typeof replica.setTransport !== "function") {
      throw new TypeError("Replica must be a ReplicaSession instance");
    }

    const siteId = replica.getSiteId();
    if (this._replicas.has(siteId)) {
      throw new Error(`Replica with siteId "${siteId}" is already registered`);
    }

    this._replicas.set(siteId, replica);
    replica.setTransport({
      send: (envelope) => this._enqueueBroadcast(siteId, envelope)
    });
  }

  /**
   * Returns a defensive snapshot of currently pending deliveries in queue order.
   * @returns {Array<{ index: number, deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any }>}
   */
  getPendingDeliveries() {
    return this._queue.map((item, index) => ({
      index,
      deliveryId: item.deliveryId,
      fromSiteId: item.fromSiteId,
      toSiteId: item.toSiteId,
      envelope: cloneEnvelope(item.envelope)
    }));
  }

  /**
   * Returns a defensive snapshot of all completed deliveries in delivery order.
   * @returns {Array<{ deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any }>}
   */
  getDeliveredHistory() {
    return this._deliveredHistory.map((item) => ({
      deliveryId: item.deliveryId,
      fromSiteId: item.fromSiteId,
      toSiteId: item.toSiteId,
      envelope: cloneEnvelope(item.envelope)
    }));
  }

  /**
   * Returns deterministic delivery statistics.
   * @returns {{ enqueued: number, delivered: number, duplicated: number, pending: number }}
   */
  getStats() {
    return {
      enqueued: this._enqueuedCount,
      delivered: this._deliveredCount,
      duplicated: this._duplicatedCount,
      pending: this._queue.length
    };
  }

  /**
   * Delivers the next queued message (FIFO). Returns null if the queue is empty.
   * @returns {{ deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any, result: any } | null}
   */
  deliverNext() {
    if (this._queue.length === 0) {
      return null;
    }
    return this.deliverAt(0);
  }

  /**
   * Delivers the queued message at the specified 0-based queue index.
   * @param {number} index
   * @returns {{ deliveryId: number, fromSiteId: string, toSiteId: string, envelope: any, result: any }}
   */
  deliverAt(index) {
    if (!Number.isInteger(index) || index < 0 || index >= this._queue.length) {
      throw new RangeError(`Delivery index out of bounds: ${index} (queue length: ${this._queue.length})`);
    }

    const [item] = this._queue.splice(index, 1);
    return this._deliverItem(item);
  }

  /**
   * Delivers all queued messages in FIFO order.
   * @returns {Array<any>}
   */
  deliverAllInOrder() {
    const outcomes = [];
    while (this._queue.length > 0) {
      outcomes.push(this.deliverNext());
    }
    return outcomes;
  }

  /**
   * Delivers all queued messages in LIFO / reverse order.
   * @returns {Array<any>}
   */
  deliverAllReverse() {
    const outcomes = [];
    while (this._queue.length > 0) {
      outcomes.push(this.deliverAt(this._queue.length - 1));
    }
    return outcomes;
  }

  /**
   * Delivers the current queue according to a caller-specified permutation of indices.
   * @param {number[]} orderIndices Exact permutation of [0 .. pendingCount - 1].
   * @returns {Array<any>}
   */
  deliverPermuted(orderIndices) {
    if (!Array.isArray(orderIndices)) {
      throw new TypeError("orderIndices must be an array of indices");
    }
    const len = this._queue.length;
    if (orderIndices.length !== len) {
      throw new Error(`Permutation length ${orderIndices.length} does not match queue length ${len}`);
    }

    const seen = new Set();
    for (const idx of orderIndices) {
      if (!Number.isInteger(idx) || idx < 0 || idx >= len) {
        throw new RangeError(`Invalid permutation index: ${idx}`);
      }
      if (seen.has(idx)) {
        throw new Error(`Duplicate index in permutation: ${idx}`);
      }
      seen.add(idx);
    }

    const snapshot = this._queue.splice(0, len);
    const outcomes = [];
    for (const idx of orderIndices) {
      outcomes.push(this._deliverItem(snapshot[idx]));
    }
    return outcomes;
  }

  /**
   * Re-enqueues a duplicate copy of a delivery identified by deliveryId
   * (either still pending in the queue or already delivered).
   * @param {number} deliveryId
   * @returns {number} The deliveryId of the newly queued duplicate delivery.
   */
  duplicate(deliveryId) {
    const source = this._queue.find((item) => item.deliveryId === deliveryId)
      || this._deliveredHistory.find((item) => item.deliveryId === deliveryId);

    if (!source) {
      throw new Error(`Unknown deliveryId: ${deliveryId}`);
    }

    const dupId = this._nextDeliveryId++;
    this._queue.push({
      deliveryId: dupId,
      fromSiteId: source.fromSiteId,
      toSiteId: source.toSiteId,
      envelope: cloneEnvelope(source.envelope)
    });
    this._enqueuedCount += 1;
    this._duplicatedCount += 1;

    return dupId;
  }

  /**
   * Re-enqueues a duplicate copy of a currently pending queued item by index.
   * @param {number} index
   * @returns {number} The deliveryId of the newly queued duplicate delivery.
   */
  duplicateAt(index) {
    if (!Number.isInteger(index) || index < 0 || index >= this._queue.length) {
      throw new RangeError(`Delivery index out of bounds: ${index} (queue length: ${this._queue.length})`);
    }
    return this.duplicate(this._queue[index].deliveryId);
  }

  // ==========================================================================
  // Internal Helpers
  // ==========================================================================

  /**
   * Enqueues one delivery per other registered replica.
   * @private
   */
  _enqueueBroadcast(fromSiteId, envelope) {
    for (const [targetSiteId] of this._replicas) {
      if (targetSiteId === fromSiteId) continue;
      this._queue.push({
        deliveryId: this._nextDeliveryId++,
        fromSiteId,
        toSiteId: targetSiteId,
        envelope: cloneEnvelope(envelope)
      });
      this._enqueuedCount += 1;
    }
  }

  /**
   * Delivers a single queued item to its target replica via receive().
   * @private
   */
  _deliverItem(item) {
    const targetReplica = this._replicas.get(item.toSiteId);
    if (!targetReplica) {
      throw new Error(`Target replica "${item.toSiteId}" is not registered`);
    }

    const envelopeCopy = cloneEnvelope(item.envelope);
    const result = targetReplica.receive(envelopeCopy);

    this._deliveredCount += 1;
    this._deliveredHistory.push({
      deliveryId: item.deliveryId,
      fromSiteId: item.fromSiteId,
      toSiteId: item.toSiteId,
      envelope: cloneEnvelope(item.envelope)
    });

    return {
      deliveryId: item.deliveryId,
      fromSiteId: item.fromSiteId,
      toSiteId: item.toSiteId,
      envelope: cloneEnvelope(item.envelope),
      result
    };
  }
}
