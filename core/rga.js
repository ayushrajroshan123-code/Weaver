/**
 * WEAVER — Replicated Growable Array (RGA) Core
 *
 * Variant: Timestamped Insertion Tree (TI Tree)
 * Formal References:
 *   - Attiya et al. (ACM PODC 2016, pp. 259–268)
 *   - Roh et al. (JPDC 2011, 71(3):354–368)
 *   - Shapiro et al. (INRIA RR-7501, 2011, Specification 19)
 */

/**
 * Generates the canonical string key for a node ID.
 * @param {{ counter: number, siteId: string }} id
 * @returns {string}
 */
export function toKey(id) {
  if (id.counter === 0 && id.siteId === "") return "ROOT";
  return `${id.counter}:${id.siteId}`;
}

/**
 * Parses a canonical string key into its counter and siteId components.
 * @param {string} key
 * @returns {{ counter: number, siteId: string }}
 */
const CANONICAL_COUNTER_RE = /^[1-9]\d*$/;

export function parseKey(key) {
  if (typeof key !== "string") {
    throw new TypeError("Malformed canonical key: must be a string");
  }
  if (key === "ROOT") return { counter: 0, siteId: "" };
  const colonIndex = key.indexOf(":");
  if (colonIndex <= 0 || colonIndex === key.length - 1) {
    throw new Error(`Malformed canonical key: "${key}"`);
  }
  const counterStr = key.slice(0, colonIndex);
  const siteId = key.slice(colonIndex + 1);
  if (!CANONICAL_COUNTER_RE.test(counterStr)) {
    throw new Error(`Invalid counter in canonical key: "${key}"`);
  }
  const counter = Number(counterStr);
  if (!Number.isSafeInteger(counter) || counter <= 0) {
    throw new Error(`Invalid counter in canonical key: "${key}"`);
  }
  return { counter, siteId };
}

/**
 * Validates a site identifier string.
 * @param {any} s
 * @returns {boolean}
 */
export function isValidSiteId(s) {
  return typeof s === "string" && s.length > 0 && !s.includes(":");
}

/**
 * Main RGA Document class implementing the Timestamped Insertion Tree.
 */
export class RGADocument {
  /**
   * @param {string} siteId Globally unique replica session identifier.
   */
  constructor(siteId) {
    if (typeof siteId !== "string") {
      throw new TypeError("siteId must be a string");
    }
    if (!isValidSiteId(siteId)) {
      throw new Error("Invalid siteId: cannot be empty or contain ':'");
    }

    this.siteId = siteId;
    this.counter = 0;

    // Virtual ROOT sentinel
    this.root = {
      id: { counter: 0, siteId: "" },
      key: "ROOT",
      originId: null,
      value: null,
      deleted: true,
      children: []
    };

    /** @type {Map<string, any>} */
    this.nodes = new Map([["ROOT", this.root]]);

    /** @type {Map<string, Array<any>>} Map of originId -> Array of waiting InsertOperations */
    this.pendingByOrigin = new Map();

    /** @type {Map<string, any>} Map of nodeKey -> InsertOperation for all pending operations */
    this.pendingOpsById = new Map();

    /** @type {Set<string>} Set of targetIds deleted before arrival */
    this.pendingDeletions = new Set();
  }

  /**
   * Returns the replica site identifier.
   * @returns {string}
   */
  getSiteId() {
    return this.siteId;
  }

  /**
   * Returns the current Lamport clock scalar.
   * @returns {number}
   */
  getCounter() {
    return this.counter;
  }

  /**
   * Returns diagnostic counts of unintegrated operations.
   * @returns {{ origins: number, operations: number, deletions: number }}
   */
  getPendingCount() {
    let opCount = 0;
    for (const ops of this.pendingByOrigin.values()) {
      opCount += ops.length;
    }
    return {
      origins: this.pendingByOrigin.size,
      operations: opCount,
      deletions: this.pendingDeletions.size
    };
  }

  /**
   * Returns the linear string of all visible characters via iterative DFS pre-order.
   * @returns {string}
   */
  getText() {
    const chars = [];
    this._traverseIterative((node) => {
      if (!node.deleted && node.value !== null) {
        chars.push(node.value);
      }
    });
    return chars.join("");
  }

  /**
   * Returns a fresh snapshot of all visible character nodes.
   * @returns {Array<{ key: string, id: { counter: number, siteId: string }, originId: string, value: string }>}
   */
  getVisibleNodes() {
    const visible = this._getVisibleNodes();
    return visible.map((n) => ({
      key: n.key,
      id: { counter: n.id.counter, siteId: n.id.siteId },
      originId: n.originId,
      value: n.value
    }));
  }

  /**
   * Returns a deep snapshot of a node by key, or null if not found.
   * @param {string} key
   * @returns {{ key: string, id: { counter: number, siteId: string }, originId: string | null, value: string | null, deleted: boolean, children: string[] } | null}
   */
  getNode(key) {
    const n = this.nodes.get(key);
    if (!n) return null;
    return {
      key: n.key,
      id: { counter: n.id.counter, siteId: n.id.siteId },
      originId: n.originId,
      value: n.value,
      deleted: n.deleted,
      children: n.children.map((c) => c.key)
    };
  }

  /**
   * Exports a structural CRDT snapshot of the document (nodes, tombstones,
   * clock counter, and any pending out-of-order state) without exposing
   * mutable internal references.
   * @returns {{
   *   version: number,
   *   counter: number,
   *   nodes: Array<{ id: { counter: number, siteId: string }, originId: string, value: string, deleted: boolean }>,
   *   pendingDeletions: string[],
   *   pendingOperations: Array<{ type: "insert", id: { counter: number, siteId: string }, originId: string, value: string }>
   * }}
   */
  exportSnapshot() {
    const nodes = [];
    this._traverseIterative((node) => {
      if (node.key === "ROOT") return;
      nodes.push({
        id: { counter: node.id.counter, siteId: node.id.siteId },
        originId: node.originId,
        value: node.value,
        deleted: node.deleted
      });
    });

    const pendingOperations = [];
    for (const op of this.pendingOpsById.values()) {
      pendingOperations.push({
        type: "insert",
        id: { counter: op.id.counter, siteId: op.id.siteId },
        originId: op.originId,
        value: op.value
      });
    }

    return {
      version: 1,
      counter: this.counter,
      nodes,
      pendingDeletions: Array.from(this.pendingDeletions),
      pendingOperations
    };
  }

  /**
   * Imports a structural CRDT snapshot into an empty document.
   * Validates the entire snapshot atomically before mutating state and
   * refuses to overwrite a non-empty document.
   * @param {any} snapshot
   */
  importSnapshot(snapshot) {
    if (
      this.nodes.size !== 1 ||
      this.counter !== 0 ||
      this.pendingOpsById.size !== 0 ||
      this.pendingDeletions.size !== 0
    ) {
      throw new Error("Cannot import snapshot into a non-empty document");
    }

    if (!snapshot || typeof snapshot !== "object" || Array.isArray(snapshot)) {
      throw new TypeError("Malformed snapshot: snapshot must be an object");
    }
    if (snapshot.version !== 1) {
      throw new Error(`Unsupported snapshot version: ${String(snapshot.version)}`);
    }
    if (typeof snapshot.counter !== "number" || !Number.isSafeInteger(snapshot.counter) || snapshot.counter < 0) {
      throw new TypeError("Malformed snapshot: counter must be a non-negative safe integer");
    }
    if (!Array.isArray(snapshot.nodes)) {
      throw new TypeError("Malformed snapshot: nodes must be an array");
    }

    const validatedNodes = new Map();
    const sortedEntries = [];

    for (const entry of snapshot.nodes) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
        throw new TypeError("Malformed snapshot: node entry must be an object");
      }
      if (!entry.id || typeof entry.id !== "object" || Array.isArray(entry.id)) {
        throw new TypeError("Malformed snapshot: node missing id object");
      }
      const { counter, siteId } = entry.id;
      if (typeof counter !== "number" || !Number.isSafeInteger(counter) || counter <= 0) {
        throw new TypeError("Malformed snapshot: node counter must be a positive safe integer");
      }
      if (!isValidSiteId(siteId)) {
        throw new Error("Malformed snapshot: invalid node siteId");
      }
      if (counter > snapshot.counter) {
        throw new Error(`Malformed snapshot: node counter ${counter} exceeds snapshot counter ${snapshot.counter}`);
      }
      if (typeof entry.originId !== "string" || entry.originId.length === 0) {
        throw new Error("Malformed snapshot: originId must be a non-empty string");
      }
      if (typeof entry.value !== "string" || Array.from(entry.value).length !== 1) {
        throw new TypeError("Malformed snapshot: value must be a single Unicode code point");
      }
      if (typeof entry.deleted !== "boolean") {
        throw new TypeError("Malformed snapshot: deleted must be a boolean");
      }

      const key = `${counter}:${siteId}`;
      if (validatedNodes.has(key)) {
        throw new Error(`Malformed snapshot: duplicate node ID ${key}`);
      }
      if (entry.originId === key) {
        throw new Error(`Malformed snapshot: self-referential origin on ${key}`);
      }
      if (entry.originId !== "ROOT") {
        const originObj = parseKey(entry.originId);
        if (!isValidSiteId(originObj.siteId)) {
          throw new Error(`Malformed snapshot: invalid origin siteId on ${key}`);
        }
        if (counter <= originObj.counter) {
          throw new Error(`Malformed snapshot: causal counter violation on ${key}`);
        }
      }

      const normalized = {
        key,
        id: { counter, siteId },
        originId: entry.originId,
        value: entry.value,
        deleted: entry.deleted
      };
      validatedNodes.set(key, normalized);
      sortedEntries.push(normalized);
    }

    for (const entry of sortedEntries) {
      if (entry.originId !== "ROOT" && !validatedNodes.has(entry.originId)) {
        throw new Error(`Malformed snapshot: missing origin ${entry.originId} for node ${entry.key}`);
      }
    }

    const pendingDeletionsInput = snapshot.pendingDeletions ?? [];
    if (!Array.isArray(pendingDeletionsInput)) {
      throw new TypeError("Malformed snapshot: pendingDeletions must be an array");
    }
    const validatedPendingDeletions = [];
    for (const targetId of pendingDeletionsInput) {
      if (typeof targetId !== "string" || targetId === "ROOT") {
        throw new Error("Malformed snapshot: invalid pendingDeletion targetId");
      }
      const parsed = parseKey(targetId);
      if (!isValidSiteId(parsed.siteId)) {
        throw new Error("Malformed snapshot: invalid pendingDeletion siteId");
      }
      if (!validatedNodes.has(targetId)) {
        validatedPendingDeletions.push(targetId);
      }
    }

    const pendingOpsInput = snapshot.pendingOperations ?? [];
    if (!Array.isArray(pendingOpsInput)) {
      throw new TypeError("Malformed snapshot: pendingOperations must be an array");
    }
    const validatedPendingOps = new Map();
    for (const op of pendingOpsInput) {
      if (!op || typeof op !== "object" || op.type !== "insert" || !op.id || typeof op.id !== "object") {
        throw new TypeError("Malformed snapshot: invalid pendingOperation");
      }
      const { counter, siteId } = op.id;
      if (typeof counter !== "number" || !Number.isSafeInteger(counter) || counter <= 0 || counter > snapshot.counter) {
        throw new TypeError("Malformed snapshot: invalid pendingOperation counter");
      }
      if (!isValidSiteId(siteId)) {
        throw new Error("Malformed snapshot: invalid pendingOperation siteId");
      }
      if (typeof op.originId !== "string" || op.originId.length === 0) {
        throw new Error("Malformed snapshot: invalid pendingOperation originId");
      }
      if (typeof op.value !== "string" || Array.from(op.value).length !== 1) {
        throw new TypeError("Malformed snapshot: invalid pendingOperation value");
      }
      const key = `${counter}:${siteId}`;
      if (op.originId === key) {
        throw new Error("Malformed snapshot: self-referential pendingOperation");
      }
      if (op.originId !== "ROOT") {
        const originObj = parseKey(op.originId);
        if (!isValidSiteId(originObj.siteId) || counter <= originObj.counter) {
          throw new Error("Malformed snapshot: causal violation in pendingOperation");
        }
      }
      if (validatedNodes.has(key) || validatedPendingOps.has(key)) {
        throw new Error(`Malformed snapshot: duplicate pendingOperation ID ${key}`);
      }
      if (op.originId === "ROOT" || validatedNodes.has(op.originId)) {
        throw new Error(`Malformed snapshot: pendingOperation ${key} has already-present origin ${op.originId}`);
      }
      validatedPendingOps.set(key, {
        type: "insert",
        id: { counter, siteId },
        originId: op.originId,
        value: op.value
      });
    }

    // Commit atomically: ascending counter order guarantees parents integrate before children
    sortedEntries.sort((a, b) => a.id.counter - b.id.counter);

    for (const entry of sortedEntries) {
      const node = {
        id: { counter: entry.id.counter, siteId: entry.id.siteId },
        key: entry.key,
        originId: entry.originId,
        value: entry.value,
        deleted: entry.deleted,
        children: []
      };
      this.nodes.set(entry.key, node);
      const parentNode = this.nodes.get(entry.originId);
      this._insertChildSorted(parentNode, node);
    }

    for (const targetId of validatedPendingDeletions) {
      this.pendingDeletions.add(targetId);
    }

    for (const [key, op] of validatedPendingOps) {
      this.pendingOpsById.set(key, op);
      if (!this.pendingByOrigin.has(op.originId)) {
        this.pendingByOrigin.set(op.originId, []);
      }
      this.pendingByOrigin.get(op.originId).push(op);
    }

    this.counter = snapshot.counter;
  }

  /**
   * Inserts text at the specified 0-based visible index.
   * @param {number} index
   * @param {string} text
   * @returns {Array<{ type: "insert", id: { counter: number, siteId: string }, originId: string, value: string }>}
   */
  insert(index, text) {
    if (!Number.isInteger(index)) {
      throw new TypeError("index must be an integer");
    }
    if (typeof text !== "string") {
      throw new TypeError("text must be a string");
    }

    const visible = this._getVisibleNodes();
    if (index < 0 || index > visible.length) {
      throw new RangeError(`Index out of bounds: ${index} (visible length: ${visible.length})`);
    }

    if (text.length === 0) {
      return [];
    }

    let currentOriginId = index === 0 ? "ROOT" : visible[index - 1].key;
    const generatedOps = [];

    // Iterate by Unicode code point (prevents surrogate pair splitting)
    for (const cp of Array.from(text)) {
      this.counter += 1;
      const id = { counter: this.counter, siteId: this.siteId };
      const key = `${id.counter}:${id.siteId}`;

      const op = {
        type: "insert",
        id,
        originId: currentOriginId,
        value: cp
      };

      const node = {
        id,
        key,
        originId: currentOriginId,
        value: cp,
        deleted: false,
        children: []
      };

      this.nodes.set(key, node);
      const parentNode = this.nodes.get(currentOriginId);
      this._insertChildSorted(parentNode, node);

      generatedOps.push(op);
      currentOriginId = key; // Chain subsequent character to this node
    }

    return generatedOps;
  }

  /**
   * Deletes the visible character at the specified 0-based index.
   * @param {number} index
   * @returns {{ type: "delete", targetId: string }}
   */
  delete(index) {
    if (!Number.isInteger(index)) {
      throw new TypeError("index must be an integer");
    }

    const visible = this._getVisibleNodes();
    if (index < 0 || index >= visible.length) {
      throw new RangeError(`Index out of bounds: ${index} (visible length: ${visible.length})`);
    }

    const targetNode = visible[index];
    targetNode.deleted = true;

    return {
      type: "delete",
      targetId: targetNode.key
    };
  }

  /**
   * Applies an operation received from a remote replica.
   * @param {any} op
   * @returns {{ applied: boolean, status: "applied" | "buffered" | "duplicate" }}
   */
  applyRemote(op) {
    if (!op || typeof op !== "object") {
      throw new TypeError("Malformed operation: op must be an object");
    }
    if (op.type !== "insert" && op.type !== "delete") {
      throw new TypeError(`Malformed operation: unknown type "${op.type}"`);
    }

    if (op.type === "insert") {
      return this._applyRemoteInsert(op);
    } else {
      return this._applyRemoteDelete(op);
    }
  }

  // ==========================================================================
  // Internal Algorithmic Helpers
  // ==========================================================================

  /**
   * Handles remote insert operations.
   * @private
   */
  _applyRemoteInsert(op) {
    if (!op.id || typeof op.id !== "object") {
      throw new TypeError("Malformed operation: missing id object");
    }
    if (typeof op.id.counter !== "number" || !Number.isSafeInteger(op.id.counter) || op.id.counter <= 0) {
      throw new TypeError("Counter must be a positive safe integer");
    }
    if (typeof op.id.siteId !== "string") {
      throw new TypeError("siteId must be a string");
    }
    if (!isValidSiteId(op.id.siteId)) {
      throw new Error("Invalid siteId: cannot be empty or contain ':'");
    }
    if (typeof op.originId !== "string" || op.originId.length === 0) {
      throw new Error("originId must be a non-empty string");
    }
    if (typeof op.value !== "string" || Array.from(op.value).length !== 1) {
      throw new TypeError("value must be a single Unicode code point");
    }

    const nodeKey = `${op.id.counter}:${op.id.siteId}`;

    if (op.originId === nodeKey) {
      throw new Error("Self-referential origin: node cannot be its own parent");
    }

    // Check duplicate or conflicting against existing integrated or pending operations
    const existing = this.nodes.get(nodeKey) || this.pendingOpsById.get(nodeKey);
    if (existing) {
      if (existing.originId === op.originId && existing.value === op.value) {
        return { applied: false, status: "duplicate" };
      } else {
        throw new Error(`CRDT Invariant Violation: Conflicting duplicate ID ${nodeKey}`);
      }
    }

    // Causal counter validation against non-ROOT origin
    if (op.originId !== "ROOT") {
      const originIdObj = parseKey(op.originId);
      if (!isValidSiteId(originIdObj.siteId)) {
        throw new Error(`Invalid siteId in originId: "${op.originId}"`);
      }
      if (op.id.counter <= originIdObj.counter) {
        throw new Error(
          `Causal counter violation: child counter ${op.id.counter} must be strictly greater than origin counter ${originIdObj.counter}`
        );
      }
    }

    // Lamport clock synchronization on valid insertion
    this.counter = Math.max(this.counter, op.id.counter);

    // If origin is not yet present, buffer the operation
    if (!this.nodes.has(op.originId)) {
      this.pendingOpsById.set(nodeKey, op);
      if (!this.pendingByOrigin.has(op.originId)) {
        this.pendingByOrigin.set(op.originId, []);
      }
      this.pendingByOrigin.get(op.originId).push(op);
      return { applied: false, status: "buffered" };
    }

    // Origin is present: integrate node and resolve any dependent operations iteratively
    this._integrateInsert(op);
    this._resolvePendingIterative(nodeKey);

    return { applied: true, status: "applied" };
  }

  /**
   * Handles remote delete operations.
   * @private
   */
  _applyRemoteDelete(op) {
    if (typeof op.targetId !== "string" || op.targetId.length === 0) {
      throw new TypeError("Malformed operation: targetId must be a non-empty string");
    }
    if (op.targetId === "ROOT") {
      throw new Error("Cannot delete ROOT sentinel");
    }
    const parsedTarget = parseKey(op.targetId);
    if (!isValidSiteId(parsedTarget.siteId)) {
      throw new Error(`Invalid siteId in delete targetId: "${op.targetId}"`);
    }

    if (this.nodes.has(op.targetId)) {
      const node = this.nodes.get(op.targetId);
      node.deleted = true;
      return { applied: true, status: "applied" };
    } else {
      this.pendingDeletions.add(op.targetId);
      return { applied: false, status: "buffered" };
    }
  }

  /**
   * Integrates a valid insert operation into the tree.
   * @private
   */
  _integrateInsert(op) {
    const nodeKey = `${op.id.counter}:${op.id.siteId}`;

    const isDeleted = this.pendingDeletions.has(nodeKey);
    if (isDeleted) {
      this.pendingDeletions.delete(nodeKey);
    }

    const node = {
      id: { counter: op.id.counter, siteId: op.id.siteId },
      key: nodeKey,
      originId: op.originId,
      value: op.value,
      deleted: isDeleted,
      children: []
    };

    this.nodes.set(nodeKey, node);
    const parentNode = this.nodes.get(op.originId);
    this._insertChildSorted(parentNode, node);
  }

  /**
   * Iteratively unbuffers dependent operations in a worklist queue.
   * @private
   */
  _resolvePendingIterative(startKey) {
    const queue = [startKey];
    while (queue.length > 0) {
      const parentKey = queue.shift();
      const waitingOps = this.pendingByOrigin.get(parentKey);
      if (!waitingOps || waitingOps.length === 0) continue;

      this.pendingByOrigin.delete(parentKey);

      for (const op of waitingOps) {
        const childKey = `${op.id.counter}:${op.id.siteId}`;
        this.pendingOpsById.delete(childKey);
        this._integrateInsert(op);
        queue.push(childKey);
      }
    }
  }

  /**
   * Inserts a child node into a parent's children array in descending order.
   * Sibling sorting: descending counter, then descending code-unit siteId.
   * @private
   */
  _insertChildSorted(parent, node) {
    let low = 0;
    let high = parent.children.length;
    while (low < high) {
      const mid = (low + high) >> 1;
      if (this._compareNodes(node, parent.children[mid]) < 0) {
        high = mid;
      } else {
        low = mid + 1;
      }
    }
    parent.children.splice(low, 0, node);
  }

  /**
   * Sibling comparator.
   * Returns negative if 'a' precedes 'b' (descending order).
   * @private
   */
  _compareNodes(a, b) {
    if (a.id.counter !== b.id.counter) {
      return b.id.counter - a.id.counter; // Higher counter comes first
    }
    if (a.id.siteId < b.id.siteId) return 1;  // Higher siteId comes first
    if (a.id.siteId > b.id.siteId) return -1;
    return 0;
  }

  /**
   * Retrieves array of internal references to visible (non-deleted) nodes.
   * @private
   */
  _getVisibleNodes() {
    const visible = [];
    this._traverseIterative((node) => {
      if (!node.deleted && node.value !== null) {
        visible.push(node);
      }
    });
    return visible;
  }

  /**
   * Iterative depth-first pre-order traversal starting at ROOT.
   * Children are traversed in descending order (highest priority first).
   * @private
   * @param {(node: any) => void} callback
   */
  _traverseIterative(callback) {
    const stack = [];
    const rootChildren = this.root.children;
    for (let i = rootChildren.length - 1; i >= 0; i--) {
      stack.push(rootChildren[i]);
    }

    while (stack.length > 0) {
      const node = stack.pop();
      callback(node);

      const children = node.children;
      for (let i = children.length - 1; i >= 0; i--) {
        stack.push(children[i]);
      }
    }
  }
}

// Backward compatibility alias
export { RGADocument as RGA };
