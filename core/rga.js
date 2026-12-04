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
 * Checks whether a value is a valid site identifier (non-empty string without ':').
 * @param {any} s
 * @returns {boolean}
 */
export function isValidSiteId(s) {
  return typeof s === "string" && s.length > 0 && !s.includes(":");
}

/**
 * @typedef {{ counter: number, siteId: string }} NodeId
 * @typedef {{
 *   id: NodeId,
 *   key: string,
 *   originId: string | null,
 *   value: string | null,
 *   deleted: boolean,
 *   children: RGANode[]
 * }} RGANode
 * @typedef {{ type: "insert", id: NodeId, originId: string, value: string }} InsertOperation
 * @typedef {{ type: "delete", targetId: string }} DeleteOperation
 * @typedef {{
 *   version: number,
 *   counter: number,
 *   nodes: Array<{ id: NodeId, originId: string, value: string, deleted: boolean }>,
 *   pendingDeletions: string[],
 *   pendingOperations: InsertOperation[]
 * }} RGASnapshot
 */

/**
 * @param {any} value
 * @returns {boolean}
 */
function isPositiveSafeInteger(value) {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

/**
 * Validates that a value is a string containing exactly one Unicode code point.
 * @param {any} value
 * @returns {boolean}
 */
function isSingleCodePoint(value) {
  return typeof value === "string" && Array.from(value).length === 1;
}

/**
 * Creates a fresh normalized InsertOperation containing only validated fields.
 * @param {number} counter
 * @param {string} siteId
 * @param {string} originId
 * @param {string} value
 * @returns {InsertOperation}
 */
function cloneNormalizedInsertOp(counter, siteId, originId, value) {
  return {
    type: "insert",
    id: { counter, siteId },
    originId,
    value
  };
}

/**
 * Validates non-ROOT causal origin syntax, siteId, and strict Lamport counter ordering.
 * Preserves caller-specific error messages via explicit rejection callbacks.
 * @param {string} originId
 * @param {number} childCounter
 * @param {() => never} onInvalidSiteId
 * @param {(origin: NodeId) => never} onCausalViolation
 */
function validateCausalOrigin(originId, childCounter, onInvalidSiteId, onCausalViolation) {
  if (originId === "ROOT") return;
  const origin = parseKey(originId);
  if (!isValidSiteId(origin.siteId)) {
    onInvalidSiteId();
  }
  if (childCounter <= origin.counter) {
    onCausalViolation(origin);
  }
}

/**
 * Validates the top-level structural snapshot envelope and clock header.
 * @param {any} snapshot
 */
function validateSnapshotHeader(snapshot) {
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
}

/**
 * Validates all snapshot node entries, enforces causal invariants and origin presence,
 * and returns normalized staging records without mutating document state.
 * @param {any[]} nodesInput
 * @param {number} maxCounter
 * @returns {{ validatedNodes: Map<string, any>, normalizedEntries: any[] }}
 */
function validateAndNormalizeSnapshotNodes(nodesInput, maxCounter) {
  const validatedNodes = new Map();
  const normalizedEntries = [];

  for (const entry of nodesInput) {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new TypeError("Malformed snapshot: node entry must be an object");
    }
    if (!entry.id || typeof entry.id !== "object" || Array.isArray(entry.id)) {
      throw new TypeError("Malformed snapshot: node missing id object");
    }
    const { counter, siteId } = entry.id;
    if (!isPositiveSafeInteger(counter)) {
      throw new TypeError("Malformed snapshot: node counter must be a positive safe integer");
    }
    if (!isValidSiteId(siteId)) {
      throw new Error("Malformed snapshot: invalid node siteId");
    }
    if (counter > maxCounter) {
      throw new Error(`Malformed snapshot: node counter ${counter} exceeds snapshot counter ${maxCounter}`);
    }
    if (typeof entry.originId !== "string" || entry.originId.length === 0) {
      throw new Error("Malformed snapshot: originId must be a non-empty string");
    }
    if (!isSingleCodePoint(entry.value)) {
      throw new TypeError("Malformed snapshot: value must be a single Unicode code point");
    }
    if (typeof entry.deleted !== "boolean") {
      throw new TypeError("Malformed snapshot: deleted must be a boolean");
    }

    const key = toKey({ counter, siteId });
    if (validatedNodes.has(key)) {
      throw new Error(`Malformed snapshot: duplicate node ID ${key}`);
    }
    if (entry.originId === key) {
      throw new Error(`Malformed snapshot: self-referential origin on ${key}`);
    }
    validateCausalOrigin(
      entry.originId,
      counter,
      () => {
        throw new Error(`Malformed snapshot: invalid origin siteId on ${key}`);
      },
      () => {
        throw new Error(`Malformed snapshot: causal counter violation on ${key}`);
      }
    );

    const normalized = {
      key,
      id: { counter, siteId },
      originId: entry.originId,
      value: entry.value,
      deleted: entry.deleted
    };
    validatedNodes.set(key, normalized);
    normalizedEntries.push(normalized);
  }

  for (const entry of normalizedEntries) {
    if (entry.originId !== "ROOT" && !validatedNodes.has(entry.originId)) {
      throw new Error(`Malformed snapshot: missing origin ${entry.originId} for node ${entry.key}`);
    }
  }

  return { validatedNodes, normalizedEntries };
}

/**
 * Validates pending deletion target keys and filters out keys already integrated in the snapshot.
 * @param {any} pendingDeletionsInput
 * @param {Map<string, any>} validatedNodes
 * @returns {string[]}
 */
function validateSnapshotPendingDeletions(pendingDeletionsInput, validatedNodes) {
  const input = pendingDeletionsInput ?? [];
  if (!Array.isArray(input)) {
    throw new TypeError("Malformed snapshot: pendingDeletions must be an array");
  }
  const validatedPendingDeletions = [];
  for (const targetId of input) {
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
  return validatedPendingDeletions;
}

/**
 * Validates and clones pending insert operations, ensuring none duplicate nodes or
 * depend on origins already integrated in validatedNodes.
 * @param {any} pendingOpsInput
 * @param {number} maxCounter
 * @param {Map<string, any>} validatedNodes
 * @returns {Map<string, InsertOperation>}
 */
function validateSnapshotPendingOperations(pendingOpsInput, maxCounter, validatedNodes) {
  const input = pendingOpsInput ?? [];
  if (!Array.isArray(input)) {
    throw new TypeError("Malformed snapshot: pendingOperations must be an array");
  }
  const validatedPendingOps = new Map();
  for (const op of input) {
    if (!op || typeof op !== "object" || op.type !== "insert" || !op.id || typeof op.id !== "object") {
      throw new TypeError("Malformed snapshot: invalid pendingOperation");
    }
    const { counter, siteId } = op.id;
    if (!isPositiveSafeInteger(counter) || counter > maxCounter) {
      throw new TypeError("Malformed snapshot: invalid pendingOperation counter");
    }
    if (!isValidSiteId(siteId)) {
      throw new Error("Malformed snapshot: invalid pendingOperation siteId");
    }
    if (typeof op.originId !== "string" || op.originId.length === 0) {
      throw new Error("Malformed snapshot: invalid pendingOperation originId");
    }
    if (!isSingleCodePoint(op.value)) {
      throw new TypeError("Malformed snapshot: invalid pendingOperation value");
    }
    const key = toKey({ counter, siteId });
    if (op.originId === key) {
      throw new Error("Malformed snapshot: self-referential pendingOperation");
    }
    validateCausalOrigin(
      op.originId,
      counter,
      () => {
        throw new Error("Malformed snapshot: causal violation in pendingOperation");
      },
      () => {
        throw new Error("Malformed snapshot: causal violation in pendingOperation");
      }
    );
    if (validatedNodes.has(key) || validatedPendingOps.has(key)) {
      throw new Error(`Malformed snapshot: duplicate pendingOperation ID ${key}`);
    }
    if (op.originId === "ROOT" || validatedNodes.has(op.originId)) {
      throw new Error(`Malformed snapshot: pendingOperation ${key} has already-present origin ${op.originId}`);
    }
    validatedPendingOps.set(key, cloneNormalizedInsertOp(counter, siteId, op.originId, op.value));
  }
  return validatedPendingOps;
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

    /** @type {Map<string, RGANode>} */
    this.nodes = new Map([["ROOT", this.root]]);

    /** @type {Map<string, InsertOperation[]>} Map of originId -> Array of waiting InsertOperations */
    this.pendingByOrigin = new Map();

    /** @type {Map<string, InsertOperation>} Map of nodeKey -> InsertOperation for all pending operations */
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
    return {
      origins: this.pendingByOrigin.size,
      operations: this.pendingOpsById.size,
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

    validateSnapshotHeader(snapshot);
    const { validatedNodes, normalizedEntries } = validateAndNormalizeSnapshotNodes(
      snapshot.nodes,
      snapshot.counter
    );
    const validatedPendingDeletions = validateSnapshotPendingDeletions(
      snapshot.pendingDeletions,
      validatedNodes
    );
    const validatedPendingOps = validateSnapshotPendingOperations(
      snapshot.pendingOperations,
      snapshot.counter,
      validatedNodes
    );

    // Commit atomically: ascending counter order guarantees parents integrate before children
    normalizedEntries.sort((a, b) => a.id.counter - b.id.counter);

    for (const entry of normalizedEntries) {
      this._attachNode(entry);
    }

    for (const targetId of validatedPendingDeletions) {
      this.pendingDeletions.add(targetId);
    }

    for (const [key, op] of validatedPendingOps) {
      this._enqueuePendingInsert(key, op);
    }

    this.counter = snapshot.counter;
  }

  /**
   * Inserts text at the specified 0-based visible index.
   * @param {number} index
   * @param {string} text
   * @returns {InsertOperation[]}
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
      const key = toKey(id);

      const op = cloneNormalizedInsertOp(this.counter, this.siteId, currentOriginId, cp);
      this._attachNode({
        id,
        key,
        originId: currentOriginId,
        value: cp,
        deleted: false
      });

      generatedOps.push(op);
      currentOriginId = key; // Chain subsequent character to this node
    }

    return generatedOps;
  }

  /**
   * Deletes the visible character (single Unicode code point) at the specified 0-based index.
   * @param {number} index
   * @returns {DeleteOperation}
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
    const { counter, siteId } = op.id;
    if (!isPositiveSafeInteger(counter)) {
      throw new TypeError("Counter must be a positive safe integer");
    }
    if (typeof siteId !== "string") {
      throw new TypeError("siteId must be a string");
    }
    if (!isValidSiteId(siteId)) {
      throw new Error("Invalid siteId: cannot be empty or contain ':'");
    }
    if (typeof op.originId !== "string" || op.originId.length === 0) {
      throw new Error("originId must be a non-empty string");
    }
    if (!isSingleCodePoint(op.value)) {
      throw new TypeError("value must be a single Unicode code point");
    }

    const nodeKey = toKey({ counter, siteId });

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
    validateCausalOrigin(
      op.originId,
      counter,
      () => {
        throw new Error(`Invalid siteId in originId: "${op.originId}"`);
      },
      (origin) => {
        throw new Error(
          `Causal counter violation: child counter ${counter} must be strictly greater than origin counter ${origin.counter}`
        );
      }
    );

    // Lamport clock synchronization on valid insertion
    this.counter = Math.max(this.counter, counter);

    const normalizedOp = cloneNormalizedInsertOp(counter, siteId, op.originId, op.value);

    // If origin is not yet present, buffer a normalized copy isolated from caller mutations
    if (!this.nodes.has(normalizedOp.originId)) {
      this._enqueuePendingInsert(nodeKey, normalizedOp);
      return { applied: false, status: "buffered" };
    }

    // Origin is present: integrate node and resolve any dependent operations iteratively
    this._integrateInsert(normalizedOp);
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
   * Registers a normalized pending insert operation in both lookup structures.
   * @private
   * @param {string} nodeKey
   * @param {InsertOperation} normalizedOp
   */
  _enqueuePendingInsert(nodeKey, normalizedOp) {
    this.pendingOpsById.set(nodeKey, normalizedOp);
    if (!this.pendingByOrigin.has(normalizedOp.originId)) {
      this.pendingByOrigin.set(normalizedOp.originId, []);
    }
    this.pendingByOrigin.get(normalizedOp.originId).push(normalizedOp);
  }

  /**
   * Creates an RGANode, indexes it in this.nodes, and inserts it into its parent's sorted children.
   * @private
   * @param {{ id: NodeId, key: string, originId: string, value: string, deleted: boolean }} entry
   */
  _attachNode(entry) {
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

  /**
   * Integrates a valid insert operation into the tree.
   * @private
   * @param {InsertOperation} op
   */
  _integrateInsert(op) {
    const nodeKey = toKey(op.id);

    const isDeleted = this.pendingDeletions.has(nodeKey);
    if (isDeleted) {
      this.pendingDeletions.delete(nodeKey);
    }

    this._attachNode({
      id: op.id,
      key: nodeKey,
      originId: op.originId,
      value: op.value,
      deleted: isDeleted
    });
  }

  /**
   * Iteratively unbuffers dependent operations in a FIFO worklist queue.
   * @private
   */
  _resolvePendingIterative(startKey) {
    const queue = [startKey];
    let head = 0;
    while (head < queue.length) {
      const parentKey = queue[head++];
      const waitingOps = this.pendingByOrigin.get(parentKey);
      if (!waitingOps || waitingOps.length === 0) continue;

      this.pendingByOrigin.delete(parentKey);

      for (const op of waitingOps) {
        const childKey = toKey(op.id);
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
