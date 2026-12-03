# WEAVER — Core Specification: Replicated Growable Array (RGA)

**Status:** Approved Architecture (Phase 2 Scaffolding)  
**Algorithm Variant:** Timestamped Insertion Tree (TI Tree) RGA  
**Primary Formal References:**
- Attiya, Burckhardt, Gotsman, Morrison, Yang, Zawirski. *"Specification and Complexity of Collaborative Text Editing."* ACM PODC 2016, pp. 259–268. [DOI: 10.1145/2933057.2933090](https://doi.org/10.1145/2933057.2933090)
- Roh, Jeon, Kim, Lee. *"Replicated abstract data types: Building blocks for collaborative applications."* Journal of Parallel and Distributed Computing (JPDC), 2011, 71(3):354–368. [DOI: 10.1016/j.jpdc.2010.12.006](https://doi.org/10.1016/j.jpdc.2010.12.006)
- Shapiro, Preguiça, Baquero, Zawirski. *"A comprehensive study of Convergent and Commutative Replicated Data Types."* INRIA RR-7501, 2011, Specification 19. [HAL inria-00555588](https://inria.hal.science/inria-00555588)

---

## 1. Project Objective

**Weaver** is an educational, real-time collaborative plain-text editor implementing a sequence Conflict-free Replicated Data Type (CRDT) completely from scratch. 

The goal of this core is to deliver a mathematically verified, clean, dependency-free reference implementation of the **Replicated Growable Array (RGA)** that guarantees **Strong Eventual Consistency (SEC)** across distributed peers without central coordination.

---

## 2. Selected RGA Variant: Timestamped Insertion (TI) Tree

While the original RGA algorithm (Roh et al. 2011) was formulated as an explicit doubly-linked list traversed via a linear rightward scan (`addRight`), Weaver implements the **Timestamped Insertion (TI) Tree** formulation proven by Attiya et al. (PODC 2016, Section 4.1):

1. The document is modeled as an $N$-ary tree rooted at a virtual `ROOT` sentinel.
2. Every character node is causally anchored to its left predecessor (`originId`).
3. Concurrent insertions sharing the same predecessor form sibling branches.
4. Linear text is decoded via an **iterative depth-first pre-order traversal**, visiting siblings in **descending timestamp order**.
5. Attiya et al. formally proved (Theorem 1) that this tree traversal produces the exact same character sequence as Roh et al.'s linear linked-list RGA.

---

## 3. Node Model & Identifiers

### 3.1. Node Data Structure
Each node in the TI Tree represents a single Unicode code point:

```typescript
interface NodeId {
  counter: number; // Strictly positive safe integer
  site: string;    // Globally unique replica session ID
}

interface RGANode {
  id: NodeId;           // Immutable identifier
  key: string;          // Canonical serialized string key: `${counter}@${site}`
  originId: string;     // Canonical key of predecessor node ("ROOT" or `${counter}@${site}`)
  value: string | null; // Single Unicode code point (null for ROOT)
  deleted: boolean;     // Tombstone flag
  children: RGANode[];  // Child nodes, maintained in descending sibling order
}
```

### 3.2. Identifier Semantics & Canonical Keys
- **Counter ($c$):** A scalar Lamport timestamp. Must satisfy `Number.isSafeInteger(c) && c > 0`.
- **Site ID ($s$):** A non-empty string unique to the editing session (e.g., UUID v4). Must never be shared across concurrent runtime instances or browser tabs.
- **Canonical Key:** Serialized as `${counter}@${site}`.
- **Fast Lookup:** Nodes are stored in a JavaScript `Map<string, RGANode>` keyed by their canonical key, providing $O(1)$ node retrieval by ID.

### 3.3. Virtual ROOT Sentinel
- The tree always initializes with a virtual root sentinel node:
  ```javascript
  {
    id: { counter: 0, site: "" },
    key: "ROOT",
    originId: null,
    value: null,
    deleted: true,
    children: []
  }
  ```
- The `ROOT` node represents the document boundary prior to index 0.
- `ROOT` is omitted from the visible text output during traversal.

---

## 4. Origin & Sibling Ordering

### 4.1. Origin Semantics
- When a user inserts a character at document position $k$:
  - If $k = 0$ (beginning of the document), `originId = "ROOT"`.
  - If $k > 0$, `originId` is the canonical key of the visible character at position $k - 1$.
- Once assigned, a node's `originId` is **strictly immutable**.

### 4.2. Sibling Comparator
When multiple nodes have the same `originId` (concurrent insertions after the same character), they are sorted as siblings in **descending order**:

$$\text{compareId}(A, B) \quad \text{where} \quad A = (c_A, s_A), \; B = (c_B, s_B)$$

1. **Primary Comparison (Counter):**
   - If $c_A \neq c_B$, the node with the higher counter comes first ($c_A > c_B \implies A$ before $B$).
2. **Secondary Comparison (Site ID Tie-breaker):**
   - If $c_A = c_B$, the node with the lexicographically greater site ID comes first ($s_A > s_B \implies A$ before $B$).
   - Comparison must use **binary code-unit comparison** (`sA < sB ? 1 : (sA > sB ? -1 : 0)`), **never** `String.prototype.localeCompare` (which is host/locale-dependent and breaks convergence).

### 4.3. Justification for Descending Order
- **User Ergonomics:** When a peer types causally later at an anchor position, its counter is higher. Descending order places the newer character immediately adjacent to the anchor, matching the intuitive behavior of "typing at the cursor" by shifting older concurrent text to the right.
- **Literature Fidelity:** Directly matches Attiya et al. (PODC 2016, Section 4.1) and Shapiro et al. (INRIA RR-7501, Specification 19).

---

## 5. Document Traversal (Text Projection)

Linear text is derived from the tree using **Iterative Depth-First Search (DFS) in Pre-Order**:

```text
                  ROOT (omitted from text)
                   │
                   └── X (Visited 1st -> Emits 'X')
                       ├── Z (Visited 2nd -> Emits 'Z')
                       │   └── z (Visited 3rd -> Emits 'z')
                       └── Y (Visited 4th -> Emits 'Y')

                  Rendered Text: "XZzY"
```

### Traversal Invariants
1. **Iterative Stack Execution:** The traversal **must** be implemented iteratively using an explicit array stack. Recursive implementations will exceed V8 call-stack limits on deep causal chains.
2. **Pre-Order Order:** Parent nodes are visited before their child subtrees.
3. **Descending Sibling Traversal:** The children of each node are processed from highest $(c, s)$ to lowest $(c, s)$.
4. **Tombstone Handling:**
   - If `node.deleted === false`: emit `node.value`.
   - If `node.deleted === true`: emit nothing, but **continue traversing its children**.

---

## 6. Mutation Semantics

### 6.1. Insert Operations
- **Payload Schema:**
  ```typescript
  interface InsertOperation {
    type: "insert";
    id: NodeId;
    originId: string;
    value: string;
  }
  ```
- **Local Insert:**
  1. Increment local Lamport counter: `counter = counter + 1`.
  2. Create node with `id = { counter, site: localSiteId }`.
  3. Splice node into `children` of `originId` using binary search insertion.
  4. Broadcast operation.

### 6.2. Delete Operations
- **Payload Schema:**
  ```typescript
  interface DeleteOperation {
    type: "delete";
    targetId: string; // Canonical key of the target node
  }
  ```
- **Local Delete:**
  1. Locate target node by `targetId`.
  2. Set `targetNode.deleted = true`.
  3. Broadcast operation.

### 6.3. Tombstones
- Deleting an element flags `deleted = true` (tombstone).
- Deleted nodes are **never unlinked from the tree**.
- **Reason:** Concurrent or out-of-order insertions may reference a deleted node as their `originId`. Pruning deleted nodes would orphan concurrent edits and corrupt document convergence (proven by Attiya et al. 2016).

---

## 7. Out-of-Order Delivery & Dependency Buffering

In asynchronous networks without causal broadcast guarantees, operations may arrive before their dependencies.

```text
Network delivers: Insert(Child, origin: Parent) BEFORE Insert(Parent)

┌────────────────────────────────────────────────────────┐
│ Dependency Buffer: Map<originKey, Set<InsertOp>>       │
│                                                        │
│  "Parent" ───> [ InsertOp(Child_1), InsertOp(Child_2) ]│
└────────────────────────────────────────────────────────┘
                            │
               Parent arrives and is integrated
                            ▼
     Iterative Worklist Queue drains waiting operations
```

### 7.1. Missing Origin Buffering
- If an `insert` operation arrives and its `originId` is not present in `this.nodes`:
  - The operation is placed into `pendingByOrigin: Map<string, Set<InsertOperation>>`.
  - It remains buffered until its parent node arrives.

### 7.2. Iterative Worklist-Based Resolution
- When any node is successfully integrated into the tree:
  - Check if `pendingByOrigin.has(node.key)`.
  - To prevent call-stack overflows when unbuffering long reverse-delivered chains, resolution **must be executed iteratively using a worklist queue**:
  ```javascript
  const queue = [integratedNode.key];
  while (queue.length > 0) {
    const parentKey = queue.shift();
    const waiting = this.pendingByOrigin.get(parentKey);
    if (!waiting) continue;
    this.pendingByOrigin.delete(parentKey);

    for (const op of waiting) {
      this.integrateNode(op);
      queue.push(op.key);
    }
  }
  ```

### 7.3. Delete Before Insert
- If a `delete(targetId)` arrives before the target node has been inserted:
  - Add `targetId` to `pendingDeletions: Set<string>`.
  - When the node is subsequently inserted, check `pendingDeletions.has(node.key)`. If true, initialize the node with `deleted = true` immediately.

---

## 8. Duplicate Operation & Collision Policy

1. **Identical Duplicates:**
   - If an operation arrives with an ID that already exists in `this.nodes`, and all fields (`originId`, `value`) are identical:
   - **Policy:** **Idempotent No-Op**. Silently ignore.
2. **Conflicting Duplicates:**
   - If an operation arrives with an ID that already exists in `this.nodes`, but has a different `originId` or different `value`:
   - **Policy:** **Fatal Invariant Error**. Throw an explicit exception.
   - *Rationale:* Different payloads under the same `(counter, siteId)` indicate site ID reuse or state corruption. Silently dropping conflicting duplicates causes permanent state divergence between replicas.

---

## 9. Lamport Clock Invariants

1. **Local Advancement:**
   - On every local insert, `localCounter = localCounter + 1`.
2. **Remote Synchronization:**
   - On receiving any remote operation with counter $c_{\text{remote}}$:
   - `localCounter = Math.max(localCounter, c_remote)`.
3. **Safe Integer Guards:**
   - If a remote operation contains a counter that is not a positive safe integer (`!Number.isSafeInteger(c) || c <= 0`), reject the operation to prevent clock corruption.

---

## 10. Unicode Handling

- JavaScript strings index by UTF-16 code units. Characters outside the Basic Multilingual Plane (such as emojis `😀` = `\uD83D\uDE00`) consist of surrogate pairs.
- Weaver represents each node as a **single Unicode code point** (using code-point iterators `for...of` or `Array.from(str)`).
- This prevents splitting surrogate pairs and guarantees correct cursor offsets across multi-byte characters.

---

## 11. Design Limitations & Known Behaviors

### 11.1. Multi-Character Insertion Splitting under Internal Edits
- Multi-character strings (such as typing or pasting `"CAT"`) are inserted as a causal chain:
  - `'C'` attached to cursor predecessor.
  - `'A'` attached to `'C'`.
  - `'T'` attached to `'A'`.
- If another replica concurrently inserts `'D'` anchored to an **internal** node of this chain (e.g. after `'C'`):
  - `'A'` and `'D'` become siblings under `'C'`.
  - If `'D'` has a higher ID than `'A'`, `'D'` sorts before `'A'`.
  - Traversal yields: `"CDAT"`.
- **Honest Assessment:** Causal chaining keeps `"CAT"` together when concurrent edits happen at the word's *anchor* (`ROOT`), but does **not** make multi-character insertions indivisible against concurrent edits targeted at internal characters. This is expected CRDT causality, not an anomaly.

### 11.2. Concurrent Interleaving (RGA Characteristic)
- When two users type concurrently at the exact same location without seeing each other's edits, basic RGA sorts their characters based on individual character timestamps. This is the classic RGA behavior documented in the literature.

---

## 12. Deferred Features (Post-Phase 2)

The following areas are explicitly deferred and must not be treated as solved in the initial core:

1. **Tombstone Garbage Collection:**  
   In long-lived documents, tombstones accumulate in memory. Purging tombstones requires distributed consensus or causal stability tracking (e.g., vector clocks tracking peer watermarks). The initial core keeps all tombstones in memory.
2. **Network Transport & Causal Broadcast:**  
   WebSocket connection lifecycles, reconnection buffers, and transport-level framing are deferred to Phase 6.
3. **Collaborative Undo/Redo:**  
   Selective undo in sequence CRDTs requires undo-tombstone invertibility and will be addressed in future milestones.
