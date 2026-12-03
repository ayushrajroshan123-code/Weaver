# Weaver

### A collaborative plain-text editor powered by a from-scratch RGA CRDT.

Weaver is an experimental collaborative editor built to explore the engineering behind real-time synchronization and distributed systems.

At its core is a hand-written Replicated Growable Array (RGA) Conflict-free Replicated Data Type (CRDT), implemented from scratch without relying on libraries such as Yjs or Automerge.

The project explores deterministic operation ordering, concurrent edits, replica synchronization, dependency handling, and durable document persistence.

---

## Engineering Overview: RGA CRDT

Weaver implements a **Timestamped Insertion (TI) Tree** variant of the Replicated Growable Array ([`core/rga.js`](core/rga.js)), following the tree formulation documented in [docs/rga-spec.md](docs/rga-spec.md).

- **Node Representation:** Each inserted character is stored as a single Unicode code point (`value`) in an `RGANode` with an immutable identifier `{ counter, siteId }`, canonical key `${counter}:${siteId}`, immutable left-predecessor reference `originId`, tombstone flag `deleted`, and an ordered `children` array. Nodes are anchored to a virtual `"ROOT"` sentinel and indexed in a `Map<string, RGANode>` for direct key lookup.
- **Deterministic Ordering & Tie-Breaking:** Concurrent insertions sharing the same `originId` are inserted into `parent.children` in descending order by `(counter, siteId)`, using binary code-unit comparison (`siteA > siteB`) rather than locale-sensitive string comparison.
- **Text Projection:** Visible document text is materialized via an iterative depth-first pre-order traversal (`_traverseIterative`) using an explicit stack, avoiding call-stack limits on long causal chains.
- **Tombstones:** Local and remote deletions mark `node.deleted = true` without unlinking the node from the tree so concurrent or delayed operations referencing that node as an `originId` can still attach cleanly.
- **Out-of-Order Dependency Handling:** Remote insertions whose `originId` has not yet arrived are buffered in `pendingByOrigin` (and indexed in `pendingOpsById`) and drained iteratively via a worklist queue once their parent integrates. Deletions arriving before their target node are recorded in `pendingDeletions` and applied immediately upon node arrival.
- **Lamport Clock & Replay Validation:** Each replica maintains a scalar Lamport clock (`counter = counter + 1` on local insert; `Math.max(counter, op.id.counter)` on remote insert). Identical replayed operations are treated as idempotent no-ops, while conflicting payloads under the same `(counter, siteId)` throw an explicit invariant error.

Weaver has been **tested for convergence under the covered scenarios**, including local API behavior, descending sibling tie-breaking, tombstones, dependency buffering/unbuffering, replay/invariant rejection, Unicode code-point handling, multi-replica convergence, adversarial deterministic delivery schedules, and snapshot export/import.

---

## Features

- **Collaborative Plain-Text Editing:** Multi-client plain-text editing over WebSockets with Unicode code-point diffing (`frontend/text-diff.js`) and cursor/selection preservation across remote updates.
- **Local Workspace & Document Management:** Create, open, rename, duplicate, search, sort, and delete documents, plus a keyboard command palette (`Ctrl+K` / `Cmd+K`, `Ctrl+\` / `Cmd+\`) and session diagnostics popover.
- **Browser Persistence & Unload Recovery:** Debounced queued IndexedDB persistence (`frontend/document-store.js`, `frontend/autosave.js`) paired with a synchronous `localStorage` emergency draft recovery buffer (`frontend/recovery-buffer.js`) for pending edits during page teardown.
- **Reconnection Compatibility Checks:** Structural snapshot compatibility checks (`checkSnapshotCompatibility`) detect divergent local edits before overwriting local document state when reconnecting to a room.
- **Room Snapshot Persistence:** When configured with a room store (enabled by default in `server/start.js` under `data/rooms/`), the WebSocket server validates and atomically persists per-room CRDT snapshots across restarts and late-join syncs.

---

## Architecture

```mermaid
flowchart LR
  subgraph Browser["Browser Client (frontend/)"]
    UI["Workspace & Plain-Text Editor<br/>main.js · index.html · workspace.js<br/>text-diff.js · command-palette.js"]
    Replica["Local CRDT Replica<br/>replication/replica.js (ReplicaSession)<br/>core/rga.js (RGADocument)"]
    IDB["IndexedDB Store & Autosave<br/>document-store.js · autosave.js"]
    Recovery["Emergency Recovery Buffer<br/>recovery-buffer.js (localStorage)"]
    Transport["WebSocket Transport & Compat<br/>replication/ws-transport.js<br/>frontend/collaboration.js"]

    UI -->|"code-point diffs / remote text"| Replica
    UI -->|"debounced writes"| IDB
    UI -->|"unload draft capture"| Recovery
    Recovery -->|"startup recovery flush"| IDB
    Replica <-->|"envelopes & snapshots"| Transport
  end

  subgraph Server["Node.js Server (server/)"]
    WS["WebSocket Server<br/>server/start.js -> server/ws-server.js"]
    ServerRGA["Authoritative Snapshot Validator<br/>core/rga.js (when roomStore enabled)"]
    RoomStore["Atomic File Room Store (optional on API)<br/>server/room-store.js -> data/rooms/*.json"]

    WS <-->|"apply & validate ops/seeds"| ServerRGA
    ServerRGA <-->|"atomic temp + fsync + rename"| RoomStore
  end

  Transport <-->|"WebSocket JSON protocol<br/>join / operation / sync_*"| WS
```

- **Browser Editor & Workspace (`frontend/`):** `main.js` coordinates the Recent workspace, Documents library (`workspace.js`), command palette (`command-palette.js`), diagnostics view, and the `<textarea>` editor. `text-diff.js` translates textarea changes into minimal code-point insertions/deletions and adjusts local selection offsets when remote updates arrive.
- **Local CRDT Replica (`replication/replica.js`, `core/rga.js`):** Every browser tab runs its own `ReplicaSession` wrapping `RGADocument`, which generates local operations, emits operation envelopes, applies remote operations, and produces/restores structural v1 snapshots.
- **Browser Persistence & Recovery (`frontend/document-store.js`, `frontend/autosave.js`, `frontend/recovery-buffer.js`):** Documents persist locally in IndexedDB (`sync-documents`). `DocumentAutosaveController` debounces (350 ms) and serializes writes, while `recovery-buffer.js` captures pending edits synchronously in `localStorage` (`sync:recovery:v1:`) on unload and clears them after a confirmed IndexedDB write.
- **WebSocket Communication (`replication/ws-transport.js`, `frontend/collaboration.js`):** Clients apply edits locally, while reconnection and synchronization are handled separately through the WebSocket protocol (`sync_start`, `sync_request`, `sync_snapshot`, `sync_ack`, `sync_complete`), with concurrent-operation buffering during sync and snapshot compatibility checks before applying remote state.
- **Server Room Management, Relay & Snapshots (`server/start.js`, `server/ws-server.js`, `server/room-store.js`):** The server manages room membership, origin allowlists, rate limits, and operation relay across connected peers. When `roomStore` / `storageDir` is configured (optional on `createSyncWebSocketServer`, enabled by default in `server/start.js`), the server maintains an authoritative per-room `RGADocument` snapshot, validates and applies incoming operations before relaying them, writes atomic SHA-256-keyed JSON room files, and emits `operation_ack` (`durable: true`). When `roomStore` is disabled (`null`), the server acts purely as an in-memory room relay and does not persist state to disk or perform server-side CRDT application.

---

## Design Decisions

1. **Why RGA:** Sequence CRDTs allow concurrent replicas to insert and delete characters without central locking or operational transformation rebasing. Modeling RGA as a Timestamped Insertion Tree with `(counter, siteId)` descending sibling order and tombstones makes concurrent tie-breaking, out-of-order dependency buffering, and late-join snapshot serialization straightforward to implement and test from first principles.
2. **Why a `textarea`:** Weaver intentionally uses a plain-text `<textarea>` rather than a rich-text DOM surface. Keeping the document model as a flat sequence of Unicode code points matches RGA's sequence semantics directly and isolates distributed-systems behavior (diffing, cursor offset adjustment, convergence, and recovery) without rich-text formatting complexity.
3. **Why a relay and snapshots:** Clients apply CRDT edits locally so typing stays immediate and documents persist locally in IndexedDB. A WebSocket server handles room membership, origin/capacity checks, operation broadcast, and late-join snapshot coordination, while file-backed room snapshots (`server/room-store.js`, optional on `createSyncWebSocketServer` and enabled by default in `server/start.js`) preserve room state across disconnects and server restarts without introducing an external database.

---

## Technology Stack

| Layer | Technologies |
| --- | --- |
| Frontend & Bundling | Vanilla JavaScript (ES Modules), HTML, CSS, Vite |
| UI & Typography | Lucide icons, Inter Variable (`@fontsource-variable/inter`) |
| Backend & Transport | Node.js (ES Modules), WebSocket (`ws`) |
| Browser Persistence | IndexedDB (`sync-documents`), `localStorage` (`sync:recovery:v1:*`) |
| Server Persistence | Atomic JSON room snapshot files (`server/room-store.js`) |
| Testing | Node.js built-in test runner (`node:test`, `node:assert/strict`) |

---

## Project Structure

```text
Weaver/
├── .gitignore
├── LICENSE
├── package.json
├── package-lock.json
├── vite.config.js                         # Root re-export of frontend/vite.config.js
├── README.md
├── docs/
│   └── rga-spec.md                        # TI-Tree RGA specification and design notes
├── core/
│   └── rga.js                             # Timestamped Insertion Tree RGA implementation
├── replication/
│   ├── replica.js                         # ReplicaSession wrapper and envelope capture
│   ├── network-simulator.js               # Deterministic in-memory delivery simulator
│   └── ws-transport.js                    # Client WebSocket transport and late-join sync
├── server/
│   ├── start.js                           # CLI entrypoint for the WebSocket server
│   ├── ws-server.js                       # Room relay, origin/limit checks, sync coordinator
│   └── room-store.js                      # Atomic file-backed JSON room snapshot store
├── frontend/
│   ├── index.html                         # Workspace and editor markup
│   ├── styles.css                         # Design tokens, layout, and component styles
│   ├── main.js                            # Application controller and DOM wiring
│   ├── autosave.js                        # Debounced serialized IndexedDB autosave controller
│   ├── collaboration.js                   # Status descriptors, divergence check, invite URLs
│   ├── command-palette.js                 # Keyboard shortcut and command-filtering helpers
│   ├── document-store.js                  # IndexedDB document and CRDT snapshot store
│   ├── recovery-buffer.js                 # Synchronous unload draft recovery buffer
│   ├── text-diff.js                       # Code-point text diffing and caret adjustment
│   ├── workspace.js                       # Search, sorting, rename, and card color helpers
│   └── vite.config.js                     # Vite dev server and build configuration
└── tests/
    ├── autosave-durability.test.js        # Recovery buffer and autosave flush durability
    ├── collaboration-experience.test.js   # State descriptors, divergence check, invite URLs
    ├── command-palette.test.js            # Shortcut matching and command filtering
    ├── document-lifecycle.test.js         # Autosave debouncing, switching, and restore
    ├── document-store.test.js             # IndexedDB persistence and schema validation
    ├── editor-experience.test.js          # Text/emoji diffing and caret preservation
    ├── late-join-sync.test.js             # Snapshot export/import and late-join races
    ├── peer-snapshot-integrity.test.js    # Peer snapshot bounds validation
    ├── phase8a-hardening.test.js          # Origin, payload, and malformed input hardening
    ├── replication-adversarial.test.js    # Adversarial deterministic delivery schedules
    ├── replication.test.js                # Multi-replica envelope exchange and convergence
    ├── rga.test.js                        # Core RGA TI-Tree unit and convergence tests
    ├── room-capacity.test.js              # Room capacity limits and async join cleanup
    ├── room-persistence.test.js           # Atomic file storage and server restart recovery
    ├── text-diff.test.js                  # Code-point diff, cursor, and word-count tests
    ├── workspace-management.test.js       # Filtering, sorting, duplicate, delete, card colors
    └── ws-transport.test.js               # Real WebSocket relay and room isolation tests
```

---

## Getting Started (Windows PowerShell)

### 1. Prerequisites

- **Node.js 20.19+ or 22.12+ (required by Vite).**
- **npm** (included with Node.js).

### 2. Clone and Install

```powershell
git clone https://github.com/ayushrajroshan123-code/Weaver.git
cd Weaver
npm install
```

### 3. Two-Terminal Startup

The WebSocket collaboration server (`npm run server`) and the Vite frontend development server (`npm run dev`) run as **separate processes**. Open two separate PowerShell terminals inside the cloned `Weaver` directory:

**Terminal 1 — Start the backend WebSocket server:**

```powershell
npm run server
```

- Runs `node server/start.js`.
- Default WebSocket endpoint: `ws://127.0.0.1:8080`.
- Default room snapshot directory: `data/rooms` under the repository root (created automatically on first room write unless `SYNC_DATA_DIR` is set).

**Terminal 2 — Start the frontend Vite server:**

```powershell
npm run dev
```

- Runs `vite --config frontend/vite.config.js`.
- Default frontend URL: `http://127.0.0.1:5173/`.
- To point the frontend at a non-default WebSocket server URL, set `$env:VITE_WS_URL = "ws://..."` before starting Vite (or edit the Server URL field in the editor's connection panel).

After both processes are running, open **`http://127.0.0.1:5173/`** in two browser windows or tabs, join the same Room ID with distinct Site IDs, and edit in either window to observe real-time synchronization.

### 4. Room Persistence Behavior

- **CLI server (`npm run server` / `server/start.js`):** Durable file-backed room persistence is **enabled by default**. `server/start.js` sets `defaultDataDir` to `data/rooms` inside the repository, and `SYNC_DATA_DIR` overrides that directory when specified. Snapshot files are stored as `<sha256(roomId)>.json` using atomic write-and-rename (`server/room-store.js`).
- **Programmatic API (`createSyncWebSocketServer` in `server/ws-server.js`):** Room persistence is **optional**. Passing `storageDir` or a custom `roomStore` enables persistence and server-side snapshot validation; omitting both leaves `roomStore` as `null`, in which case the server relays operations and peer snapshots purely in memory without writing files or emitting `operation_ack`.

### 5. Configuration Reference

| Variable | Default | Purpose |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Host interface bound by `server/start.js`. |
| `PORT` | `8080` | Port bound by `server/start.js`. |
| `SYNC_DATA_DIR` | `data/rooms` (relative to repo root) | Directory for atomic JSON room snapshots in `server/start.js`. |
| `ALLOWED_ORIGINS` | `http://127.0.0.1:5173`, `http://localhost:5173`, `http://127.0.0.1:4173`, `http://localhost:4173` (dev loopback) | Comma-separated exact HTTP/HTTPS `Origin` allowlist for WebSocket connections. |
| `VITE_WS_URL` | `ws://<hostname>:8080` (or `wss:` over HTTPS) | Overrides the default WebSocket URL used by the frontend client. |
| `NODE_ENV` | unset | When set to `production`, requires an explicit `ALLOWED_ORIGINS` allowlist. |

> The `SYNC_*` environment variables and `sync-`-prefixed browser storage keys retain the project's earlier Sync name for compatibility.

---

## Testing and Validation

Run the full automated test suite:

```powershell
npm test
```

Run the Vite production build (outputs static assets to `dist/`):

```powershell
npm run build
```

Current verified results:

- `npm test` — **155 tests across 33 suites** (`155 passed, 0 failed, 0 skipped`).
- `npm run build` — **successful**.
- **Tested Categories:** Core RGA TI-Tree operations and multi-replica convergence, adversarial deterministic replication schedules, WebSocket transport and room isolation, late-join snapshot sync and peer snapshot integrity, room capacity and security hardening, durable file-backed room persistence across restarts, IndexedDB document store, autosave durability and recovery buffer, code-point text diffing and word count, workspace management, command palette helpers, and collaboration state/divergence helpers.

> Passing tests verify behavior under the covered scenarios and do not constitute a formal mathematical proof of CRDT correctness.

---

## Limitations

- **No authentication:** Rooms and Site IDs are unauthenticated; anyone permitted by the origin policy who knows a `roomId` can join.
- **No end-to-end encryption:** Operations and snapshots are transmitted as JSON over WebSockets (`ws://` in local development) and stored unencrypted on disk and in browser storage.
- **No tombstone garbage collection:** Deleted characters remain as tombstones in the RGA tree in memory, IndexedDB, and room snapshots.
- **No collaborative undo/redo:** Browser-native textarea undo is not integrated with CRDT inverse operations.
- **No per-edit acknowledgement tracking in the UI:** The server can emit durability acknowledgements, and the transport exposes them, but the frontend does not display or track acknowledgement status for individual edits.

---

## Roadmap

1. Collaborative cursors and presence.
2. Tombstone garbage collection.
3. Authentication.
4. Per-edit acknowledgement status in the UI.

---

## Specification and License

- **CRDT Specification:** [docs/rga-spec.md](docs/rga-spec.md)
- **License:** [MIT License](LICENSE)
