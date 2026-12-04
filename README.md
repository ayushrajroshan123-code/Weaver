# Weaver

**An experimental real-time collaborative plain-text editor built to explore real-time synchronization and distributed systems.**

At its core is a **Replicated Growable Array (RGA) CRDT implemented from scratch** — no Yjs, no Automerge. It explores deterministic operation ordering, concurrent edits, batched replication, and document recovery across browser sessions and optional server persistence.

---

## What Is Weaver?

Weaver lets multiple browser clients edit shared plain-text documents concurrently. Its Replicated Growable Array (RGA) CRDT converges replicas cleanly whenever the same valid operations are eventually delivered, regardless of arrival order.

The repository focuses on the distributed-systems mechanics of collaborative plain-text editing: TI-Tree indexing, causal dependency buffering, batched WebSocket replication, server-side operation identity validation, durable offline operation recovery, safe session-transition serialization, and conflict-preserving reconnection.

- **Status:** Experimental engineering exploration (plain-text collaboration without authentication, end-to-end encryption, or production multi-tenant hardening).
- **Stack:** Vanilla JavaScript (ES Modules), Vite 8, Node.js, `ws`, IndexedDB, `localStorage`, and `node:test`.

---

## Key Capabilities

- **From-scratch RGA CRDT ([`core/rga.js`](core/rga.js)):** Implements a Timestamped Insertion (TI) Tree sequence CRDT over Unicode code points with Lamport counters, binary `siteId` tie-breaking, tombstones, pending causal dependency queues, and iterative stack traversal.
- **Transport-independent local editing & batched delivery ([`replication/replica.js`](replication/replica.js)):** Queues outbound causal envelopes synchronously during local edits so transport drops never disrupt local text state or autosave; dispatches bounded `operation_batch` frames (`128` ops / `49,152` bytes default) with sequence tracking, backpressure handling, and per-operation ACKs (`operation_ack`).
- **Offline recovery & safe reconciliation:** Persists unacknowledged pending envelopes and bounded ACK state alongside structural RGA v1 snapshots in browser IndexedDB, plus synchronous emergency drafts in `localStorage`. On reconnect, reconciles pending offline edits against remote room snapshots without blindly overwriting local changes.
- **Session & storage resilience ([`frontend/core/document-session.js`](frontend/core/document-session.js), [`frontend/document-store.js`](frontend/document-store.js)):** Serializes document opens/creates/Home transitions FIFO via a transition queue with `inFlightDetachPromise` coalescing, serializes IndexedDB mutations per `docId`, isolates corrupted IndexedDB and `localStorage` entries non-destructively, supports BFCache `pagehide`/`pageshow` reconnection, and tracks unresolved storage errors per document.
- **Hardened WebSocket server & optional atomic room store ([`server/ws-server.js`](server/ws-server.js), [`server/room-store.js`](server/room-store.js)):** Validates payloads and operation identity reuse, enforces `Origin`, capacity, snapshot byte bounds, and rate limits, and atomically persists snapshots per room (`temp` + `fsync` + `rename`) when backed by `FileRoomStore`.
- **Workspace UI:** Home/Documents/Editor views with search, sorting, rename, duplicate, delete, command palette (`Ctrl+K` / `Cmd+K`, `Ctrl+\` / `Cmd+\`), connection/conflict panel, and CRDT diagnostics popover.

---

## Important Boundaries & Distinctions

To keep guarantees explicit:

- **Browser-local documents vs. shared collaboration rooms:** Every local IndexedDB record has its own browser-local UUID (`doc.id`) and browser-local metadata (`title`, timestamps) alongside a `roomId`. Editing works completely offline against IndexedDB; edits only synchronize with peers while connected to the shared WebSocket room matching `roomId`. Renaming a document updates local browser metadata and is not replicated over CRDT operations.
- **Browser recovery vs. guaranteed durable storage:** Combining IndexedDB (`sync-documents`) with a synchronous `localStorage` emergency buffer (`sync:recovery:v1:*`) protects drafts across reloads, navigation switches, BFCache restores, and transient IDB write errors. However, browser storage remains best-effort: user clearing of site data, private/incognito session termination, quota exhaustion across both stores, or hard process termination before synchronous handlers run can still lose unpersisted edits.
- **Tested offline reconciliation vs. unrestricted offline-first guarantees:** `ReplicaSession.reconcileWithRemoteSnapshot()` safely prunes already-accepted operations and replays compatible offline edits from the same document lineage when rejoining a room. If local edits belong to an incompatible or untracked lineage relative to the remote room snapshot, Weaver aborts automatic sync with a manual conflict prompt rather than performing arbitrary multi-branch merges.
- **Optional server room persistence vs. guaranteed server durability:** When launched via [`server/start.js`](server/start.js), Weaver enables atomic file-backed persistence under `data/rooms` and issues `operation_ack` (`durable: true`) after `saveRoom` completes. Programmatic callers of `createSyncWebSocketServer` that omit `roomStore` / `storageDir` run an in-memory relay (`durable: false`) with no disk persistence. Even when `FileRoomStore` is enabled, server operation-identity deduplication (`acceptedOpIdentities`) is kept in memory per loaded room.
- **Plain-text collaboration vs. rich-text editing:** Weaver operates exclusively on `<textarea>` plain text indexed by Unicode code points; rich-text marks, formatting trees, and embedded media blocks are outside its scope.

---

## Architecture Overview

```mermaid
flowchart TB
  subgraph Browser["Browser SPA (frontend/)"]
    Main["main.js Composition Root"]
    Shell["ui/shell.js<br>(Home / Documents / Editor Views)"]
    WorkspaceUI["ui/workspace-ui.js & ui/modals.js<br>(Lists, Errors, Rename / Duplicate / Delete)"]
    CollabUI["ui/collaboration-ui.js<br>(Connect, Invite, Conflict Prompt, Ack Sync)"]
    Diagnostics["ui/diagnostics.js"]

    Session["core/document-session.js<br>(FIFO Transitions, Unload Hooks, Per-Doc Errors)"]
    Diff["text-diff.js<br>(Unicode Code-Point Diff & Selection)"]
    Autosave["autosave.js<br>(120 ms Debounce & Serial Flush)"]
    DocStore["document-store.js<br>(IndexedDB sync-documents, Per-Doc Queues)"]
    RecBuf["recovery-buffer.js<br>(Synchronous localStorage sync:recovery:v1:*)"]

    Replica["replication/replica.js<br>(ReplicaSession: Outbound Batch Queue, Reconciliation)"]
    Transport["replication/ws-transport.js<br>(WebSocketTransportAdapter: Sync & Batch Relay)"]
    RGA["core/rga.js<br>(RGADocument TI-Tree)"]

    Main --> Shell & WorkspaceUI & CollabUI & Diagnostics & Session
    Shell -->|"enterWorkspaceView / openDoc"| Session
    WorkspaceUI <-->|"listDocumentsSafe / corruptRecords"| DocStore
    Session --> Diff & Autosave & RecBuf
    Session <--> Replica
    Autosave -->|"updateContent / updateMetadata"| DocStore
    RecBuf -->|"startup recovery (recoverPendingDrafts)"| DocStore
    CollabUI <-->|"syncUiFromReplica"| Session
    CollabUI <--> Transport
    Replica <--> Transport
    Replica --> RGA
  end

  subgraph Backend["Node.js Server (server/)"]
    Start["start.js<br>(Env Config & Graceful Shutdown)"]
    WSServer["ws-server.js<br>(Room Lifecycle, Atomic Batch Apply, Auth/Rate/Cap)"]
    RoomStore["room-store.js<br>(Atomic FileRoomStore: temp + fsync + rename)"]
    ServerRGA["core/rga.js<br>(_server-applier RGADocument)"]

    Start --> WSServer
    WSServer <-->|"validate, apply & saveRoom"| RoomStore
    WSServer --> ServerRGA
  end

  Transport <-->|"WebSocket JSON (join / operation_batch / operation_ack / sync_*)"| WSServer
```

### Component Responsibilities & Boundaries

| Layer / Module | Responsibility | Key Dependencies | Architectural Boundary |
| --- | --- | --- | --- |
| **RGA CRDT Engine** ([`core/rga.js`](core/rga.js)) | TI-Tree node graph, Lamport clocks, tombstones, causal dependency buffering, v1 snapshot export/import | Zero external dependencies | Pure in-memory sequence CRDT; unaware of diffs, network, DOM, or storage |
| **Replica Session** ([`replication/replica.js`](replication/replica.js)) | Generates envelopes, manages FIFO outbound batches & ACKs (`_ackedOpIds` capped at `2048`), validates recovery state, reconciles offline snapshots | `core/rga.js` | Owns in-memory CRDT & replication queue isolation regardless of transport state |
| **WebSocket Transport** ([`replication/ws-transport.js`](replication/ws-transport.js)) | Handles WebSocket room join, late-join sync handshake, buffering during sync, backpressure-aware batch sending, and `operation_ack` routing | `ReplicaSession` (`replication/replica.js`), `frontend/collaboration.js` | Wire protocol adapter; delegates compatibility checks and conflict aborts without discarding local state |
| **Server & Room Persistence** ([`server/start.js`](server/start.js), [`server/ws-server.js`](server/ws-server.js), [`server/room-store.js`](server/room-store.js)) | Origin/rate/capacity checks, room snapshot cache eviction on empty room, atomic per-batch application & disk saves | `core/rga.js`, `ws` | Validates structural invariants & operation identity reuse; in-memory `acceptedOpIdentities` clears when room unloads or server restarts |
| **Session Controller** ([`frontend/core/document-session.js`](frontend/core/document-session.js)) | Coordinates active editor, FIFO transition queue (`transitionChain`), `inFlightDetachPromise`, `pagehide`/`pageshow` store reopen, and per-doc unresolved error `Map` | `ReplicaSession`, `text-diff.js`, `DocumentAutosaveController`, `document-store.js`, `recovery-buffer.js` | Single coordinator preventing cross-session races and premature `recoveryBuffer` deletion |
| **UI & Shell Controllers** (`frontend/main.js`, `frontend/ui/*.js`) | View switching (`shell.js`), Home/Documents library (`workspace-ui.js`), connection panel & invite flow (`collaboration-ui.js`), rename/delete/palette modals (`modals.js`), live replica readout (`diagnostics.js`) | Delegated callbacks wired in [`frontend/main.js`](frontend/main.js) | UI controllers do not mutate CRDT internals directly or clear unresolved storage errors silently |
| **Browser Persistence & Recovery** (`frontend/document-store.js`, `frontend/autosave.js`, `frontend/recovery-buffer.js`) | IndexedDB repository (`enqueueDocWrite` per `docId`, `listDocumentsSafe()`), debounced autosave (`120 ms` in editor session), synchronous `localStorage` fallback & `recoverPendingDrafts()` | `core/rga.js`, `replication/replica.js` | Preserves corrupt IDB/`localStorage` records untouched while allowing healthy docs to load and recover |

---

## Directory Structure

```text
Weaver/
├── core/
│   └── rga.js                         # Dependency-free TI-Tree RGA CRDT engine
├── replication/
│   ├── replica.js                     # ReplicaSession batch queue, validation & reconciliation
│   ├── ws-transport.js                # WebSocketTransportAdapter (join, sync_*, batches, ACKs)
│   └── network-simulator.js           # Deterministic network schedule simulator for tests
├── server/
│   ├── start.js                       # CLI entrypoint reading env config & starting WS server
│   ├── ws-server.js                   # WebSocket relay/sync server & atomic batch processor
│   └── room-store.js                  # Atomic FileRoomStore (per-room JSON snapshots)
├── frontend/
│   ├── index.html                     # SPA shell markup
│   ├── styles.css                     # Application styling
│   ├── main.js                        # Browser composition root wiring controllers
│   ├── vite.config.js                 # Vite 8 configuration (client root: frontend/)
│   ├── text-diff.js                   # Code-point text diff & selection adjustment
│   ├── document-store.js              # IndexedDB repository + safe corruption isolation
│   ├── autosave.js                    # Debounced serialized autosave controller
│   ├── recovery-buffer.js             # Synchronous localStorage emergency recovery & startup sync
│   ├── collaboration.js               # Status descriptors, compatibility checks & invite URLs
│   ├── workspace.js                   # Document sorting, filtering & card colors
│   ├── command-palette.js             # Shortcut matching & command filtering
│   ├── core/
│   │   └── document-session.js        # Session controller, transition queue & error map
│   └── ui/
│       ├── shell.js                   # View routing, sidebar & responsive drawer
│       ├── workspace-ui.js            # Home & Documents lists + unresolved error display
│       ├── collaboration-ui.js        # Connection panel, join room & divergence UI
│       ├── modals.js                  # Rename, delete & command palette dialogs
│       ├── diagnostics.js             # Live siteId, clock & queue popover
│       └── icons.js                   # Lucide icon wrapper
├── docs/
│   └── rga-spec.md                    # TI-Tree RGA specification
├── data/rooms/                        # Default FileRoomStore directory (gitignored via data/)
├── tests/                             # 24 automated unit & integration test suites
├── vite.config.js                     # Top-level Vite reference config
├── package.json                       # Scripts & runtime/dev dependencies
└── LICENSE                            # MIT License
```

---

## Operation Batching, Offline Recovery & Reconciliation

### Batched Delivery & Server Atomicity

- Local inserts and deletions enqueue deterministic causal envelopes (`opId`, `fromSiteId`, `seq`, `op`) immediately into `ReplicaSession`.
- `flushOutbound()` packs pending envelopes into `operation_batch` messages bounded by `DEFAULT_MAX_BATCH_OPS` (`128`) and `DEFAULT_MAX_BATCH_BYTES` (`49,152`), pausing automatically on WebSocket backpressure (`bufferedAmount`).
- On the server, each `operation_batch` is validated against payload size bounds and canonical operation identity, applied atomically on `_server-applier`, checked against room capacity limits (`maxRoomNodes`, `maxSnapshotBytes`), persisted once via `roomStore.saveRoom()`, relayed once to room peers, and acknowledged back with `operation_ack`. Any validation or persistence error leaves server room state and disk files untouched.
- Transient failures requeue batches in monotonic `seq` order; permanent server rejections (`INVALID_BATCH`, `INVALID_OPERATION`, `PAYLOAD_TOO_LARGE`, `ROOM_CAPACITY_EXCEEDED`) move affected operations to `_rejectedOps` rather than retrying indefinitely.

### Persistence, Crash Recovery & Reconnect Reconciliation

- **Dual persistence model:** Editor autosave commits `{ snapshot, replication, title, roomId }` together to IndexedDB (`sync-documents`, debounced `120 ms`). Every local content or title edit, as well as unload/switch boundaries, also writes a synchronous emergency backup to `localStorage` (`sync:recovery:v1:<docId>`) before any asynchronous flush starts. Recovery entries are cleared only after a matching IndexedDB write commits and no newer edits arrived (`_revision === targetRevision`).
- **Session transitions:** Opening a document, creating a document/room, or navigating to Home/Documents serializes through `runSerializedTransition` and coalesces active detaches via `inFlightDetachPromise`. Superseded transitions cancel before activating stale views, while `recordStorageError` / `clearStorageErrorForDoc` isolate unresolved IndexedDB errors per `docId`.
- **Corruption & lifecycle handling:** `listDocumentsSafe()` and `listAllWithStatus()` isolate unreadable records and preserve corrupt entries on disk without blocking healthy documents. `pagehide` / `pageshow` listeners call `documentStore.close()` and `documentStore.reopen()` to restore IndexedDB access cleanly across BFCache transitions.
- **Reconnect reconciliation:** On joining an occupied room, `reconcileWithRemoteSnapshot()` validates unacknowledged outbound envelopes (`pendingOutbound` + in-flight operations) against the room's snapshot, marks already-accepted operations as acknowledged, and queues only missing operations for transmission. On reload from IndexedDB, `restorePersistedState()` + `validateAndNormalizeReplicationState()` reject duplicate `seq` values, causal counter inversions, self-origin inserts, or snapshot-to-envelope mismatches (`CORRUPTED_RECOVERY_STATE`).

---

## Getting Started

### Prerequisites

- **Node.js `20.19+` or `22.12+`** (required by Vite 8)
- **npm**

### Install & Run Locally

```sh
git clone https://github.com/ayushrajroshan123-code/Weaver.git
cd Weaver
npm install
```

Run the backend WebSocket server and Vite dev frontend in two terminals:

```sh
# Terminal 1 — WebSocket server (default: ws://127.0.0.1:8080)
npm run server
```

```sh
# Terminal 2 — Vite frontend (default: http://127.0.0.1:5173/)
npm run dev
```

To point the frontend at a custom WebSocket endpoint at startup:

```powershell
# PowerShell
$env:VITE_WS_URL = "ws://127.0.0.1:9000"
npm run dev
```

```bash
# bash / zsh
VITE_WS_URL=ws://127.0.0.1:9000 npm run dev
```

### Configuration Reference

| Variable | Default | Purpose |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Host interface bound by [`server/start.js`](server/start.js). |
| `PORT` | `8080` | TCP port bound by [`server/start.js`](server/start.js). |
| `SYNC_DATA_DIR` | `data/rooms` (repo root) | Directory used for atomic per-room JSON snapshot files. |
| `ALLOWED_ORIGINS` | Loopback Vite dev/preview origins (`5173`, `4173`) | Comma-separated exact HTTP/HTTPS `Origin` allowlist for WebSocket upgrades. |
| `VITE_WS_URL` | `ws://<hostname>:8080` (`wss:` on HTTPS) | Overrides the default WebSocket server URL in the frontend client. |
| `NODE_ENV` | unset | When set to `production`, requires an explicit `ALLOWED_ORIGINS` allowlist. |

> Note: `SYNC_*` environment variables and `sync-` browser storage keys/database names retain the project's earlier working name for backward compatibility with existing local records.

---

## Testing & Verification

```sh
# Run the full automated test suite (recommended timeout flag before glob on Node test runner)
npm test

# Explicit bounded-timeout run
node --test --test-timeout=4000 tests/**/*.test.js

# Build production frontend bundle to dist/
npm run build
```

- **Automated suite (`tests/*.test.js`):** **239 tests passing across 43 suites (24 test files)** covering TI-Tree CRDT invariants, adversarial delivery schedules, batched WebSocket transport, server operation-identity & atomic persistence, offline reconciliation, durable recovery validation, session transition serialization, corruption isolation, per-doc storage errors, text diffing, command palette, and workspace actions.
  - Note: Backend, RGA, `ReplicaSession`, and WebSocket integration tests run directly against real modules and loopback sockets; browser storage/UI controller unit tests execute in Node using deterministic mocked DOM/IndexedDB/`localStorage` shims.
- **Targeted real-browser verification:** Exercised in isolated Chromium (Brave CDP incognito contexts) against isolated Vite + WebSocket servers covering rapid Home navigation/reopen, rapid multi-document switching, multi-context offline deletion/insertion + page reload + WebSocket reconnect convergence, live BFCache `pagehide`/`pageshow` restoration (`persisted: true`), and selective IndexedDB failure retention/recovery.

---

## Known Limitations

- **Browser storage & quota bounds:** Browser-local documents and recovery entries depend on IndexedDB and `localStorage` quotas and origin storage policies; incognito closures, site-data resets, or simultaneous quota failure across both stores can lose unpersisted local state.
- **Best-effort abrupt termination:** Hard process kills (`SIGKILL`) or OS power loss occurring mid-keystroke or before synchronous event dispatch rely on whichever edits already reached `localStorage` or IndexedDB.
- **Server restart & room eviction semantics:** Server operation deduplication (`acceptedOpIdentities`) is held in memory only per active room load (`roomStates` clears once a room empties or the server restarts). Across restarts/evictions, duplicate-replay safety relies on `RGADocument.applyRemote()` CRDT idempotency against the persisted snapshot rather than persistent server operation-ID logs.
- **Bounded client ACK window:** `ReplicaSession` retains at most the latest `DEFAULT_MAX_TRACKED_ACKED_OP_IDS` (`2048`) settled operation IDs in `_ackedOpIds`. Reconciling after reload depends on remote snapshot state rather than historical ACK IDs older than `2048`.
- **Browser-local metadata & single-user workspace:** Document titles, timestamps, search/sort state, and `doc.id` live locally in the browser rather than inside the replicated CRDT. Sharing uses unauthenticated `roomId` strings and plaintext JSON over WebSockets (protected only by server `Origin` checks, rate limits, and size bounds).
- **No tombstone garbage collection or rich text:** Deleted nodes persist as tombstones inside snapshots, `core/rga.js` traverses the tree linearly per projection ($O(N)$), server defaults cap rooms at `50,000` nodes and `1 MiB` snapshots, native textarea undo/redo is not mapped to CRDT inverse operations, and per-operation ACKs are not shown individually in the editor toolbar.

---

## License

Licensed under the **MIT License** — Copyright (c) 2026 Ayush Raj Roshan. See [`LICENSE`](LICENSE) for full terms.
