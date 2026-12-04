# Weaver

**An experimental real-time collaborative plain-text editor.**

Weaver explores collaborative editing, CRDTs and distributed systems from first principles. At its core is a Replicated Growable Array (RGA) CRDT implemented from scratch, without Yjs or Automerge.

Multiple browser clients can edit the same document concurrently. Replicas converge when they have integrated the same valid operations, including their dependencies.

> **Project status:** Educational and experimental. Weaver is not a production-ready collaboration service.

## Motivation

Collaborative editing is more than sending text over a WebSocket. Independent replicas must integrate concurrent changes, preserve deterministic ordering, handle missing dependencies and recover from interrupted connections.

Weaver separates these problems into a sequence CRDT, a replication layer, a network transport and persistence mechanisms. The objective is to understand how these layers interact rather than delegate synchronization to an existing collaboration framework.

## Quick start

**Prerequisite:** Node.js 20.19+ or 22.12+.

```sh
git clone https://github.com/ayushrajroshan123-code/Weaver.git
cd Weaver
npm install
```

Start the WebSocket server and frontend in separate terminals:

```sh
# Terminal 1 — WebSocket server
npm run server
```

```sh
# Terminal 2 — Vite frontend
npm run dev
```

Open **http://127.0.0.1:5173**. The default WebSocket endpoint is **ws://127.0.0.1:8080**.

### Try collaborative editing

1. Create a document in the first browser client.
2. Open a second browser client and connect it to the same collaboration room using the document's room ID.
3. Edit the document in both clients and observe the synchronized text.
4. Temporarily disconnect one client, make edits and reconnect to explore reconciliation.

Local document titles and workspace metadata are not shared across browsers. Compatible offline changes can be reconciled; incompatible document lineages require an explicit conflict decision.

## Key capabilities

- **Concurrent editing:** deterministic sequence convergence without a central operation-ordering authority.
- **Replication:** batched WebSocket operations, acknowledgements and synchronization handshakes.
- **Reconnection:** lineage-aware reconciliation of compatible pending operations.
- **Local persistence:** document autosave in IndexedDB and a localStorage recovery buffer.
- **Server durability:** optional file-backed room snapshots.
- **Workspace management:** browser-local document creation, search, renaming and duplication.
- **Diagnostics:** visibility into connection state, replica identity, operation counts and pending CRDT dependencies.

## Architecture

Weaver separates document semantics from synchronization, transport, storage and presentation.

```mermaid
flowchart TD
    subgraph Browser["Browser client"]
        UI["Editor and workspace UI"]
        Session["Document session"]
        Replica["ReplicaSession"]
        RGA["RGA document — TI-Tree"]
        Transport["WebSocket transport"]
        Local["IndexedDB and localStorage"]
        UI <--> Session
        Session <--> Replica
        Replica <--> RGA
        Replica <--> Transport
        Session <--> Local
    end
    subgraph Backend["Node.js server"]
        Server["WebSocket server"]
        Store["Optional room snapshot store"]
        Server <--> Store
    end
    Transport <-->|Operations, ACKs, sync| Server
    Peer["Other browser clients"] <--> Server
```

| Component | Responsibility |
| --- | --- |
| RGA core | Sequence representation, operation integration and deterministic ordering |
| Replication layer | Local replica state, pending operations and synchronization |
| WebSocket transport | Network communication and room synchronization |
| Server | Room management, operation validation, application and relay |
| Document session | Editor lifecycle, document transitions and persistence coordination |
| Browser storage | Local documents, snapshots and recovery state |
| Room store | Optional durable server-side room snapshots |

The server coordinates communication, but CRDT ordering is determined by operation identifiers and sequence rules rather than network arrival order.

## Engineering decisions

### 1. Sequence CRDT

Weaver uses a Timestamped Insertion Tree (TI-Tree) representation of RGA. Inserts reference existing sequence elements and carry unique identifiers derived from a Lamport counter and replica site ID.

Concurrent siblings are ordered deterministically. Deletions leave tombstones so that later operations can still reference previously inserted elements. Operations with missing dependencies are deferred until those dependencies become available.

The core is independent of the DOM, networking and storage.

See [the RGA specification](docs/rga-spec.md) for the underlying sequence model.

### 2. Replication and transport

The replication layer connects local document changes to the WebSocket transport. It tracks outgoing operations, processes remote operations and coordinates synchronization after a connection is established or restored.

<details>
<summary>Operation batching and delivery</summary>

- Operations can be grouped into `operation_batch` messages to reduce message overhead.
- Backpressure handling limits sending when the connection cannot keep up.
- Per-operation acknowledgements support tracking outstanding work.
- Missing CRDT dependencies are deferred by the replica rather than inferred from network arrival order.
- Idempotent CRDT integration helps protect document state against repeated operations.

Acknowledgements are part of the replication protocol; they should not be interpreted as an unconditional end-to-end durability guarantee.

</details>

### 3. Persistence and recovery

Browser persistence and server persistence solve different problems. The browser stores local document state, while the server can retain shared room snapshots.

<details>
<summary>Browser and server durability</summary>

**Browser**

- IndexedDB stores documents, CRDT snapshots and persisted replication state.
- A synchronous localStorage recovery buffer provides an additional best-effort recovery path across reloads and transient write failures.
- Document session transitions coordinate persistence and replication lifecycle safely.
- Recovery logic accounts for interrupted sessions and isolates corrupted saved state without deleting healthy records.

**Server**

- When `SYNC_STORAGE=file` (or `DATABASE_URL` is unset in local development), the standard server entry point persists room snapshots atomically under `data/rooms` using temporary files, `fsync` and rename.
- When `SYNC_STORAGE=postgres` (or `DATABASE_URL` is configured), room snapshots persist losslessly as `BYTEA` in PostgreSQL with `BIGINT` optimistic concurrency and bounded persisted-room/byte quotas (`node server/migrate.js` applies versioned SQL migrations).
- Programmatic server use without a room store operates in memory.
- HTTP endpoints `/healthz` (liveness) and `/readyz` (storage readiness) support container health checks alongside reverse-proxy IP and heartbeat hardening.

Neither browser storage nor file-backed persistence eliminates every possible data-loss scenario.

</details>

### 4. Offline reconciliation

A temporarily disconnected client can continue editing its local replica. When connectivity returns, synchronization determines whether pending operations are compatible with the room's document lineage.

<details>
<summary>Reconciliation and conflict policy</summary>

- Compatible pending operations can be replayed and reconciled.
- Incompatible lineages surface a conflict instead of silently merging unrelated document histories.
- Recovery and synchronization are distinct: restoring a local document does not itself guarantee that the restored state can be merged into a remote room.

Weaver does not provide automatic arbitrary history merging.

</details>

## Testing and verification

Run the automated tests and production build:

```sh
npm test
npm run build
```

The test suite covers engineering concerns including:

- CRDT convergence, ordering and missing dependencies.
- Concurrent edits and adversarial operation delivery.
- Batched replication and acknowledgement behavior.
- Late joins, disconnections and reconnection.
- Offline reconciliation and conflict handling.
- Browser persistence, recovery and document session safety.
- Server validation and room persistence.

Core CRDT, replication and WebSocket server tests execute against real modules and loopback sockets, while browser persistence and UI controller tests execute in Node using deterministic DOM and storage shims. The test runner reports the current test and suite counts.

## Boundaries and limitations

| Area | Current boundary |
| --- | --- |
| Editing | Plain text through a native textarea; no rich-text formatting or embedded media |
| Sharing | CRDT text is shared by room ID; document titles and workspace metadata remain browser-local |
| Offline recovery | Compatible histories can be reconciled; arbitrary divergent histories cannot |
| Durability | Browser storage is best-effort; server durability depends on room-store configuration |
| Scalability | Tombstones are retained; bounded room, message and snapshot sizes constrain long-lived documents |
| Delivery | Server operation-ID deduplication is in memory per loaded room; client acknowledgement tracking is bounded |
| Undo and redo | Native textarea history is not mapped to CRDT-level inverse operations |
| Security | No authentication, end-to-end encryption or production-grade multi-tenant isolation |

Do not use Weaver to store sensitive information or expose it as a public collaboration service without additional security and operational controls.

## Technology stack

| Layer | Technology |
| --- | --- |
| Frontend | Vanilla JavaScript, HTML and CSS |
| Build tooling | Vite |
| Server | Node.js |
| Transport | WebSocket |
| Synchronization | Custom RGA CRDT |
| Server persistence | PostgreSQL (`pg`) or file-backed room store |
| Browser persistence | IndexedDB and localStorage |
| Testing | Node.js test runner |

## Configuration

<details>
<summary>Environment variables</summary>

| Variable | Purpose |
| --- | --- |
| `HOST` | Server bind address; defaults to `127.0.0.1` (`0.0.0.0` on Render) |
| `PORT` | Server port; defaults to `8080` |
| `SYNC_STORAGE` | Room store backend (`file`, `postgres` or `memory`) |
| `DATABASE_URL` | PostgreSQL connection string for `SYNC_STORAGE=postgres` (backend only) |
| `DATABASE_URL_UNPOOLED` | Direct unpooled PostgreSQL connection string preferred by `node server/migrate.js` |
| `SYNC_DATA_DIR` | File-backed room snapshot directory; defaults to `data/rooms` in the standard entry point |
| `ALLOWED_ORIGINS` | Exact HTTP/HTTPS WebSocket origin allowlist |
| `SYNC_TRUST_PROXY_HOPS` | Reverse-proxy hop count for `X-Forwarded-For` (`0` locally, `1` behind Render LB) |
| `SYNC_MAX_PERSISTED_ROOMS` | Maximum persisted rooms enforced atomically on creation (PostgreSQL) |
| `SYNC_MAX_PERSISTED_BYTES` | Maximum cumulative persisted snapshot bytes enforced atomically across creates and updates |
| `VITE_WS_URL` | Frontend WebSocket endpoint (`wss://` required for HTTPS production builds) |
| `NODE_ENV` | Runtime environment; production requires explicit allowed origins |

See [.env.example](.env.example), [render.yaml](render.yaml) and [vercel.json](vercel.json) for deployment templates. Run `node server/migrate.js` before starting a PostgreSQL-backed server.

Example using an alternate server port:

```sh
# Terminal 1
PORT=9000 npm run server

# Terminal 2
VITE_WS_URL=ws://127.0.0.1:9000 npm run dev
```

In Windows PowerShell:

```powershell
# Terminal 1
$env:PORT = "9000"
npm run server

# Terminal 2
$env:VITE_WS_URL = "ws://127.0.0.1:9000"
npm run dev
```

</details>

## Project structure

```text
Weaver/
├── core/          # Dependency-free RGA CRDT
├── replication/   # Replica state and WebSocket transport
├── server/        # WebSocket server and room persistence
├── frontend/      # Browser UI, sessions and local storage
├── docs/          # Technical documentation
├── tests/         # Automated tests
├── README.md
└── LICENSE
```

For a deeper understanding of the sequence algorithm, start with [docs/rga-spec.md](docs/rga-spec.md) and the implementation in [core/rga.js](core/rga.js).

## License

[MIT License](LICENSE).

Copyright (c) 2026 Ayush Raj Roshan.
