/**
 * WEAVER — Client-Side WebSocket Transport Adapter
 *
 * Implements the ReplicaSession transport interface (`send(envelope)`) over
 * a WebSocket connection, manages room join and late-join synchronization
 * handshakes, buffers concurrent operations arriving during sync, and forwards
 * incoming operation envelopes directly to `ReplicaSession.receive()`.
 */

import {
  DEFAULT_MAX_BATCH_OPS,
  DEFAULT_MAX_BATCH_BYTES,
  DEFAULT_MAX_IN_FLIGHT_BATCHES
} from "./replica.js";

const DEFAULT_MAX_BUFFERED_BYTES = 262144;
const BACKPRESSURE_POLL_MS = 15;

function areSnapshotsIdentical(localSnap, remoteSnap) {
  if (!localSnap || !remoteSnap) return false;
  if (localSnap.counter !== remoteSnap.counter) return false;
  const localNodes = Array.isArray(localSnap.nodes) ? localSnap.nodes : [];
  const remoteNodes = Array.isArray(remoteSnap.nodes) ? remoteSnap.nodes : [];
  if (localNodes.length !== remoteNodes.length) return false;
  const localDels = Array.isArray(localSnap.pendingDeletions) ? localSnap.pendingDeletions : [];
  const remoteDels = Array.isArray(remoteSnap.pendingDeletions) ? remoteSnap.pendingDeletions : [];
  if (localDels.length !== remoteDels.length) return false;
  const localOps = Array.isArray(localSnap.pendingOperations) ? localSnap.pendingOperations : [];
  const remoteOps = Array.isArray(remoteSnap.pendingOperations) ? remoteSnap.pendingOperations : [];
  if (localOps.length !== remoteOps.length) return false;

  const remoteByKey = new Map();
  for (const rn of remoteNodes) {
    remoteByKey.set(`${rn.id.counter}:${rn.id.siteId}`, rn);
  }
  for (const ln of localNodes) {
    const rn = remoteByKey.get(`${ln.id.counter}:${ln.id.siteId}`);
    if (!rn || rn.originId !== ln.originId || rn.value !== ln.value || Boolean(rn.deleted) !== Boolean(ln.deleted)) {
      return false;
    }
  }
  const remoteDelSet = new Set(remoteDels);
  for (const d of localDels) {
    if (!remoteDelSet.has(d)) return false;
  }
  const remoteOpByKey = new Map();
  for (const op of remoteOps) {
    remoteOpByKey.set(`${op.id.counter}:${op.id.siteId}`, op);
  }
  for (const op of localOps) {
    const rop = remoteOpByKey.get(`${op.id.counter}:${op.id.siteId}`);
    if (!rop || rop.originId !== op.originId || rop.value !== op.value) {
      return false;
    }
  }
  return true;
}

export class WebSocketTransportAdapter {
  /**
   * @param {{
   *   url: string,
   *   roomId: string,
   *   replica?: any,
   *   siteId?: string,
   *   WebSocketImpl?: typeof WebSocket,
   *   onRemoteOperation?: (info: { envelope: any, result: any }) => void,
   *   onOperationAck?: (info: { roomId: string, opId: string, durable: boolean }) => void,
   *   onSyncStateChange?: (info: { state: string, syncId?: string | null, solo?: boolean, memberCount?: number, durable?: boolean }) => void,
   *   checkSyncCompatibility?: (info: { localSnapshot: any, remoteSnapshot: any }) => { compatible: boolean, reason?: string },
   *   seedRoomOnSoloJoin?: boolean,
   *   replaceReplicaForSync?: (siteId: string) => any,
   *   onReplicaReplaced?: (replica: any) => void,
   *   onError?: (err: Error) => void,
   *   onClose?: (event: any) => void
   * }} options
   */
  constructor(options) {
    if (!options || typeof options !== "object") {
      throw new TypeError("WebSocketTransportAdapter options must be an object");
    }
    if (typeof options.url !== "string" || options.url.length === 0) {
      throw new TypeError("url must be a non-empty string");
    }
    if (typeof options.roomId !== "string" || options.roomId.trim().length === 0) {
      throw new TypeError("roomId must be a non-empty string");
    }

    const resolvedSiteId = options.siteId ?? options.replica?.getSiteId();
    if (typeof resolvedSiteId !== "string" || resolvedSiteId.length === 0 || resolvedSiteId.includes(":")) {
      throw new TypeError("siteId must be a non-empty string without ':'");
    }

    const WebSocketImpl = options.WebSocketImpl ?? globalThis.WebSocket;
    if (typeof WebSocketImpl !== "function") {
      throw new TypeError("WebSocket implementation is unavailable");
    }

    this.url = options.url;
    this.roomId = options.roomId;
    this.siteId = resolvedSiteId;
    this.requiresAck = true;
    this.maxBatchOps =
      typeof options.maxBatchOps === "number" && options.maxBatchOps > 0
        ? options.maxBatchOps
        : DEFAULT_MAX_BATCH_OPS;
    this.maxBatchBytes =
      typeof options.maxBatchBytes === "number" && options.maxBatchBytes > 0
        ? options.maxBatchBytes
        : DEFAULT_MAX_BATCH_BYTES;
    this.maxInFlightBatches =
      typeof options.maxInFlightBatches === "number" && options.maxInFlightBatches > 0
        ? options.maxInFlightBatches
        : DEFAULT_MAX_IN_FLIGHT_BATCHES;
    this._maxBufferedBytes =
      typeof options.maxBufferedBytes === "number" && options.maxBufferedBytes > 0
        ? options.maxBufferedBytes
        : DEFAULT_MAX_BUFFERED_BYTES;

    this._WebSocketImpl = WebSocketImpl;
    this._onRemoteOperation = typeof options.onRemoteOperation === "function" ? options.onRemoteOperation : null;
    this._onOperationAck = typeof options.onOperationAck === "function" ? options.onOperationAck : null;
    this._onSyncStateChange = typeof options.onSyncStateChange === "function" ? options.onSyncStateChange : null;
    this._checkSyncCompatibility =
      typeof options.checkSyncCompatibility === "function" ? options.checkSyncCompatibility : null;
    this._reconcileOnSync =
      options.reconcileOnSync !== undefined
        ? Boolean(options.reconcileOnSync)
        : this._checkSyncCompatibility === null;
    this._seedRoomOnSoloJoin = options.seedRoomOnSoloJoin === true;
    this._replaceReplicaForSync =
      typeof options.replaceReplicaForSync === "function" ? options.replaceReplicaForSync : null;
    this._onReplicaReplaced = typeof options.onReplicaReplaced === "function" ? options.onReplicaReplaced : null;
    this._onError = typeof options.onError === "function" ? options.onError : null;
    this._onClose = typeof options.onClose === "function" ? options.onClose : null;

    this._ws = null;
    this._replica = null;
    this._connected = false;
    this._joined = false;
    this._syncState = "disconnected";
    this._pendingSyncId = null;
    this._joinedMsg = null;
    this._syncOpBuffer = [];
    this._backpressureTimer = null;

    if (options.replica !== undefined && options.replica !== null) {
      this.attachReplica(options.replica);
    }
  }

  /**
   * Attaches a ReplicaSession and registers this adapter as its outbound transport.
   * @param {any} replica
   */
  attachReplica(replica) {
    if (
      !replica ||
      typeof replica.getSiteId !== "function" ||
      typeof replica.receive !== "function" ||
      typeof replica.setTransport !== "function"
    ) {
      throw new TypeError("replica must be a ReplicaSession instance");
    }
    if (replica.getSiteId() !== this.siteId) {
      throw new Error(`Replica siteId "${replica.getSiteId()}" does not match adapter siteId "${this.siteId}"`);
    }

    this._replica = replica;
    replica.setTransport(this);
  }

  /**
   * Connects to the WebSocket server, joins the configured room, and completes
   * late-join snapshot synchronization if other synchronized peers exist.
   * Resolves with the server's `joined` confirmation payload.
   * @returns {Promise<{ type: "joined", roomId: string, siteId: string, memberCount: number }>}
   */
  connect() {
    if (this._ws !== null) {
      return Promise.reject(new Error("WebSocketTransportAdapter is already connected or connecting"));
    }

    return new Promise((resolve, reject) => {
      let settled = false;
      const ws = new this._WebSocketImpl(this.url);
      this._ws = ws;
      this._syncState = "connecting";
      this._pendingSyncId = null;
      this._joinedMsg = null;
      this._syncOpBuffer = [];
      this._onSyncStateChange?.({ state: "connecting" });

      const failJoin = (err) => {
        if (!settled) {
          settled = true;
          this._joined = false;
          this._syncState = "disconnected";
          this._pendingSyncId = null;
          this._syncOpBuffer = [];
          try {
            if (ws.readyState === this._WebSocketImpl.OPEN || ws.readyState === this._WebSocketImpl.CONNECTING) {
              ws.close();
            }
          } catch {
            // ignore close cleanup error
          }
          reject(err);
        }
      };

      const drainBufferedOperations = () => {
        if (!this._replica) {
          this._syncOpBuffer = [];
          return;
        }
        while (this._syncOpBuffer.length > 0) {
          const envelope = this._syncOpBuffer.shift();
          const result = this._replica.receive(envelope);
          this._onRemoteOperation?.({ envelope, result });
        }
      };

      ws.addEventListener("open", () => {
        this._connected = true;
        this._syncState = "connected";
        this._onSyncStateChange?.({ state: "connected", syncId: null });
        ws.send(
          JSON.stringify({
            type: "join",
            roomId: this.roomId,
            siteId: this.siteId,
            sync: this._replica !== null
          })
        );
      });

      ws.addEventListener("message", (event) => {
        let msg;
        try {
          msg = JSON.parse(typeof event.data === "string" ? event.data : String(event.data));
        } catch {
          const parseErr = new Error("Received malformed JSON from WebSocket server");
          if (!settled) failJoin(parseErr);
          else this._onError?.(parseErr);
          return;
        }

        if (!msg || typeof msg !== "object") {
          return;
        }

        if (msg.type === "sync_start") {
          this._syncState = "synchronizing";
          this._pendingSyncId = msg.syncId;
          this._onSyncStateChange?.({ state: "synchronizing", syncId: msg.syncId });
          return;
        }

        if (msg.type === "joined" && !this._joined) {
          this._joined = true;
          this._joinedMsg = msg;
          if (this._syncState !== "synchronizing") {
            const pending =
              this._replica && typeof this._replica.getPendingCount === "function"
                ? this._replica.getPendingCount()
                : { operations: 0, deletions: 0 };
            const hasLocalState =
              Boolean(this._replica) &&
              (this._replica.getCounter() > 0 ||
                pending.operations > 0 ||
                pending.deletions > 0 ||
                (typeof this._replica.exportSnapshot === "function" &&
                  this._replica.exportSnapshot().nodes.length > 0));

            if (this._seedRoomOnSoloJoin && msg.durableRooms === true && hasLocalState) {
              try {
                ws.send(
                  JSON.stringify({
                    type: "sync_seed",
                    roomId: this.roomId,
                    snapshot: this._replica.exportSnapshot()
                  })
                );
              } catch (err) {
                failJoin(err);
              }
              return;
            }

            this._syncState = "synchronized";
            this._onSyncStateChange?.({
              state: "synchronized",
              syncId: null,
              solo: msg.memberCount === 1,
              memberCount: msg.memberCount
            });
            settled = true;
            resolve(msg);
            this._replica?.flushOutbound?.();
          }
          return;
        }

        if (msg.type === "room_seeded" && this._joined && !settled) {
          this._syncState = "synchronized";
          this._onSyncStateChange?.({
            state: "synchronized",
            syncId: null,
            solo: this._joinedMsg?.memberCount === 1,
            memberCount: this._joinedMsg?.memberCount,
            durable: msg.durable === true
          });
          settled = true;
          resolve(this._joinedMsg);
          this._replica?.flushOutbound?.();
          return;
        }

        if (msg.type === "sync_request") {
          if (!this._replica || this._syncState !== "synchronized") {
            return;
          }
          try {
            const snapshot = this._replica.exportSnapshot();
            ws.send(
              JSON.stringify({
                type: "sync_snapshot",
                roomId: this.roomId,
                syncId: msg.syncId,
                targetSiteId: msg.targetSiteId,
                fromSiteId: this.siteId,
                snapshot
              })
            );
          } catch (err) {
            this._onError?.(err);
          }
          return;
        }

        if (msg.type === "sync_snapshot") {
          if (
            this._syncState !== "synchronizing" ||
            msg.syncId !== this._pendingSyncId ||
            !this._replica
          ) {
            const unexpectedErr = new Error("Rejected unexpected or mismatched sync_snapshot");
            if (!settled) failJoin(unexpectedErr);
            else this._onError?.(unexpectedErr);
            return;
          }

          try {
            const pending =
              typeof this._replica.getPendingCount === "function"
                ? this._replica.getPendingCount()
                : { operations: 0, deletions: 0 };
            const isNonEmpty =
              this._replica.getCounter() > 0 ||
              pending.operations > 0 ||
              pending.deletions > 0 ||
              (typeof this._replica.exportSnapshot === "function" &&
                this._replica.exportSnapshot().nodes.length > 0);

            const unacknowledgedOps =
              typeof this._replica.getUnacknowledgedOutbound === "function"
                ? this._replica.getUnacknowledgedOutbound()
                : [];

            let compatResult = null;
            if (isNonEmpty && this._checkSyncCompatibility && typeof this._replica.exportSnapshot === "function") {
              const localSnapshot = this._replica.exportSnapshot();
              compatResult = this._checkSyncCompatibility({
                localSnapshot,
                remoteSnapshot: msg.snapshot,
                unacknowledgedOps
              });
              if (!compatResult || !compatResult.compatible) {
                const conflictErr = new Error(
                  "Local edits diverge from the active room snapshot and were preserved safely offline."
                );
                conflictErr.code = "SYNC_DIVERGENCE_CONFLICT";
                conflictErr.conflict = {
                  reason: compatResult?.reason ?? "divergent_local_state",
                  localSnapshot,
                  remoteSnapshot: msg.snapshot
                };
                throw conflictErr;
              }
            }

            const alreadyMatchesRemote =
              isNonEmpty &&
              ((compatResult && compatResult.identical) ||
                (typeof this._replica.exportSnapshot === "function" &&
                  areSnapshotsIdentical(this._replica.exportSnapshot(), msg.snapshot)));

            if (
              isNonEmpty &&
              this._reconcileOnSync &&
              typeof this._replica.reconcileWithRemoteSnapshot === "function"
            ) {
              this._replica.reconcileWithRemoteSnapshot(msg.snapshot);
            } else if (alreadyMatchesRemote) {
              // Keep existing replica & unacknowledged ops intact for idempotent flush after sync
            } else if (isNonEmpty && this._replaceReplicaForSync) {
              const previousReplica = this._replica;
              const freshReplica = this._replaceReplicaForSync(this.siteId);
              freshReplica.importSnapshot(msg.snapshot);
              if (previousReplica !== freshReplica) {
                previousReplica.setTransport(null);
              }
              this.attachReplica(freshReplica);
              this._onReplicaReplaced?.(freshReplica);
            } else {
              this._replica.importSnapshot(msg.snapshot);
            }
            drainBufferedOperations();
            ws.send(
              JSON.stringify({
                type: "sync_ack",
                roomId: this.roomId,
                syncId: msg.syncId
              })
            );
          } catch (err) {
            if (!settled) failJoin(err);
            else this._onError?.(err);
          }
          return;
        }

        if (msg.type === "sync_complete") {
          if (this._syncState !== "synchronizing" || msg.syncId !== this._pendingSyncId) {
            return;
          }
          try {
            drainBufferedOperations();
            this._syncState = "synchronized";
            this._pendingSyncId = null;
            this._onSyncStateChange?.({ state: "synchronized", syncId: msg.syncId });
            settled = true;
            resolve(this._joinedMsg);
            this._replica?.flushOutbound?.();
          } catch (err) {
            if (!settled) failJoin(err);
            else this._onError?.(err);
          }
          return;
        }

        if (msg.type === "operation") {
          if (this._syncState === "synchronizing") {
            this._syncOpBuffer.push(msg.envelope);
            return;
          }
          if (this._replica) {
            try {
              const result = this._replica.receive(msg.envelope);
              this._onRemoteOperation?.({ envelope: msg.envelope, result });
            } catch (err) {
              this._onError?.(err);
            }
          } else {
            this._onRemoteOperation?.({ envelope: msg.envelope, result: null });
          }
          return;
        }

        if (msg.type === "operation_batch") {
          const envelopes = Array.isArray(msg.envelopes) ? msg.envelopes : [];
          if (this._syncState === "synchronizing") {
            this._syncOpBuffer.push(...envelopes);
            return;
          }
          if (this._replica) {
            try {
              for (const envelope of envelopes) {
                const result = this._replica.receive(envelope);
                this._onRemoteOperation?.({ envelope, result });
              }
            } catch (err) {
              this._onError?.(err);
            }
          } else {
            for (const envelope of envelopes) {
              this._onRemoteOperation?.({ envelope, result: null });
            }
          }
          return;
        }

        if (msg.type === "operation_ack") {
          const rawOpIds = Array.isArray(msg.opIds)
            ? msg.opIds
            : typeof msg.opId === "string"
              ? [msg.opId]
              : [];
          const seen = new Set();
          const candidateOpIds = [];
          for (const id of rawOpIds) {
            if (typeof id === "string" && id.length > 0 && !seen.has(id)) {
              seen.add(id);
              candidateOpIds.push(id);
            }
          }
          this._replica?.acknowledgeOperations?.(candidateOpIds, { durable: msg.durable === true });
          const ackedIds =
            this._replica && typeof this._replica.isOperationAcked === "function"
              ? candidateOpIds.filter((id) => this._replica.isOperationAcked(id))
              : candidateOpIds;
          for (const opId of ackedIds) {
            this._onOperationAck?.({
              roomId: msg.roomId,
              opId,
              opIds: ackedIds,
              durable: msg.durable === true
            });
          }
          return;
        }

        if (msg.type === "error") {
          const serverErr = new Error(`Server error [${msg.code}]: ${msg.message}`);
          serverErr.code = msg.code;
          if (msg.opId !== undefined) {
            serverErr.opId = msg.opId;
          }
          if (msg.opIds !== undefined) {
            serverErr.opIds = msg.opIds;
          }
          const errOpIds = Array.isArray(msg.opIds)
            ? msg.opIds
            : typeof msg.opId === "string"
              ? [msg.opId]
              : [];

          if (settled) {
            if (
              msg.code === "INVALID_OPERATION" ||
              msg.code === "ROOM_CAPACITY_EXCEEDED" ||
              msg.code === "INVALID_BATCH" ||
              msg.code === "INVALID_ENVELOPE" ||
              msg.code === "SENDER_MISMATCH" ||
              msg.code === "PAYLOAD_TOO_LARGE"
            ) {
              if (errOpIds.length > 0) {
                this._replica?.markOperationsRejected?.(errOpIds, serverErr);
              }
            } else if (msg.code === "PERSISTENCE_FAILED") {
              this._replica?.requeueInFlight?.(errOpIds.length > 0 ? errOpIds : null);
            } else if (msg.code === "RATE_LIMIT_EXCEEDED") {
              this._replica?.requeueInFlight?.();
            }
          }

          if (!settled) {
            failJoin(serverErr);
          } else {
            this._onError?.(serverErr);
          }
        }
      });

      ws.addEventListener("error", () => {
        const err = new Error("WebSocket connection error");
        if (!settled) {
          failJoin(err);
        } else {
          this._onError?.(err);
        }
      });

      ws.addEventListener("close", (event) => {
        this._clearTimers();
        this._connected = false;
        this._joined = false;
        this._syncState = "disconnected";
        this._pendingSyncId = null;
        this._syncOpBuffer = [];
        this._ws = null;
        this._replica?.requeueInFlight?.();
        if (!settled) {
          failJoin(new Error(`WebSocket closed before joining room (code: ${event.code})`));
        }
        this._onClose?.(event);
      });
    });
  }

  _clearTimers() {
    if (this._backpressureTimer !== null) {
      clearTimeout(this._backpressureTimer);
      this._backpressureTimer = null;
    }
  }

  _scheduleBackpressureFlush() {
    if (this._backpressureTimer !== null || !this._connected || this._syncState !== "synchronized") {
      return;
    }
    this._backpressureTimer = setTimeout(() => {
      this._backpressureTimer = null;
      if (this.canSend()) {
        this._replica?.flushOutbound?.();
      }
    }, BACKPRESSURE_POLL_MS);
  }

  isBackpressured() {
    return Boolean(
      this._ws &&
      typeof this._ws.bufferedAmount === "number" &&
      this._ws.bufferedAmount > this._maxBufferedBytes
    );
  }

  canSend() {
    if (
      !this._ws ||
      !this._connected ||
      !this._joined ||
      this._syncState !== "synchronized" ||
      this._ws.readyState !== this._WebSocketImpl.OPEN
    ) {
      return false;
    }
    if (this.isBackpressured()) {
      this._scheduleBackpressureFlush();
      return false;
    }
    return true;
  }

  /**
   * Sends a single replication envelope to the joined room via WebSocket.
   * Implements ReplicaSession's transport interface.
   * @param {any} envelope
   */
  send(envelope) {
    if (
      !this._ws ||
      !this._connected ||
      !this._joined ||
      this._syncState !== "synchronized" ||
      this._ws.readyState !== this._WebSocketImpl.OPEN
    ) {
      throw new Error("Cannot send envelope: WebSocket transport is not synchronized in a room");
    }

    this._ws.send(
      JSON.stringify({
        type: "operation",
        roomId: this.roomId,
        envelope
      })
    );
  }

  /**
   * Sends a bounded batch of replication envelopes to the joined room via WebSocket.
   * Returns `false` if socket send buffer backpressure requires pausing.
   * @param {Array<any>} envelopes
   * @returns {boolean}
   */
  sendBatch(envelopes) {
    if (
      !this._ws ||
      !this._connected ||
      !this._joined ||
      this._syncState !== "synchronized" ||
      this._ws.readyState !== this._WebSocketImpl.OPEN
    ) {
      throw new Error("Cannot send operation batch: WebSocket transport is not synchronized in a room");
    }
    if (!Array.isArray(envelopes) || envelopes.length === 0) {
      return true;
    }
    if (this.isBackpressured()) {
      this._scheduleBackpressureFlush();
      return false;
    }

    this._ws.send(
      JSON.stringify({
        type: "operation_batch",
        roomId: this.roomId,
        envelopes
      })
    );
    return true;
  }

  /**
   * Closes the WebSocket connection cleanly.
   * @returns {Promise<void>}
   */
  close() {
    this._clearTimers();
    if (!this._ws) {
      this._connected = false;
      this._joined = false;
      this._syncState = "disconnected";
      this._pendingSyncId = null;
      this._syncOpBuffer = [];
      return Promise.resolve();
    }

    const ws = this._ws;
    if (ws.readyState === this._WebSocketImpl.CLOSED) {
      this._ws = null;
      this._connected = false;
      this._joined = false;
      this._syncState = "disconnected";
      this._pendingSyncId = null;
      this._syncOpBuffer = [];
      return Promise.resolve();
    }

    return new Promise((resolve) => {
      ws.addEventListener("close", () => resolve(), { once: true });
      ws.close();
    });
  }

  isConnected() {
    return this._connected;
  }

  isJoined() {
    return this._joined;
  }

  getSyncState() {
    return this._syncState;
  }
}
