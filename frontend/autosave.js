/**
 * WEAVER — Debounced Queued Document Autosave Controller
 *
 * Scoped strictly to a single document ID (`docId`). Batches rapid edits via
 * debounce, serializes asynchronous writes so queued edits during an active
 * transaction are never dropped, and safely flushes & disposes on document
 * switch so stale saves cannot overwrite another document.
 */

export class DocumentAutosaveController {
  /**
   * @param {{
   *   docId: string,
   *   store: { updateContent: Function, updateMetadata: Function },
   *   captureState: () => { title?: string, roomId?: string, snapshot?: any },
   *   debounceMs?: number,
   *   onStatusChange?: (info: { docId: string, state: "saving" | "saved" | "error", error?: Error }) => void,
   *   onSaved?: (record: any) => void
   * }} options
   */
  constructor(options) {
    if (!options || typeof options !== "object") {
      throw new TypeError("DocumentAutosaveController options must be an object");
    }
    if (typeof options.docId !== "string" || options.docId.length === 0) {
      throw new TypeError("docId must be a non-empty string");
    }
    if (
      !options.store ||
      typeof options.store.updateContent !== "function" ||
      typeof options.store.updateMetadata !== "function"
    ) {
      throw new TypeError("store must implement updateContent and updateMetadata");
    }
    if (typeof options.captureState !== "function") {
      throw new TypeError("captureState callback is required");
    }

    this.docId = options.docId;
    this._store = options.store;
    this._captureState = options.captureState;
    this._debounceMs =
      typeof options.debounceMs === "number" && options.debounceMs >= 0 ? options.debounceMs : 350;
    this._onStatusChange = typeof options.onStatusChange === "function" ? options.onStatusChange : null;
    this._onSaved = typeof options.onSaved === "function" ? options.onSaved : null;

    this._revision = 0;
    this._savedRevision = 0;
    this._dirtyContent = false;
    this._dirtyMetadata = false;
    this._timerId = null;
    this._inFlight = null;
    this._disposed = false;
    this._lastError = null;
  }

  hasPendingChanges() {
    return this._dirtyContent || this._dirtyMetadata || this._revision > this._savedRevision;
  }

  getPendingFlags() {
    return {
      content: this._dirtyContent,
      metadata: this._dirtyMetadata
    };
  }

  isDisposed() {
    return this._disposed;
  }

  /**
   * Schedules a debounced persistence write for this document.
   * No-op once disposed.
   * @param {{ content?: boolean, metadata?: boolean }} [flags]
   */
  markDirty(flags = {}) {
    if (this._disposed) {
      return;
    }
    const content = Boolean(flags.content);
    const metadata = Boolean(flags.metadata);
    if (!content && !metadata) {
      return;
    }

    this._dirtyContent = this._dirtyContent || content;
    this._dirtyMetadata = this._dirtyMetadata || metadata;
    this._revision += 1;
    this._lastError = null;

    this._onStatusChange?.({ docId: this.docId, state: "saving" });

    if (this._timerId !== null) {
      clearTimeout(this._timerId);
    }
    this._timerId = setTimeout(() => {
      this._timerId = null;
      void this.flush();
    }, this._debounceMs);
  }

  /**
   * Flushes any pending changes immediately through a serialized write queue.
   * @returns {Promise<{ ok: boolean, skipped?: boolean, record?: any, error?: Error }>}
   */
  async flush() {
    if (this._timerId !== null) {
      clearTimeout(this._timerId);
      this._timerId = null;
    }

    if (this._inFlight) {
      await this._inFlight;
      if (this._disposed || !this.hasPendingChanges()) {
        return { ok: !this._lastError, skipped: true, error: this._lastError ?? undefined };
      }
    }

    if (this._disposed || !this.hasPendingChanges()) {
      return { ok: true, skipped: true };
    }

    const work = this._runWriteLoop();
    this._inFlight = work;
    try {
      return await work;
    } finally {
      if (this._inFlight === work) {
        this._inFlight = null;
      }
    }
  }

  /**
   * Captures final unsaved state (if dirty), marks this controller disposed so
   * future edits/timers cannot trigger writes, awaits in-flight writes, and
   * commits any final captured state cleanly to `this.docId`.
   *
   * @param {{ title?: string, roomId?: string, snapshot?: any } | null} [capturedOverride=null]
   * @returns {Promise<{ ok: boolean, skipped?: boolean, record?: any, error?: Error }>}
   */
  async flushAndDispose(capturedOverride = null) {
    if (this._timerId !== null) {
      clearTimeout(this._timerId);
      this._timerId = null;
    }

    const shouldCommitFinal = !this._disposed && this.hasPendingChanges();
    const pendingFlags = {
      content: this._dirtyContent,
      metadata: this._dirtyMetadata
    };
    const finalPayload = shouldCommitFinal
      ? capturedOverride ?? this._captureState()
      : null;

    this._disposed = true;

    let priorError = null;
    if (this._inFlight) {
      const priorResult = await this._inFlight;
      if (!priorResult.ok) {
        priorError = priorResult.error ?? null;
      }
    }

    if (!shouldCommitFinal || !finalPayload) {
      return priorError ? { ok: false, error: priorError } : { ok: true, skipped: true };
    }

    if (!this.hasPendingChanges() && !priorError) {
      return { ok: true, skipped: true };
    }

    try {
      const targetRevision = this._revision;
      const savedRecord = await this._persistPayload(finalPayload, pendingFlags);
      this._savedRevision = Math.max(this._savedRevision, targetRevision);
      this._dirtyContent = false;
      this._dirtyMetadata = false;
      this._lastError = null;
      return { ok: true, record: savedRecord };
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      this._lastError = error;
      return { ok: false, error };
    }
  }

  /**
   * Cancels any scheduled timer immediately without waiting for persistence.
   */
  dispose() {
    this._disposed = true;
    if (this._timerId !== null) {
      clearTimeout(this._timerId);
      this._timerId = null;
    }
  }

  /**
   * Disposes immediately without writing pending changes, awaiting any already-running
   * transaction so subsequent deletion cannot be overwritten by an in-flight put().
   */
  async cancelAndAwaitInFlight() {
    this.dispose();
    this._dirtyContent = false;
    this._dirtyMetadata = false;
    if (this._inFlight) {
      try {
        await this._inFlight;
      } catch {
        // ignore write failure during cancellation/deletion
      }
    }
  }

  async _runWriteLoop() {
    let latestRecord;
    while (!this._disposed && this.hasPendingChanges()) {
      const targetRevision = this._revision;
      const writeContent = this._dirtyContent;
      const flagsSnapshot = {
        content: writeContent,
        metadata: this._dirtyMetadata
      };

      const payload = this._captureState();
      try {
        latestRecord = await this._persistPayload(payload, flagsSnapshot);
      } catch (err) {
        const error = err instanceof Error ? err : new Error(String(err));
        this._lastError = error;
        if (!this._disposed) {
          this._onStatusChange?.({ docId: this.docId, state: "error", error });
        }
        return { ok: false, error };
      }

      this._savedRevision = targetRevision;
      this._lastError = null;

      if (this._revision === targetRevision) {
        this._dirtyContent = false;
        this._dirtyMetadata = false;
      } else {
        // Newer edits arrived while the write was in flight: keep writing those next
        if (!flagsSnapshot.content && !this._dirtyContent) {
          this._dirtyContent = false;
        }
      }

      if (!this._disposed) {
        this._onSaved?.(latestRecord);
        if (!this.hasPendingChanges()) {
          this._onStatusChange?.({ docId: this.docId, state: "saved" });
        }
      }
    }

    return { ok: true, record: latestRecord };
  }

  async _persistPayload(payload, flags) {
    if (flags.content) {
      return this._store.updateContent(this.docId, {
        snapshot: payload.snapshot,
        ...(payload.replication !== undefined ? { replication: payload.replication } : {}),
        title: payload.title,
        roomId: payload.roomId
      });
    }
    return this._store.updateMetadata(this.docId, {
      title: payload.title,
      roomId: payload.roomId
    });
  }
}
