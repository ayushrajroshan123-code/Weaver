import { ReplicaSession } from "../../replication/replica.js";
import {
  applyTextDiff,
  adjustSelectionForRemoteUpdate,
  countCodePoints,
  countWords
} from "../text-diff.js";
import { normalizeDocumentTitle, DEFAULT_DOCUMENT_TITLE } from "../document-store.js";
import { DocumentAutosaveController } from "../autosave.js";
import { recoverPendingDrafts } from "../recovery-buffer.js";
import { describeLocalSaveStatus } from "../collaboration.js";

function computeReplicaSignature(targetReplica) {
  if (!targetReplica) return "";
  const snap = targetReplica.exportSnapshot();
  const rep =
    typeof targetReplica.exportReplicationState === "function"
      ? targetReplica.exportReplicationState()
      : null;
  const repPart = rep
    ? `${rep.siteId}|${rep.outboundSeq}|${rep.pendingEnvelopes.length}|${rep.rejectedOps.length}|${rep.ackedOpIds.length}`
    : "no-rep";
  return `${snap.counter}|${snap.nodes.length}|${snap.pendingOperations.length}|${snap.pendingDeletions.length}|${repPart}|${targetReplica.getText()}`;
}

/**
 * Applies a plain-text UI diff against a ReplicaSession and reconciles local tracking
 * metadata (`lastSyncedText`, `persistedSignature`, `shouldMarkDirty`). Transport delivery
 * failures are surfaced via `deliveryError` without interrupting local editing or autosave,
 * whereas genuine CRDT/diff invariant errors reconcile state and rethrow explicitly.
 *
 * @param {{
 *   replica: any,
 *   prevText: string,
 *   nextText: string,
 *   persistedSignature?: string
 * }} params
 */
export function applyLocalTextEdit({
  replica,
  prevText,
  nextText,
  persistedSignature = ""
}) {
  let changed = false;
  let localError = null;
  try {
    changed = applyTextDiff(replica, prevText, nextText);
  } catch (err) {
    localError = err;
  }

  const syncedText = replica.getText();
  const nextSignature =
    changed || syncedText !== prevText ? computeReplicaSignature(replica) : persistedSignature;
  const shouldMarkDirty = changed || nextSignature !== persistedSignature;

  if (localError) {
    localError.reconciledState = {
      lastSyncedText: syncedText,
      persistedSignature: nextSignature,
      shouldMarkDirty
    };
    throw localError;
  }

  return {
    changed,
    lastSyncedText: syncedText,
    persistedSignature: nextSignature,
    shouldMarkDirty,
    deliveryError: typeof replica.getLastDeliveryError === "function" ? replica.getLastDeliveryError() : null
  };
}

export function createDocumentSessionController({
  elements,
  documentStore,
  recoveryBuffer,
  getCurrentView,
  onNavigate,
  onDiagnosticsSetOpen,
  onDiagnosticsUpdate,
  onWorkspaceError,
  onRefreshWorkspaceLists,
  collaboration
}) {
  const {
    documentTitleInput,
    toolbarDocTitle,
    textarea,
    mainContent,
    saveStatusLabel,
    charCountValue,
    charCountUnit,
    wordCountValue,
    wordCountUnit,
    homeNewDocBtn,
    sidebarNewDocBtn,
    docsNewDocBtn
  } = elements;

  let unloadProtectionAttached = false;
  let pendingUnloadClose = false;
  let startupRecoveryPromise = null;

  let isCreatingDocument = false;
  let isJoiningRoom = false;
  let transitionSeq = 0;
  let transitionChain = Promise.resolve();
  let syncInternalNavigationDepth = 0;
  let inFlightDetachPromise = null;
  const unresolvedStorageErrors = new Map();

  function getUnresolvedStorageError() {
    if (unresolvedStorageErrors.size === 0) {
      return "";
    }
    return Array.from(unresolvedStorageErrors.values()).join(" ");
  }

  function recordStorageError(docId, message) {
    const key = typeof docId === "string" && docId.length > 0 ? docId : "__global__";
    unresolvedStorageErrors.set(key, message);
    onWorkspaceError(getUnresolvedStorageError());
  }

  function clearStorageErrorForDoc(docId) {
    if (!docId || unresolvedStorageErrors.size === 0) return;
    unresolvedStorageErrors.delete(docId);
  }

  function clearRecoveryStateForDoc(docId) {
    if (!docId) return;
    recoveryBuffer.clear(docId);
    clearStorageErrorForDoc(docId);
  }

  function runInternalWorkspaceRedirect(view) {
    syncInternalNavigationDepth += 1;
    try {
      onNavigate(view);
    } finally {
      syncInternalNavigationDepth -= 1;
    }
  }

  function runSerializedTransition(fn) {
    const nextRun = transitionChain.then(fn, fn);
    transitionChain = nextRun.catch(() => {});
    return nextRun;
  }

  let activeDoc = null;
  let activeAutosave = null;
  let replica = null;
  let lastSyncedText = "";
  let persistedSignature = "";
  let isApplyingRemote = false;
  let isComposing = false;
  let titleBeforeFocus = DEFAULT_DOCUMENT_TITLE;
  let focusEditorWhenReady = false;
  let activeSessionToken = 0;

  function resizeEditorTextarea() {
    const prevScrollTop = mainContent ? mainContent.scrollTop : 0;
    textarea.style.height = "auto";
    textarea.style.height = `${Math.max(360, textarea.scrollHeight)}px`;
    if (mainContent) {
      mainContent.scrollTop = prevScrollTop;
    }
  }

  function setSaveStatus(state, message = "") {
    const info = describeLocalSaveStatus({ state, detail: message });
    saveStatusLabel.className = `toolbar-meta save-status save-status-${state}`;
    saveStatusLabel.textContent = info.label;
    saveStatusLabel.title = info.title;
  }

  function updateCharCount(text) {
    const charCount = countCodePoints(text);
    const wordCount = countWords(text);
    charCountValue.textContent = String(charCount);
    charCountUnit.textContent = charCount === 1 ? "character" : "characters";
    wordCountValue.textContent = String(wordCount);
    wordCountUnit.textContent = wordCount === 1 ? "word" : "words";
  }

  function ensureStartupRecovery() {
    if (!startupRecoveryPromise) {
      startupRecoveryPromise = recoverPendingDrafts({ documentStore, recoveryBuffer }).then(
        (recovery) => {
          const corruptCount =
            (recovery.corruptEntries?.length ?? 0) + (recovery.corruptStoreDocIds?.length ?? 0);
          if (recovery.failedIds.length > 0 || corruptCount > 0) {
            onWorkspaceError(
              "Some unsaved or corrupted recovery data from an earlier session could not be restored automatically and has been preserved safely."
            );
          }
          return recovery;
        },
        (err) => {
          onWorkspaceError(`Startup recovery check encountered a storage error: ${err?.message || "Unknown error"}`);
          return { recoveredIds: [], discardedIds: [], failedIds: [], corruptEntries: [], corruptStoreDocIds: [] };
        }
      );
    }
    return startupRecoveryPromise;
  }

  function hasPendingPersistence() {
    const hasAutosaveDirty = Boolean(
      activeDoc &&
        activeAutosave &&
        !activeAutosave.isDisposed() &&
        activeAutosave.hasPendingChanges()
    );
    return hasAutosaveDirty || documentStore.hasInFlightWrites();
  }

  function captureEmergencyRecoveryForActiveDoc() {
    if (!activeDoc || !activeAutosave || activeAutosave.isDisposed() || !activeAutosave.hasPendingChanges()) {
      return false;
    }
    const flags = activeAutosave.getPendingFlags();
    if (!flags.content && !flags.metadata) {
      return false;
    }
    const res = recoveryBuffer.save({
      docId: activeDoc.id,
      title: activeDoc.title,
      roomId: activeDoc.roomId,
      baseUpdatedAt: activeDoc.updatedAt,
      dirtyContent: flags.content,
      dirtyMetadata: flags.metadata,
      snapshot: flags.content ? (replica ? replica.exportSnapshot() : activeDoc.snapshot) : null,
      replication: flags.content
        ? replica && typeof replica.exportReplicationState === "function"
          ? replica.exportReplicationState()
          : activeDoc.replication ?? null
        : null
    });
    return res.ok;
  }

  function handleBeforeUnload(event) {
    if (!hasPendingPersistence()) {
      return;
    }
    captureEmergencyRecoveryForActiveDoc();
    if (activeDoc && activeAutosave && !activeAutosave.isDisposed() && activeAutosave.hasPendingChanges()) {
      void activeAutosave.flush();
    }
    event.preventDefault();
    event.returnValue = "";
  }

  function syncUnloadProtection() {
    const shouldProtect = hasPendingPersistence();
    if (shouldProtect && !unloadProtectionAttached) {
      window.addEventListener("beforeunload", handleBeforeUnload);
      unloadProtectionAttached = true;
    } else if (!shouldProtect && unloadProtectionAttached) {
      window.removeEventListener("beforeunload", handleBeforeUnload);
      unloadProtectionAttached = false;
    }
  }

  function createAutosaveForDocument(doc) {
    const controller = new DocumentAutosaveController({
      docId: doc.id,
      store: documentStore,
      debounceMs: 120,
      captureState: () => ({
        title: activeDoc && activeDoc.id === doc.id ? activeDoc.title : doc.title,
        roomId: activeDoc && activeDoc.id === doc.id ? activeDoc.roomId : doc.roomId,
        snapshot: replica ? replica.exportSnapshot() : doc.snapshot,
        replication:
          replica && typeof replica.exportReplicationState === "function"
            ? replica.exportReplicationState()
            : doc.replication ?? null
      }),
      onStatusChange: ({ docId, state, error }) => {
        if (state === "saved") {
          clearRecoveryStateForDoc(docId);
        } else if (state === "error" && error) {
          recordStorageError(docId, `Could not persist document changes (${docId}): ${error.message}`);
        }
        if (!activeDoc || activeDoc.id !== docId) {
          syncUnloadProtection();
          return;
        }
        setSaveStatus(state, error ? error.message : "");
        syncUnloadProtection();
      },
      onSaved: (savedRecord) => {
        clearStorageErrorForDoc(savedRecord.id);
        if (!activeDoc || activeDoc.id !== savedRecord.id) return;
        activeDoc.updatedAt = savedRecord.updatedAt;
        activeDoc.charCount = savedRecord.charCount;
        activeDoc.roomId = savedRecord.roomId;
        activeDoc.title = savedRecord.title;
        persistedSignature = computeReplicaSignature(replica);
        if (!activeAutosave || activeAutosave.docId !== savedRecord.id || !activeAutosave.hasPendingChanges()) {
          recoveryBuffer.clear(savedRecord.id);
        }
        syncUnloadProtection();
        const remainingError = getUnresolvedStorageError();
        void onRefreshWorkspaceLists({
          preserveError: Boolean(remainingError),
          unresolvedError: remainingError
        });
      }
    });
    return controller;
  }

  function syncUiFromReplica({ persistIfChanged = false } = {}) {
    if (!replica || !activeDoc) return;

    const nextText = replica.getText();
    if (nextText !== lastSyncedText) {
      const prevText = lastSyncedText;
      const selStart = textarea.selectionStart ?? 0;
      const selEnd = textarea.selectionEnd ?? 0;
      const selDirection = textarea.selectionDirection ?? "none";
      const hadFocus = document.activeElement === textarea;
      const prevScrollTop = mainContent ? mainContent.scrollTop : 0;

      const adjusted = adjustSelectionForRemoteUpdate(prevText, nextText, selStart, selEnd);

      isApplyingRemote = true;
      try {
        textarea.value = nextText;
        lastSyncedText = nextText;
        updateCharCount(nextText);
        resizeEditorTextarea();
        if (mainContent) {
          mainContent.scrollTop = prevScrollTop;
        }
        if (hadFocus) {
          textarea.setSelectionRange(adjusted.selectionStart, adjusted.selectionEnd, selDirection);
        }
      } finally {
        isApplyingRemote = false;
      }
    }

    if (persistIfChanged && activeAutosave) {
      const nextSig = computeReplicaSignature(replica);
      if (nextSig !== persistedSignature) {
        persistedSignature = nextSig;
        activeAutosave.markDirty({ content: true });
      }
    }

    onDiagnosticsUpdate();
  }

  async function detachCurrentSession() {
    if (!activeDoc && !activeAutosave) {
      if (inFlightDetachPromise) {
        return inFlightDetachPromise;
      }
      return { ok: true };
    }

    const previousDetach = inFlightDetachPromise;

    activeSessionToken += 1;

    const outgoingAutosave = activeAutosave;
    const outgoingReplica = replica;
    const outgoingDoc = activeDoc;
    const outgoingDocId = outgoingDoc?.id ?? null;
    const outgoingTransport = collaboration.detachTransport();

    const currentSignature = outgoingReplica ? computeReplicaSignature(outgoingReplica) : "";
    const hasPendingReplicationDiff = Boolean(
      outgoingDoc && outgoingReplica && currentSignature !== persistedSignature
    );
    if (hasPendingReplicationDiff && outgoingAutosave && !outgoingAutosave.isDisposed()) {
      outgoingAutosave.markDirty({ content: true });
    }

    const shouldCapture = Boolean(
      outgoingDoc &&
        outgoingAutosave &&
        !outgoingAutosave.isDisposed() &&
        (outgoingAutosave.hasPendingChanges() || hasPendingReplicationDiff)
    );

    const outgoingReplication =
      outgoingReplica && typeof outgoingReplica.exportReplicationState === "function"
        ? outgoingReplica.exportReplicationState()
        : outgoingDoc?.replication ?? null;

    const capturedPayload = shouldCapture
      ? {
          title: outgoingDoc.title,
          roomId: outgoingDoc.roomId,
          snapshot: outgoingReplica ? outgoingReplica.exportSnapshot() : outgoingDoc.snapshot,
          replication: outgoingReplication
        }
      : null;

    // Preserve emergency backup before async flush so failed/aborted detach cannot lose edits or replication state
    if (shouldCapture && outgoingAutosave) {
      const pendingFlags = outgoingAutosave.getPendingFlags();
      recoveryBuffer.save({
        docId: outgoingDoc.id,
        title: outgoingDoc.title,
        roomId: outgoingDoc.roomId,
        baseUpdatedAt: outgoingDoc.updatedAt,
        dirtyContent: Boolean(pendingFlags.content || hasPendingReplicationDiff),
        dirtyMetadata: Boolean(pendingFlags.metadata),
        snapshot: capturedPayload.snapshot,
        replication: capturedPayload.replication
      });
    }

    activeAutosave = null;
    replica = null;
    activeDoc = null;
    persistedSignature = "";
    lastSyncedText = "";
    collaboration.clearConflictPrompt();
    collaboration.clearJoinDuplicatePrompts();
    collaboration.setClipboardFeedback("");
    syncUnloadProtection();

    const performDetach = async () => {
      if (previousDetach) {
        try {
          await previousDetach;
        } catch {
          // ignore previous detach outcome
        }
      }

      if (outgoingReplica) {
        try {
          outgoingReplica.setTransport(null);
        } catch {
          // ignore transport detach errors
        }
      }

      if (outgoingTransport) {
        try {
          await outgoingTransport.close();
        } catch {
          // ignore close errors during session switch
        }
      }

      if (outgoingAutosave) {
        const flushResult = await outgoingAutosave.flushAndDispose(capturedPayload);
        if (flushResult.ok && outgoingDocId) {
          clearRecoveryStateForDoc(outgoingDocId);
          syncUnloadProtection();
          return { ok: true };
        }
        if (!flushResult.ok && flushResult.error) {
          recordStorageError(
            outgoingDocId,
            `Could not finish saving previous document (${outgoingDocId || "unknown"}): ${flushResult.error.message}`
          );
        }
        syncUnloadProtection();
        return { ok: Boolean(flushResult.ok), error: flushResult.error ?? null };
      }
      return { ok: true };
    };

    const detachRun = performDetach();
    inFlightDetachPromise = detachRun;
    try {
      return await detachRun;
    } finally {
      if (inFlightDetachPromise === detachRun) {
        inFlightDetachPromise = null;
      }
    }
  }

  async function _enterWorkspaceViewInternal(mySeq) {
    const detachResult = await detachCurrentSession();
    if (mySeq !== transitionSeq) {
      return detachResult;
    }
    const remainingError = getUnresolvedStorageError();
    await onRefreshWorkspaceLists({
      preserveError: !detachResult.ok || Boolean(remainingError),
      unresolvedError: remainingError
    });
    return detachResult;
  }

  /**
   * Transitions out of the active editor session into a workspace view (`home` / `documents`),
   * detaching cleanly with durable persistence before refreshing lists while preserving any
   * unresolved per-document storage error or corruption warning.
   */
  async function enterWorkspaceView() {
    // Only synchronous fallback redirects invoked directly by onNavigate() skip re-queuing.
    if (syncInternalNavigationDepth > 0) {
      return { ok: true };
    }
    const mySeq = ++transitionSeq;
    return runSerializedTransition(() => _enterWorkspaceViewInternal(mySeq));
  }

  async function disposeActiveSessionWithoutSaving() {
    activeSessionToken += 1;

    const outgoingAutosave = activeAutosave;
    const outgoingReplica = replica;
    const outgoingDocId = activeDoc?.id ?? null;
    const outgoingTransport = collaboration.detachTransport();

    activeAutosave = null;
    replica = null;
    activeDoc = null;
    persistedSignature = "";
    lastSyncedText = "";
    collaboration.clearConflictPrompt();
    collaboration.clearJoinDuplicatePrompts();
    collaboration.setClipboardFeedback("");
    syncUnloadProtection();

    if (outgoingReplica) {
      try {
        outgoingReplica.setTransport(null);
      } catch {
        // ignore
      }
    }

    if (outgoingTransport) {
      try {
        await outgoingTransport.close();
      } catch {
        // ignore
      }
    }

    if (outgoingAutosave) {
      await outgoingAutosave.cancelAndAwaitInFlight();
    }
    if (outgoingDocId) {
      recoveryBuffer.clear(outgoingDocId);
      clearStorageErrorForDoc(outgoingDocId);
    }
    syncUnloadProtection();

    documentTitleInput.value = DEFAULT_DOCUMENT_TITLE;
    toolbarDocTitle.textContent = DEFAULT_DOCUMENT_TITLE;
    textarea.value = "";
    updateCharCount("");
    resizeEditorTextarea();
    onDiagnosticsSetOpen(false);
    onDiagnosticsUpdate();
    collaboration.setRoomDisplay({ roomId: "", activeRoom: "—", activeSite: "—" });
    setSaveStatus("saved");
    collaboration.setCollabPhase("disconnected");
    collaboration.setConnectionControlsState({
      inputsDisabled: true,
      canConnect: false,
      canDisconnect: false,
      canEdit: false
    });
  }

  function activateLoadedDocument(
    doc,
    {
      openConnectionPanel = false,
      initialDirtyFlags = null,
      initialErrorMessage = ""
    } = {}
  ) {
    const persistedSiteId = doc.replication?.siteId;
    const siteId = persistedSiteId || collaboration.ensureValidSiteId();
    if (persistedSiteId) {
      collaboration.setSiteId?.(persistedSiteId);
    }
    const nextReplica = new ReplicaSession(siteId);
    nextReplica.restorePersistedState(doc.snapshot, doc.replication ?? null);

    activeDoc = {
      ...doc,
      title: normalizeDocumentTitle(doc.title)
    };
    replica = nextReplica;
    activeAutosave = createAutosaveForDocument(activeDoc);

    const restoredText = nextReplica.getText();
    lastSyncedText = restoredText;
    // Do not treat unpersisted recovery content as already committed to IndexedDB
    persistedSignature = initialDirtyFlags ? "" : computeReplicaSignature(nextReplica);

    documentTitleInput.value = activeDoc.title;
    toolbarDocTitle.textContent = activeDoc.title;
    textarea.value = restoredText;
    updateCharCount(restoredText);
    onDiagnosticsSetOpen(false);
    onDiagnosticsUpdate();
    if (mainContent) {
      mainContent.scrollTop = 0;
    }
    resizeEditorTextarea();
    isComposing = false;
    focusEditorWhenReady = true;

    collaboration.setRoomDisplay({
      roomId: activeDoc.roomId,
      activeRoom: activeDoc.roomId,
      activeSite: "—",
      resetJoinInput: true
    });
    collaboration.clearConflictPrompt();
    collaboration.clearJoinDuplicatePrompts();
    collaboration.setClipboardFeedback("");
    if (initialDirtyFlags) {
      activeAutosave.markDirty(initialDirtyFlags);
      if (initialErrorMessage) {
        setSaveStatus("error", initialErrorMessage);
      }
    } else {
      setSaveStatus("saved");
    }
    syncUnloadProtection();
    collaboration.setCollabPhase("disconnected");
    collaboration.setConnectionControlsState({
      inputsDisabled: false,
      canConnect: true,
      canDisconnect: false,
      canEdit: true
    });
    collaboration.setConnectionPanelOpen(openConnectionPanel);
    onNavigate("editor");
    const remainingError = getUnresolvedStorageError();
    void onRefreshWorkspaceLists({
      preserveError: Boolean(initialDirtyFlags || remainingError),
      unresolvedError: remainingError
    });

    // Best-effort collaboration connection; editing remains available offline
    void collaboration.connect({ isManual: false });
  }

  async function _createNewDocumentInternal(mySeq) {
    try {
      onWorkspaceError("");
      await ensureStartupRecovery();
      await detachCurrentSession();
      if (mySeq !== transitionSeq) {
        return;
      }
      const createdDoc = await documentStore.createDocument({
        title: DEFAULT_DOCUMENT_TITLE
      });
      if (mySeq !== transitionSeq) {
        return;
      }
      activateLoadedDocument(createdDoc);
      textarea.focus();
    } catch (err) {
      if (mySeq === transitionSeq) {
        const msg = `Could not create document: ${err.message}`;
        await onRefreshWorkspaceLists({
          preserveError: true,
          unresolvedError: getUnresolvedStorageError()
        });
        onWorkspaceError(msg);
        runInternalWorkspaceRedirect(getCurrentView() === "documents" ? "documents" : "home");
      }
    } finally {
      isCreatingDocument = false;
      homeNewDocBtn.disabled = false;
      sidebarNewDocBtn.disabled = false;
      docsNewDocBtn.disabled = false;
    }
  }

  async function createNewDocument() {
    if (isCreatingDocument || isJoiningRoom) return;
    isCreatingDocument = true;
    homeNewDocBtn.disabled = true;
    sidebarNewDocBtn.disabled = true;
    docsNewDocBtn.disabled = true;

    const mySeq = ++transitionSeq;
    return runSerializedTransition(() => _createNewDocumentInternal(mySeq));
  }

  async function _createAndOpenRoomDocumentInternal(roomId, mySeq) {
    try {
      onWorkspaceError("");
      collaboration.setHomeJoinFeedback("");
      collaboration.clearJoinDuplicatePrompts();

      await ensureStartupRecovery();
      await detachCurrentSession();
      if (mySeq !== transitionSeq) {
        return;
      }
      const joinedDoc = await documentStore.createDocument({
        title: DEFAULT_DOCUMENT_TITLE,
        roomId
      });
      if (mySeq !== transitionSeq) {
        return;
      }

      collaboration.clearPendingInvite();
      collaboration.hideHomeJoinBar({ resetInput: true });

      activateLoadedDocument(joinedDoc);
    } catch (err) {
      if (mySeq === transitionSeq) {
        onWorkspaceError(`Unable to join room "${roomId}": ${err.message}`);
        if (getCurrentView() === "editor") {
          collaboration.setClipboardFeedback(`Unable to join room "${roomId}": ${err.message}`, true);
        }
      }
    } finally {
      isJoiningRoom = false;
      collaboration.setJoinButtonsDisabled(false);
    }
  }

  async function createAndOpenRoomDocument(roomId) {
    if (isJoiningRoom || isCreatingDocument) return;
    isJoiningRoom = true;
    collaboration.setJoinButtonsDisabled(true);

    const mySeq = ++transitionSeq;
    return runSerializedTransition(() => _createAndOpenRoomDocumentInternal(roomId, mySeq));
  }

  async function _openDocumentByIdInternal(docId, mySeq) {
    if (mySeq !== transitionSeq) {
      return;
    }

    if (activeDoc && activeDoc.id === docId) {
      onWorkspaceError("");
      collaboration.clearPendingInvite();
      collaboration.hideHomeJoinBar();
      collaboration.clearJoinDuplicatePrompts();
      onNavigate("editor");
      return;
    }

    try {
      onWorkspaceError("");
      await ensureStartupRecovery();
      await detachCurrentSession();
      if (mySeq !== transitionSeq) {
        return;
      }
      let doc = await documentStore.getDocument(docId);
      if (mySeq !== transitionSeq) {
        return;
      }
      if (!doc) {
        await onRefreshWorkspaceLists({
          preserveError: true,
          unresolvedError: getUnresolvedStorageError()
        });
        onWorkspaceError("Selected document could not be found in local storage.");
        runInternalWorkspaceRedirect(getCurrentView() === "documents" ? "documents" : "home");
        return;
      }
      const pendingRecovery = recoveryBuffer?.get?.(doc.id);
      let pendingDirtyAfterActivate = null;
      let pendingRecoveryError = "";
      if (pendingRecovery && pendingRecovery.baseUpdatedAt >= doc.updatedAt) {
        try {
          if (pendingRecovery.dirtyContent) {
            doc = await documentStore.updateContent(doc.id, {
              snapshot: pendingRecovery.snapshot,
              ...(pendingRecovery.replication !== null && pendingRecovery.replication !== undefined
                ? { replication: pendingRecovery.replication }
                : {}),
              title: pendingRecovery.dirtyMetadata ? pendingRecovery.title : doc.title,
              roomId: pendingRecovery.roomId || doc.roomId
            });
          } else if (pendingRecovery.dirtyMetadata) {
            doc = await documentStore.updateMetadata(doc.id, {
              title: pendingRecovery.title,
              roomId: pendingRecovery.roomId || doc.roomId
            });
          }
          clearRecoveryStateForDoc(doc.id);
        } catch (recErr) {
          pendingRecoveryError = `Could not commit recovered draft to storage yet (${doc.id}): ${recErr.message}`;
          recordStorageError(doc.id, pendingRecoveryError);
          doc = {
            ...doc,
            ...(pendingRecovery.dirtyContent
              ? {
                  snapshot: pendingRecovery.snapshot,
                  replication: pendingRecovery.replication ?? doc.replication ?? null
                }
              : {}),
            ...(pendingRecovery.dirtyMetadata || pendingRecovery.dirtyContent
              ? {
                  title: pendingRecovery.dirtyMetadata ? pendingRecovery.title : doc.title,
                  roomId: pendingRecovery.roomId || doc.roomId
                }
              : {})
          };
          pendingDirtyAfterActivate = {
            content: Boolean(pendingRecovery.dirtyContent),
            metadata: Boolean(pendingRecovery.dirtyMetadata)
          };
        }
      }

      if (mySeq !== transitionSeq) {
        return;
      }

      collaboration.clearPendingInvite();
      collaboration.hideHomeJoinBar();
      activateLoadedDocument(doc, {
        initialDirtyFlags: pendingDirtyAfterActivate,
        initialErrorMessage: pendingRecoveryError
      });
    } catch (err) {
      if (mySeq !== transitionSeq) {
        return;
      }
      await onRefreshWorkspaceLists({
        preserveError: true,
        unresolvedError: getUnresolvedStorageError()
      });
      onWorkspaceError(`Could not open document: ${err.message}`);
      runInternalWorkspaceRedirect(getCurrentView() === "documents" ? "documents" : "home");
    }
  }

  async function openDocumentById(docId) {
    if (!docId) return;

    const mySeq = ++transitionSeq;
    return runSerializedTransition(() => _openDocumentByIdInternal(docId, mySeq));
  }

  function applyRenamedDocument(updated) {
    if (activeDoc && activeDoc.id === updated.id) {
      activeDoc.title = updated.title;
      activeDoc.updatedAt = updated.updatedAt;
      documentTitleInput.value = updated.title;
      toolbarDocTitle.textContent = updated.title;
    }
  }

  function handleLocalTextareaEdit() {
    if (isApplyingRemote || isComposing || !replica || !activeDoc) {
      return;
    }

    resizeEditorTextarea();
    const nextText = textarea.value;
    if (nextText === lastSyncedText) {
      return;
    }

    try {
      const outcome = applyLocalTextEdit({
        replica,
        prevText: lastSyncedText,
        nextText,
        persistedSignature
      });
      lastSyncedText = outcome.lastSyncedText;
      updateCharCount(lastSyncedText);
      onDiagnosticsUpdate();
      if (outcome.shouldMarkDirty) {
        persistedSignature = outcome.persistedSignature;
        activeAutosave?.markDirty({ content: true });
        // Synchronously capture emergency recovery when editing so hard kills within the debounce window still keep recovery data
        captureEmergencyRecoveryForActiveDoc();
      }
      if (outcome.deliveryError) {
        collaboration.setCollabPhase("error", {
          detail: `Live sync deferred: ${outcome.deliveryError.message}. Changes remain saved locally.`
        });
      }
    } catch (err) {
      if (err?.reconciledState) {
        lastSyncedText = err.reconciledState.lastSyncedText;
        updateCharCount(lastSyncedText);
        onDiagnosticsUpdate();
        if (err.reconciledState.shouldMarkDirty) {
          persistedSignature = err.reconciledState.persistedSignature;
          activeAutosave?.markDirty({ content: true });
        }
      }
      onWorkspaceError(`Local edit error: ${err.message}`);
    }
  }

  documentTitleInput.addEventListener("focus", () => {
    focusEditorWhenReady = false;
    titleBeforeFocus = activeDoc ? activeDoc.title : DEFAULT_DOCUMENT_TITLE;
  });

  documentTitleInput.addEventListener("input", () => {
    if (!activeDoc) return;
    const normalized = normalizeDocumentTitle(documentTitleInput.value);
    toolbarDocTitle.textContent = normalized;
    if (normalized !== activeDoc.title) {
      activeDoc.title = normalized;
      activeAutosave?.markDirty({ metadata: true });
      captureEmergencyRecoveryForActiveDoc();
    }
  });

  documentTitleInput.addEventListener("keydown", (event) => {
    if (!activeDoc) return;
    if (event.key === "Enter") {
      event.preventDefault();
      const normalized = normalizeDocumentTitle(documentTitleInput.value);
      documentTitleInput.value = normalized;
      toolbarDocTitle.textContent = normalized;
      if (normalized !== activeDoc.title) {
        activeDoc.title = normalized;
        activeAutosave?.markDirty({ metadata: true });
      }
      if (!textarea.disabled) {
        textarea.focus();
      } else {
        documentTitleInput.blur();
      }
    } else if (event.key === "Escape") {
      event.preventDefault();
      const restored = normalizeDocumentTitle(titleBeforeFocus);
      documentTitleInput.value = restored;
      toolbarDocTitle.textContent = restored;
      if (restored !== activeDoc.title) {
        activeDoc.title = restored;
        activeAutosave?.markDirty({ metadata: true });
      }
      documentTitleInput.blur();
    }
  });

  documentTitleInput.addEventListener("blur", () => {
    if (!activeDoc) return;
    const normalized = normalizeDocumentTitle(documentTitleInput.value);
    if (documentTitleInput.value !== normalized) {
      documentTitleInput.value = normalized;
    }
    toolbarDocTitle.textContent = normalized;
  });

  textarea.addEventListener("compositionstart", () => {
    isComposing = true;
  });

  textarea.addEventListener("compositionend", () => {
    isComposing = false;
    handleLocalTextareaEdit();
  });

  textarea.addEventListener("input", (event) => {
    if (event.isComposing) return;
    handleLocalTextareaEdit();
  });

  window.addEventListener("pageshow", () => {
    pendingUnloadClose = false;
    documentStore.reopen?.();
    syncUnloadProtection();
  });

  window.addEventListener("pagehide", (event) => {
    if (activeDoc && activeAutosave && !activeAutosave.isDisposed() && activeAutosave.hasPendingChanges()) {
      captureEmergencyRecoveryForActiveDoc();
    }

    const flushPromise =
      activeDoc && activeAutosave && !activeAutosave.isDisposed() && activeAutosave.hasPendingChanges()
        ? activeAutosave.flush()
        : Promise.resolve();

    if (event.persisted) {
      return;
    }

    pendingUnloadClose = true;
    void Promise.allSettled([flushPromise, documentStore.waitForIdle()]).then(() => {
      if (pendingUnloadClose && !documentStore.hasInFlightWrites()) {
        documentStore.close();
      }
    });
  });

  document.addEventListener("visibilitychange", () => {
    if (
      document.visibilityState === "hidden" &&
      activeDoc &&
      activeAutosave &&
      !activeAutosave.isDisposed() &&
      activeAutosave.hasPendingChanges()
    ) {
      captureEmergencyRecoveryForActiveDoc();
      void activeAutosave.flush();
    }
  });

  return {
    getActiveDoc: () => activeDoc,
    getActiveAutosave: () => activeAutosave,
    getActiveSessionToken: () => activeSessionToken,
    getReplica: () => replica,
    setReplica: (nextReplica) => {
      replica = nextReplica;
    },
    getIsCreatingOrJoining: () => isCreatingDocument || isJoiningRoom,
    getFocusEditorWhenReady: () => focusEditorWhenReady,
    clearFocusEditorWhenReady: () => {
      focusEditorWhenReady = false;
    },
    resizeEditorTextarea,
    ensureStartupRecovery,
    syncUnloadProtection,
    syncUiFromReplica,
    detachCurrentSession,
    enterWorkspaceView,
    disposeActiveSessionWithoutSaving,
    createNewDocument,
    createAndOpenRoomDocument,
    openDocumentById,
    applyRenamedDocument,
    getUnresolvedStorageError,
    clearRecoveryStateForDoc
  };
}
