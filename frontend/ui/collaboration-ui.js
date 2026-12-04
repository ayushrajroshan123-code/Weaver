import { ReplicaSession } from "../../replication/replica.js";
import { WebSocketTransportAdapter } from "../../replication/ws-transport.js";
import { countCodePoints } from "../text-diff.js";
import { isValidDocumentRoomId } from "../document-store.js";
import {
  checkSnapshotCompatibility,
  normalizeJoinRoomInput,
  findDocumentsForRoom,
  buildRoomInviteUrl,
  parseInviteRoomFromUrl,
  copyTextToClipboard,
  describeCollaborationStatus,
  resolveDefaultWsUrl
} from "../collaboration.js";

function generateSiteId() {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `site-${crypto.randomUUID().slice(0, 8)}`;
  }
  return `site-${Math.random().toString(36).slice(2, 10)}`;
}

function getDefaultWsUrl() {
  return resolveDefaultWsUrl({
    env: import.meta.env ?? {},
    location: window.location
  });
}

function clearInviteQueryParam() {
  try {
    const url = new URL(window.location.href);
    if (url.searchParams.has("room")) {
      url.searchParams.delete("room");
      window.history.replaceState({}, "", url.toString());
    }
  } catch {
    // ignore history cleanup errors
  }
}

export function createCollaborationUiController({
  elements,
  documentStore,
  getActiveDoc,
  getActiveSessionToken,
  getReplica,
  setReplica,
  getIsCreatingOrJoining,
  getCurrentView,
  getFocusEditorWhenReady,
  clearFocusEditorWhenReady,
  onSyncUiFromReplica,
  onDiagnosticsUpdate,
  onWorkspaceError,
  onOpenDocument,
  onCreateAndOpenRoomDocument
}) {
  const {
    homeInviteBanner,
    homeInviteHeading,
    homeInviteDesc,
    homeInvitePrimaryBtn,
    homeInviteSecondaryBtn,
    homeInviteDismissBtn,
    homeJoinRoomToggleBtn,
    homeJoinBar,
    homeJoinRoomInput,
    homeJoinSubmitBtn,
    homeJoinCancelBtn,
    homeJoinFeedback,
    homeJoinDuplicateBox,
    homeJoinDuplicateText,
    homeJoinOpenExistingBtn,
    homeJoinCreateNewBtn,
    connectionToggleBtn,
    connectionPanel,
    panelConnectionState,
    panelSyncState,
    wsUrlInput,
    roomIdInput,
    copyRoomBtn,
    copyInviteBtn,
    siteIdInput,
    regenerateSiteBtn,
    connectBtn,
    disconnectBtn,
    editorJoinForm,
    joinRoomInput,
    joinRoomBtn,
    editorJoinDuplicateBox,
    editorJoinDuplicateText,
    editorJoinOpenExistingBtn,
    editorJoinCreateNewBtn,
    editorJoinCancelBtn,
    conflictRecoveryBox,
    conflictDetailText,
    conflictKeepLocalBtn,
    conflictOpenNewBtn,
    conflictDiscardSyncBtn,
    statusBadge,
    statusMessage,
    clipboardFeedback,
    activeRoomLabel,
    activeSiteLabel,
    textarea
  } = elements;

  let connectionPanelOpen = false;
  let pendingInvite = parseInviteRoomFromUrl(window.location.search);
  let pendingHomeJoinDuplicate = null;
  let pendingEditorJoinDuplicate = null;
  let pendingConflict = null;
  let transport = null;
  let lastCollabPhase = "disconnected";

  // Initial field defaults
  wsUrlInput.value = getDefaultWsUrl();
  siteIdInput.value = generateSiteId();

  function setConnectionPanelOpen(open) {
    connectionPanelOpen = open;
    connectionPanel.hidden = !open;
    connectionToggleBtn.setAttribute("aria-expanded", String(open));
  }

  function setHomeJoinFeedback(message = "", isError = false) {
    homeJoinFeedback.textContent = message;
    homeJoinFeedback.classList.toggle("is-error", isError);
  }

  function setClipboardFeedback(message = "", isError = false) {
    clipboardFeedback.textContent = message;
    clipboardFeedback.classList.toggle("is-error", isError);
  }

  function clearJoinDuplicatePrompts() {
    pendingHomeJoinDuplicate = null;
    homeJoinDuplicateBox.hidden = true;
    homeJoinDuplicateText.textContent = "";

    pendingEditorJoinDuplicate = null;
    editorJoinDuplicateBox.hidden = true;
    editorJoinDuplicateText.textContent = "";
  }

  function clearConflictPrompt() {
    pendingConflict = null;
    conflictRecoveryBox.hidden = true;
    conflictDetailText.textContent = "";
  }

  function clearPendingInvite() {
    pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
    clearInviteQueryParam();
  }

  function hideHomeJoinBar({ resetInput = false } = {}) {
    homeJoinBar.hidden = true;
    if (resetInput) {
      homeJoinRoomInput.value = "";
    }
  }

  function setJoinButtonsDisabled(disabled) {
    joinRoomBtn.disabled = disabled;
    homeJoinSubmitBtn.disabled = disabled;
  }

  function setRoomDisplay({ roomId, activeRoom, activeSite, resetJoinInput = false }) {
    roomIdInput.value = roomId;
    activeRoomLabel.textContent = activeRoom;
    activeSiteLabel.textContent = activeSite;
    if (resetJoinInput) {
      joinRoomInput.value = "";
    }
  }

  function detachTransport() {
    const outgoing = transport;
    transport = null;
    return outgoing;
  }

  function setCollabPhase(phase, { soloAtJoin = false, detail = "" } = {}) {
    const activeDoc = getActiveDoc();
    lastCollabPhase = phase;
    const info = describeCollaborationStatus({
      phase,
      roomId: activeDoc?.roomId ?? roomIdInput.value.trim(),
      siteId: siteIdInput.value.trim(),
      soloAtJoin,
      detail
    });
    statusBadge.className = `status-badge status-${info.badgeState}`;
    statusBadge.textContent = info.badgeLabel;
    statusBadge.title = info.explanation;
    panelConnectionState.textContent = info.connectionText;
    panelSyncState.textContent = info.syncText;
    statusMessage.textContent = info.explanation;
    statusMessage.classList.toggle("is-error", info.isError);

    if (phase === "disconnected" || phase === "error" || phase === "conflict") {
      connectBtn.textContent = "Reconnect";
    } else {
      connectBtn.textContent = "Connect";
    }
  }

  function setConnectionControlsState({ inputsDisabled, canConnect, canDisconnect, canEdit }) {
    const activeDoc = getActiveDoc();
    wsUrlInput.disabled = inputsDisabled;
    siteIdInput.disabled = inputsDisabled;
    regenerateSiteBtn.disabled = inputsDisabled;
    connectBtn.disabled = !canConnect;
    disconnectBtn.disabled = !canDisconnect;
    textarea.disabled = !canEdit;
    copyRoomBtn.disabled = !activeDoc;
    copyInviteBtn.disabled = !activeDoc;
  }

  function renderInviteBanner(docs = []) {
    if (!pendingInvite || !pendingInvite.hasInvite) {
      homeInviteBanner.hidden = true;
      return;
    }

    if (!pendingInvite.valid) {
      onWorkspaceError(pendingInvite.error || "Invite link contains an invalid room ID.");
      pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
      clearInviteQueryParam();
      homeInviteBanner.hidden = true;
      return;
    }

    const roomId = pendingInvite.roomId;
    const matches = findDocumentsForRoom(docs, roomId);
    homeInviteBanner.hidden = false;

    if (matches.length > 0) {
      const existing = matches[0];
      homeInviteHeading.textContent = `Invite to room ${roomId}`;
      homeInviteDesc.textContent = `A local document ("${existing.title}") is already associated with this room.`;
      homeInvitePrimaryBtn.textContent = `Open "${existing.title}"`;
      homeInvitePrimaryBtn.dataset.existingDocId = existing.id;
      homeInviteSecondaryBtn.hidden = false;
    } else {
      homeInviteHeading.textContent = `Invite to room ${roomId}`;
      homeInviteDesc.textContent =
        "Join this collaboration room to create a local document and connect to the shared room.";
      homeInvitePrimaryBtn.textContent = "Join room";
      delete homeInvitePrimaryBtn.dataset.existingDocId;
      homeInviteSecondaryBtn.hidden = true;
    }
  }

  function setSiteId(nextSiteId) {
    if (typeof nextSiteId === "string" && nextSiteId.length > 0 && !nextSiteId.includes(":")) {
      siteIdInput.value = nextSiteId;
    }
  }

  function ensureValidSiteId() {
    const raw = siteIdInput.value.trim();
    if (!raw || raw.includes(":")) {
      const fresh = generateSiteId();
      siteIdInput.value = fresh;
      return fresh;
    }
    return raw;
  }

  async function connect({ isManual = true, allowReplaceOnConflict = false } = {}) {
    const activeDoc = getActiveDoc();
    let replica = getReplica();
    if (!activeDoc || !replica) {
      return;
    }

    const targetDocId = activeDoc.id;
    const roomId = activeDoc.roomId;
    const token = getActiveSessionToken();
    const url = wsUrlInput.value.trim();
    const siteId = siteIdInput.value.trim();

    if (!url || !siteId || !isValidDocumentRoomId(roomId)) {
      if (isManual) setConnectionPanelOpen(true);
      const detail =
        !url && import.meta.env?.PROD
          ? "WebSocket Server URL is not configured for this production build (set a wss:// VITE_WS_URL). Enter a wss:// server URL."
          : "Server URL, Room ID, and Site ID are required.";
      setCollabPhase("error", { detail });
      setConnectionControlsState({
        inputsDisabled: false,
        canConnect: true,
        canDisconnect: false,
        canEdit: true
      });
      return;
    }
    if (window.location.protocol === "https:" && /^ws:\/\//i.test(url)) {
      if (isManual) setConnectionPanelOpen(true);
      setCollabPhase("error", { detail: "HTTPS pages require a secure wss:// WebSocket Server URL." });
      setConnectionControlsState({
        inputsDisabled: false,
        canConnect: true,
        canDisconnect: false,
        canEdit: true
      });
      return;
    }
    if (siteId.includes(":")) {
      if (isManual) setConnectionPanelOpen(true);
      setCollabPhase("error", { detail: "Site ID cannot contain ':'." });
      setConnectionControlsState({
        inputsDisabled: false,
        canConnect: true,
        canDisconnect: false,
        canEdit: true
      });
      return;
    }

    if (transport) {
      const previousTransport = transport;
      transport = null;
      replica.setTransport(null);
      await previousTransport.close();
      const latestDoc = getActiveDoc();
      if (token !== getActiveSessionToken() || !latestDoc || latestDoc.id !== targetDocId) {
        return;
      }
    }

    let effectiveSiteId = siteId;
    if (replica.getSiteId() !== effectiveSiteId) {
      if (typeof replica.getUnacknowledgedCount === "function" && replica.getUnacknowledgedCount() > 0) {
        effectiveSiteId = replica.getSiteId();
        siteIdInput.value = effectiveSiteId;
      } else {
        const snapshot = replica.exportSnapshot();
        const rebound = new ReplicaSession(effectiveSiteId);
        rebound.importSnapshot(snapshot);
        replica = rebound;
        setReplica(rebound);
      }
    }

    clearConflictPrompt();
    setClipboardFeedback("");
    setCollabPhase("connecting", { detail: `Connecting to ${url}…` });
    setConnectionControlsState({
      inputsDisabled: true,
      canConnect: false,
      canDisconnect: false,
      canEdit: true
    });

    let sawSyncDownload = false;

    const isStillActiveSession = () => {
      const currentDoc = getActiveDoc();
      return token === getActiveSessionToken() && Boolean(currentDoc && currentDoc.id === targetDocId);
    };

    const nextTransport = new WebSocketTransportAdapter({
      url,
      roomId,
      replica,
      seedRoomOnSoloJoin: true,
      reconcileOnSync: !allowReplaceOnConflict,
      checkSyncCompatibility: allowReplaceOnConflict
        ? undefined
        : ({ localSnapshot, remoteSnapshot, unacknowledgedOps }) =>
            checkSnapshotCompatibility(localSnapshot, remoteSnapshot, { unacknowledgedOps }),
      replaceReplicaForSync: (syncSiteId) => new ReplicaSession(syncSiteId),
      onReplicaReplaced: (replacementReplica) => {
        if (!isStillActiveSession()) return;
        replica = replacementReplica;
        setReplica(replacementReplica);
      },
      onSyncStateChange: ({ state }) => {
        if (!isStillActiveSession()) return;
        if (state === "connected") {
          setCollabPhase("connected");
        } else if (state === "synchronizing") {
          sawSyncDownload = true;
          setCollabPhase("synchronizing");
        } else if (state === "synchronized") {
          onSyncUiFromReplica({ persistIfChanged: true });
        }
      },
      onRemoteOperation: () => {
        if (!isStillActiveSession()) return;
        onSyncUiFromReplica({ persistIfChanged: true });
      },
      onOperationAck: () => {
        if (!isStillActiveSession()) return;
        onSyncUiFromReplica({ persistIfChanged: true });
      },
      onError: (err) => {
        if (!isStillActiveSession()) return;
        onSyncUiFromReplica({ persistIfChanged: true });
        setCollabPhase("error", { detail: err.message });
      },
      onClose: () => {
        if (!isStillActiveSession()) return;
        if (transport === nextTransport) {
          transport = null;
          getReplica()?.setTransport(null);
          activeSiteLabel.textContent = "—";
          if (lastCollabPhase !== "conflict" && lastCollabPhase !== "error") {
            setCollabPhase("disconnected");
          }
          setConnectionControlsState({
            inputsDisabled: false,
            canConnect: true,
            canDisconnect: false,
            canEdit: true
          });
          onDiagnosticsUpdate();
        }
      }
    });

    transport = nextTransport;

    try {
      const joinedInfo = await nextTransport.connect();
      if (!isStillActiveSession()) {
        await nextTransport.close();
        return;
      }

      onSyncUiFromReplica({ persistIfChanged: true });
      activeRoomLabel.textContent = joinedInfo.roomId;
      activeSiteLabel.textContent = joinedInfo.siteId;

      const soloAtJoin = !sawSyncDownload && joinedInfo.memberCount === 1;
      setCollabPhase("synchronized", { soloAtJoin });
      setConnectionControlsState({
        inputsDisabled: true,
        canConnect: false,
        canDisconnect: true,
        canEdit: true
      });
      if (!isManual) {
        setConnectionPanelOpen(false);
      }
      if (
        getFocusEditorWhenReady() &&
        getCurrentView() === "editor" &&
        !textarea.disabled &&
        (document.activeElement === document.body || document.activeElement === null)
      ) {
        clearFocusEditorWhenReady();
        textarea.focus();
      }
    } catch (err) {
      if (!isStillActiveSession()) {
        return;
      }
      if (transport === nextTransport) {
        transport = null;
      }
      getReplica()?.setTransport(null);
      activeSiteLabel.textContent = "—";

      if (err.code === "SYNC_DIVERGENCE_CONFLICT" && err.conflict) {
        const currentReplica = getReplica();
        const localChars = countCodePoints(currentReplica.getText());
        const compatPreview = checkSnapshotCompatibility(
          err.conflict.localSnapshot,
          err.conflict.remoteSnapshot
        );
        const remoteChars = countCodePoints(compatPreview.remoteText);

        pendingConflict = {
          docId: targetDocId,
          roomId
        };
        conflictDetailText.textContent =
          `Your local copy (${localChars} chars) has offline changes not in room "${roomId}" ` +
          `(${remoteChars} chars). Your local edits remain saved and untouched.`;
        conflictRecoveryBox.hidden = false;
        setCollabPhase("conflict", { detail: err.message });
        setConnectionControlsState({
          inputsDisabled: false,
          canConnect: true,
          canDisconnect: false,
          canEdit: true
        });
        setConnectionPanelOpen(true);
        return;
      }

      setCollabPhase("error", {
        detail: `${err.message}. Editing locally — changes continue saving in this browser.`
      });
      setConnectionControlsState({
        inputsDisabled: false,
        canConnect: true,
        canDisconnect: false,
        canEdit: true
      });
      if (isManual) {
        setConnectionPanelOpen(true);
      }
      if (
        getFocusEditorWhenReady() &&
        getCurrentView() === "editor" &&
        !textarea.disabled &&
        (document.activeElement === document.body || document.activeElement === null)
      ) {
        clearFocusEditorWhenReady();
        textarea.focus();
      }
    }
  }

  async function disconnect() {
    if (!transport) return;
    const activeTransport = transport;
    transport = null;
    getReplica()?.setTransport(null);
    clearConflictPrompt();
    await activeTransport.close();

    if (!getActiveDoc()) return;
    activeSiteLabel.textContent = "—";
    setCollabPhase("disconnected");
    setConnectionControlsState({
      inputsDisabled: false,
      canConnect: true,
      canDisconnect: false,
      canEdit: true
    });
  }

  async function handleJoinRoomRequest(rawRoomId, source) {
    if (getIsCreatingOrJoining()) return;

    const validated = normalizeJoinRoomInput(rawRoomId);
    if (!validated.ok) {
      if (source === "home") {
        setHomeJoinFeedback(validated.error, true);
      } else {
        setClipboardFeedback(validated.error, true);
      }
      return;
    }

    const targetRoomId = validated.roomId;
    clearJoinDuplicatePrompts();
    setHomeJoinFeedback("");
    setClipboardFeedback("");

    const activeDoc = getActiveDoc();
    if (source === "editor" && activeDoc && activeDoc.roomId === targetRoomId) {
      if (transport && transport.isJoined()) {
        setClipboardFeedback(`Already connected to room "${targetRoomId}".`);
      } else {
        await connect({ isManual: true });
      }
      return;
    }

    let existingMatches = [];
    try {
      const docs =
        typeof documentStore.listDocumentsSafe === "function"
          ? (await documentStore.listDocumentsSafe()).documents
          : await documentStore.listDocuments();
      existingMatches = findDocumentsForRoom(docs, targetRoomId);
    } catch (err) {
      const msg = `Unable to inspect local documents before joining: ${err.message}`;
      if (source === "home") setHomeJoinFeedback(msg, true);
      else setClipboardFeedback(msg, true);
      return;
    }

    if (existingMatches.length > 0) {
      const existingDoc = existingMatches[0];
      if (source === "home") {
        pendingHomeJoinDuplicate = { roomId: targetRoomId, existingDocId: existingDoc.id };
        homeJoinDuplicateText.textContent = `A local document ("${existingDoc.title}") is already associated with room "${targetRoomId}".`;
        homeJoinDuplicateBox.hidden = false;
      } else {
        pendingEditorJoinDuplicate = { roomId: targetRoomId, existingDocId: existingDoc.id };
        editorJoinDuplicateText.textContent = `A local document ("${existingDoc.title}") is already associated with room "${targetRoomId}".`;
        editorJoinDuplicateBox.hidden = false;
      }
      return;
    }

    onCreateAndOpenRoomDocument(targetRoomId);
  }

  homeJoinRoomToggleBtn.addEventListener("click", () => {
    const nextHidden = !homeJoinBar.hidden;
    homeJoinBar.hidden = nextHidden;
    clearJoinDuplicatePrompts();
    setHomeJoinFeedback("");
    if (!nextHidden) {
      homeJoinRoomInput.focus();
    }
  });

  homeJoinCancelBtn.addEventListener("click", () => {
    homeJoinBar.hidden = true;
    homeJoinRoomInput.value = "";
    clearJoinDuplicatePrompts();
    setHomeJoinFeedback("");
  });

  homeJoinBar.addEventListener("submit", (event) => {
    event.preventDefault();
    void handleJoinRoomRequest(homeJoinRoomInput.value, "home");
  });

  homeJoinOpenExistingBtn.addEventListener("click", () => {
    if (!pendingHomeJoinDuplicate) return;
    const { existingDocId } = pendingHomeJoinDuplicate;
    clearJoinDuplicatePrompts();
    onOpenDocument(existingDocId);
  });

  homeJoinCreateNewBtn.addEventListener("click", () => {
    if (!pendingHomeJoinDuplicate) return;
    const { roomId } = pendingHomeJoinDuplicate;
    clearJoinDuplicatePrompts();
    onCreateAndOpenRoomDocument(roomId);
  });

  homeInvitePrimaryBtn.addEventListener("click", () => {
    if (!pendingInvite || !pendingInvite.valid) return;
    const existingId = homeInvitePrimaryBtn.dataset.existingDocId;
    if (existingId) {
      onOpenDocument(existingId);
    } else {
      onCreateAndOpenRoomDocument(pendingInvite.roomId);
    }
  });

  homeInviteSecondaryBtn.addEventListener("click", () => {
    if (!pendingInvite || !pendingInvite.valid) return;
    onCreateAndOpenRoomDocument(pendingInvite.roomId);
  });

  homeInviteDismissBtn.addEventListener("click", () => {
    clearPendingInvite();
    homeInviteBanner.hidden = true;
  });

  connectionToggleBtn.addEventListener("click", () => {
    setConnectionPanelOpen(!connectionPanelOpen);
  });

  copyRoomBtn.addEventListener("click", async () => {
    const activeDoc = getActiveDoc();
    if (!activeDoc) return;
    const res = await copyTextToClipboard(activeDoc.roomId);
    if (res.ok) {
      setClipboardFeedback(`Copied room ID "${activeDoc.roomId}".`, false);
    } else {
      setClipboardFeedback(res.error, true);
    }
  });

  copyInviteBtn.addEventListener("click", async () => {
    const activeDoc = getActiveDoc();
    if (!activeDoc) return;
    try {
      const inviteUrl = buildRoomInviteUrl(window.location.href, activeDoc.roomId);
      const res = await copyTextToClipboard(inviteUrl);
      if (res.ok) {
        setClipboardFeedback("Copied invite link to clipboard.", false);
      } else {
        setClipboardFeedback(res.error, true);
      }
    } catch (err) {
      setClipboardFeedback(err.message, true);
    }
  });

  editorJoinForm.addEventListener("submit", (event) => {
    event.preventDefault();
    void handleJoinRoomRequest(joinRoomInput.value, "editor");
  });

  editorJoinOpenExistingBtn.addEventListener("click", () => {
    if (!pendingEditorJoinDuplicate) return;
    const { existingDocId } = pendingEditorJoinDuplicate;
    clearJoinDuplicatePrompts();
    onOpenDocument(existingDocId);
  });

  editorJoinCreateNewBtn.addEventListener("click", () => {
    if (!pendingEditorJoinDuplicate) return;
    const { roomId } = pendingEditorJoinDuplicate;
    clearJoinDuplicatePrompts();
    onCreateAndOpenRoomDocument(roomId);
  });

  editorJoinCancelBtn.addEventListener("click", () => {
    clearJoinDuplicatePrompts();
  });

  conflictKeepLocalBtn.addEventListener("click", () => {
    clearConflictPrompt();
    setCollabPhase("disconnected", {
      detail: "Kept local edits safely offline. Reconnect when ready or open room in a new document."
    });
  });

  conflictOpenNewBtn.addEventListener("click", () => {
    if (!pendingConflict) return;
    const targetRoomId = pendingConflict.roomId;
    clearConflictPrompt();
    onCreateAndOpenRoomDocument(targetRoomId);
  });

  conflictDiscardSyncBtn.addEventListener("click", () => {
    if (!pendingConflict) return;
    clearConflictPrompt();
    void connect({ isManual: true, allowReplaceOnConflict: true });
  });

  regenerateSiteBtn.addEventListener("click", () => {
    siteIdInput.value = generateSiteId();
  });

  connectBtn.addEventListener("click", () => {
    void connect({ isManual: true });
  });

  disconnectBtn.addEventListener("click", () => {
    void disconnect();
  });

  return {
    setConnectionPanelOpen,
    setHomeJoinFeedback,
    setClipboardFeedback,
    clearJoinDuplicatePrompts,
    clearConflictPrompt,
    clearPendingInvite,
    hideHomeJoinBar,
    setJoinButtonsDisabled,
    setRoomDisplay,
    detachTransport,
    setCollabPhase,
    setConnectionControlsState,
    renderInviteBanner,
    setSiteId,
    ensureValidSiteId,
    connect
  };
}
