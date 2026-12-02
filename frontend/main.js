import {
  createIcons,
  Command,
  FilePlus,
  Search,
  Home,
  Files,
  Users,
  Settings,
  PanelLeftClose,
  PanelLeftOpen,
  Wifi,
  RefreshCw,
  Pencil,
  Copy,
  Trash2,
  X
} from "lucide";
import { ReplicaSession } from "../replication/replica.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import {
  applyTextDiff,
  adjustSelectionForRemoteUpdate,
  countCodePoints
} from "./text-diff.js";
import {
  createDocumentStore,
  normalizeDocumentTitle,
  isValidDocumentRoomId,
  DEFAULT_DOCUMENT_TITLE
} from "./document-store.js";
import { DocumentAutosaveController } from "./autosave.js";
import { createRecoveryBuffer, recoverPendingDrafts } from "./recovery-buffer.js";
import {
  checkSnapshotCompatibility,
  normalizeJoinRoomInput,
  findDocumentsForRoom,
  buildRoomInviteUrl,
  parseInviteRoomFromUrl,
  copyTextToClipboard,
  describeCollaborationStatus
} from "./collaboration.js";
import {
  DEFAULT_SORT_MODE,
  DEFAULT_RECENT_LIMIT,
  filterDocumentsByTitle,
  sortDocuments,
  getRecentDocuments,
  validateExplicitRename
} from "./workspace.js";

const APP_ICONS = {
  Command,
  FilePlus,
  Search,
  Home,
  Files,
  Users,
  Settings,
  PanelLeftClose,
  PanelLeftOpen,
  Wifi,
  RefreshCw,
  Pencil,
  Copy,
  Trash2,
  X
};

// Initialize static Lucide icons
createIcons({ icons: APP_ICONS });

function generateSiteId() {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `site-${crypto.randomUUID().slice(0, 8)}`;
  }
  return `site-${Math.random().toString(36).slice(2, 10)}`;
}

function getDefaultWsUrl() {
  if (import.meta.env?.VITE_WS_URL) {
    return import.meta.env.VITE_WS_URL;
  }
  const rawHost = window.location.hostname || "127.0.0.1";
  const host = rawHost === "localhost" ? "127.0.0.1" : rawHost;
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${protocol}//${host}:8080`;
}

function formatModifiedTime(epochMs) {
  const date = new Date(epochMs);
  if (Number.isNaN(date.getTime())) {
    return "Updated recently";
  }
  const now = new Date();
  const isSameDay =
    date.getFullYear() === now.getFullYear() &&
    date.getMonth() === now.getMonth() &&
    date.getDate() === now.getDate();

  if (isSameDay) {
    return `Updated ${date.toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit"
    })}`;
  }
  return `Updated ${date.toLocaleDateString([], {
    month: "short",
    day: "numeric"
  })} ${date.toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit"
  })}`;
}

function createLucidePlaceholder(iconName, className) {
  const el = document.createElement("i");
  el.setAttribute("data-lucide", iconName);
  el.className = className;
  el.setAttribute("aria-hidden", "true");
  return el;
}

// Shell & Navigation Elements
const sidebar = document.getElementById("sidebar");
const sidebarToggleBtn = document.getElementById("sidebar-toggle-btn");
const navHomeBrandBtn = document.getElementById("nav-home-brand");
const navHomeBtn = document.getElementById("nav-home-btn");
const navDocumentsBtn = document.getElementById("nav-documents-btn");
const sidebarNewDocBtn = document.getElementById("sidebar-new-doc-btn");
const sidebarSearchBtn = document.getElementById("sidebar-search-btn");
const homeNewDocBtn = document.getElementById("home-new-doc-btn");
const homeJoinRoomToggleBtn = document.getElementById("home-join-room-toggle-btn");
const homeViewAllBtn = document.getElementById("home-view-all-btn");
const homeView = document.getElementById("home-view");
const documentsView = document.getElementById("documents-view");
const editorView = document.getElementById("editor-view");
const homeDocList = document.getElementById("home-doc-list");
const homeEmptyState = document.getElementById("home-empty-state");
const homeErrorBanner = document.getElementById("home-error-banner");

// Documents Library Elements
const docsNewDocBtn = document.getElementById("docs-new-doc-btn");
const docsSearchInput = document.getElementById("docs-search-input");
const docsClearSearchBtn = document.getElementById("docs-clear-search-btn");
const docsSortSelect = document.getElementById("docs-sort-select");
const docsErrorBanner = document.getElementById("docs-error-banner");
const docsLibraryList = document.getElementById("docs-library-list");
const docsEmptyState = document.getElementById("docs-empty-state");
const docsNoResultsState = document.getElementById("docs-no-results-state");
const docsResetSearchBtn = document.getElementById("docs-reset-search-btn");

// Home Invite & Join Room Elements
const homeInviteBanner = document.getElementById("home-invite-banner");
const homeInviteHeading = document.getElementById("home-invite-heading");
const homeInviteDesc = document.getElementById("home-invite-desc");
const homeInvitePrimaryBtn = document.getElementById("home-invite-primary-btn");
const homeInviteSecondaryBtn = document.getElementById("home-invite-secondary-btn");
const homeInviteDismissBtn = document.getElementById("home-invite-dismiss-btn");

const homeJoinBar = document.getElementById("home-join-bar");
const homeJoinRoomInput = document.getElementById("home-join-room-input");
const homeJoinSubmitBtn = document.getElementById("home-join-submit-btn");
const homeJoinCancelBtn = document.getElementById("home-join-cancel-btn");
const homeJoinFeedback = document.getElementById("home-join-feedback");
const homeJoinDuplicateBox = document.getElementById("home-join-duplicate-box");
const homeJoinDuplicateText = document.getElementById("home-join-duplicate-text");
const homeJoinOpenExistingBtn = document.getElementById("home-join-open-existing-btn");
const homeJoinCreateNewBtn = document.getElementById("home-join-create-new-btn");

// Editor & Connection Elements
const connectionToggleBtn = document.getElementById("connection-toggle-btn");
const connectionPanel = document.getElementById("connection-panel");
const panelConnectionState = document.getElementById("panel-connection-state");
const panelSyncState = document.getElementById("panel-sync-state");
const wsUrlInput = document.getElementById("ws-url-input");
const roomIdInput = document.getElementById("room-id-input");
const copyRoomBtn = document.getElementById("copy-room-btn");
const copyInviteBtn = document.getElementById("copy-invite-btn");
const siteIdInput = document.getElementById("site-id-input");
const regenerateSiteBtn = document.getElementById("regenerate-site-btn");
const connectBtn = document.getElementById("connect-btn");
const disconnectBtn = document.getElementById("disconnect-btn");
const editorJoinForm = document.getElementById("editor-join-form");
const joinRoomInput = document.getElementById("join-room-input");
const joinRoomBtn = document.getElementById("join-room-btn");
const editorJoinDuplicateBox = document.getElementById("editor-join-duplicate-box");
const editorJoinDuplicateText = document.getElementById("editor-join-duplicate-text");
const editorJoinOpenExistingBtn = document.getElementById("editor-join-open-existing-btn");
const editorJoinCreateNewBtn = document.getElementById("editor-join-create-new-btn");
const editorJoinCancelBtn = document.getElementById("editor-join-cancel-btn");
const conflictRecoveryBox = document.getElementById("conflict-recovery-box");
const conflictDetailText = document.getElementById("conflict-detail-text");
const conflictKeepLocalBtn = document.getElementById("conflict-keep-local-btn");
const conflictOpenNewBtn = document.getElementById("conflict-open-new-btn");
const conflictDiscardSyncBtn = document.getElementById("conflict-discard-sync-btn");
const statusBadge = document.getElementById("status-badge");
const statusMessage = document.getElementById("status-message");
const clipboardFeedback = document.getElementById("clipboard-feedback");
const activeRoomLabel = document.getElementById("active-room-label");
const activeSiteLabel = document.getElementById("active-site-label");
const charCountValue = document.getElementById("char-count-value");
const saveStatusLabel = document.getElementById("save-status-label");
const documentTitleInput = document.getElementById("document-title-input");
const toolbarDocTitle = document.getElementById("toolbar-doc-title");
const textarea = document.getElementById("editor-textarea");
const mainContent = document.querySelector(".main-content");

// Modals
const renameModal = document.getElementById("rename-modal");
const renameModalForm = document.getElementById("rename-modal-form");
const renameModalInput = document.getElementById("rename-modal-input");
const renameModalError = document.getElementById("rename-modal-error");
const renameModalCancelBtn = document.getElementById("rename-modal-cancel-btn");
const renameModalSaveBtn = document.getElementById("rename-modal-save-btn");

const deleteModal = document.getElementById("delete-modal");
const deleteModalDesc = document.getElementById("delete-modal-desc");
const deleteModalError = document.getElementById("delete-modal-error");
const deleteModalCancelBtn = document.getElementById("delete-modal-cancel-btn");
const deleteModalConfirmBtn = document.getElementById("delete-modal-confirm-btn");

// Initial field defaults
wsUrlInput.value = getDefaultWsUrl();
siteIdInput.value = generateSiteId();

// Persistence Repository & Synchronous Unload Recovery Buffer
const recoveryBuffer = createRecoveryBuffer();
let unloadProtectionAttached = false;
let pendingUnloadClose = false;
let startupRecoveryPromise = null;

const documentStore = createDocumentStore({
  onWriteStateChange: () => {
    syncUnloadProtection();
  }
});

// Application State
let currentView = "home";
let sidebarCollapsed = false;
let connectionPanelOpen = false;
let isCreatingDocument = false;
let isJoiningRoom = false;
let isMutatingAction = false;
let transitionSeq = 0;

// Library Search & Sort State
let librarySearchQuery = "";
let librarySortMode = DEFAULT_SORT_MODE;
let cachedDocuments = [];

// Modal Targets
let pendingRenameDocId = null;
let pendingDeleteDoc = null;

// Invite & Duplicate Join Prompt State
let pendingInvite = parseInviteRoomFromUrl(window.location.search);
let pendingHomeJoinDuplicate = null;
let pendingEditorJoinDuplicate = null;
let pendingConflict = null;

// Active Document & Collaboration Session State
let activeDoc = null;
let activeAutosave = null;
let replica = null;
let transport = null;
let lastSyncedText = "";
let persistedSignature = "";
let isApplyingRemote = false;
let isComposing = false;
let titleBeforeFocus = DEFAULT_DOCUMENT_TITLE;
let focusEditorWhenReady = false;
let activeSessionToken = 0;
let lastCollabPhase = "disconnected";

function resizeEditorTextarea() {
  const prevScrollTop = mainContent ? mainContent.scrollTop : 0;
  textarea.style.height = "auto";
  textarea.style.height = `${Math.max(360, textarea.scrollHeight)}px`;
  if (mainContent) {
    mainContent.scrollTop = prevScrollTop;
  }
}

function computeReplicaSignature(targetReplica) {
  if (!targetReplica) return "";
  const snap = targetReplica.exportSnapshot();
  return `${snap.counter}|${snap.nodes.length}|${snap.pendingOperations.length}|${snap.pendingDeletions.length}|${targetReplica.getText()}`;
}

function setSidebarCollapsed(collapsed) {
  sidebarCollapsed = collapsed;
  sidebar.classList.toggle("collapsed", collapsed);
  sidebarToggleBtn.setAttribute("aria-expanded", String(!collapsed));
  const label = collapsed ? "Expand sidebar" : "Collapse sidebar";
  sidebarToggleBtn.title = label;
  sidebarToggleBtn.setAttribute("aria-label", label);
}

function setConnectionPanelOpen(open) {
  connectionPanelOpen = open;
  connectionPanel.hidden = !open;
  connectionToggleBtn.setAttribute("aria-expanded", String(open));
}

function setSaveStatus(state, message = "") {
  const labels = {
    saving: "Saving…",
    saved: "Saved",
    error: "Unable to save"
  };
  saveStatusLabel.className = `toolbar-meta save-status save-status-${state}`;
  saveStatusLabel.textContent = labels[state] ?? "Saved";
  if (message) {
    saveStatusLabel.title = message;
  } else {
    saveStatusLabel.removeAttribute("title");
  }
}

function setWorkspaceError(message = "") {
  for (const el of [homeErrorBanner, docsErrorBanner]) {
    if (!message) {
      el.hidden = true;
      el.textContent = "";
    } else {
      el.textContent = message;
      el.hidden = false;
    }
  }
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

function setCollabPhase(phase, { soloAtJoin = false, detail = "" } = {}) {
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

function updateCharCount(text) {
  charCountValue.textContent = String(countCodePoints(text));
}

function setConnectionControlsState({ inputsDisabled, canConnect, canDisconnect, canEdit }) {
  wsUrlInput.disabled = inputsDisabled;
  siteIdInput.disabled = inputsDisabled;
  regenerateSiteBtn.disabled = inputsDisabled;
  connectBtn.disabled = !canConnect;
  disconnectBtn.disabled = !canDisconnect;
  textarea.disabled = !canEdit;
  copyRoomBtn.disabled = !activeDoc;
  copyInviteBtn.disabled = !activeDoc;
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

function renderInviteBanner(docs = []) {
  if (!pendingInvite || !pendingInvite.hasInvite) {
    homeInviteBanner.hidden = true;
    return;
  }

  if (!pendingInvite.valid) {
    setWorkspaceError(pendingInvite.error || "Invite link contains an invalid room ID.");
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
      "Join this collaboration room to create a local document synced with active participants.";
    homeInvitePrimaryBtn.textContent = "Join room";
    delete homeInvitePrimaryBtn.dataset.existingDocId;
    homeInviteSecondaryBtn.hidden = true;
  }
}

function createDocumentItemElement(doc) {
  const item = document.createElement("div");
  item.className = "doc-item";
  if (activeDoc && activeDoc.id === doc.id) {
    item.classList.add("doc-row-current");
  }
  item.dataset.docId = doc.id;
  item.dataset.roomId = doc.roomId;

  const openBtn = document.createElement("button");
  openBtn.type = "button";
  openBtn.className = "doc-item-open";
  openBtn.dataset.action = "open";

  const main = document.createElement("span");
  main.className = "doc-row-main";
  main.appendChild(createLucidePlaceholder("files", "icon icon-sidebar"));

  const titleSpan = document.createElement("span");
  titleSpan.className = "doc-row-title";
  titleSpan.textContent = doc.title || DEFAULT_DOCUMENT_TITLE;
  main.appendChild(titleSpan);

  const metaSpan = document.createElement("span");
  metaSpan.className = "doc-row-meta";
  metaSpan.textContent = `${formatModifiedTime(doc.updatedAt)} · ${doc.charCount} chars`;
  metaSpan.title = new Date(doc.updatedAt).toLocaleString();

  openBtn.appendChild(main);
  openBtn.appendChild(metaSpan);

  const actions = document.createElement("div");
  actions.className = "doc-item-actions";
  actions.setAttribute("role", "group");
  actions.setAttribute("aria-label", `Actions for ${titleSpan.textContent}`);

  const renameBtn = document.createElement("button");
  renameBtn.type = "button";
  renameBtn.className = "icon-btn doc-action-btn";
  renameBtn.dataset.action = "rename";
  renameBtn.title = `Rename "${titleSpan.textContent}"`;
  renameBtn.setAttribute("aria-label", `Rename ${titleSpan.textContent}`);
  renameBtn.appendChild(createLucidePlaceholder("pencil", "icon icon-toolbar"));

  const dupBtn = document.createElement("button");
  dupBtn.type = "button";
  dupBtn.className = "icon-btn doc-action-btn";
  dupBtn.dataset.action = "duplicate";
  dupBtn.title = `Duplicate "${titleSpan.textContent}"`;
  dupBtn.setAttribute("aria-label", `Duplicate ${titleSpan.textContent}`);
  dupBtn.appendChild(createLucidePlaceholder("copy", "icon icon-toolbar"));

  const delBtn = document.createElement("button");
  delBtn.type = "button";
  delBtn.className = "icon-btn doc-action-btn doc-action-danger";
  delBtn.dataset.action = "delete";
  delBtn.title = `Delete "${titleSpan.textContent}"`;
  delBtn.setAttribute("aria-label", `Delete ${titleSpan.textContent}`);
  delBtn.appendChild(createLucidePlaceholder("trash-2", "icon icon-toolbar"));

  actions.appendChild(renameBtn);
  actions.appendChild(dupBtn);
  actions.appendChild(delBtn);

  item.appendChild(openBtn);
  item.appendChild(actions);
  return item;
}

function renderDocumentCollection(container, docs) {
  container.replaceChildren();
  for (const doc of docs) {
    container.appendChild(createDocumentItemElement(doc));
  }
  createIcons({ icons: APP_ICONS });
}

function renderHomeRecentDocuments(docs) {
  const recent = getRecentDocuments(docs, DEFAULT_RECENT_LIMIT);
  const hasRecent = recent.length > 0;
  homeDocList.hidden = !hasRecent;
  homeEmptyState.hidden = hasRecent;
  homeViewAllBtn.hidden = docs.length === 0;
  renderDocumentCollection(homeDocList, recent);
}

function renderDocumentsLibrary(docs) {
  const hasAnyDocs = docs.length > 0;
  const trimmedQuery = librarySearchQuery.trim();
  docsClearSearchBtn.hidden = librarySearchQuery.length === 0;

  if (!hasAnyDocs) {
    docsLibraryList.hidden = true;
    docsNoResultsState.hidden = true;
    docsEmptyState.hidden = false;
    docsLibraryList.replaceChildren();
    return;
  }

  docsEmptyState.hidden = true;
  const filtered = filterDocumentsByTitle(docs, trimmedQuery);
  const sorted = sortDocuments(filtered, librarySortMode);

  if (sorted.length === 0) {
    docsLibraryList.hidden = true;
    docsLibraryList.replaceChildren();
    docsNoResultsState.hidden = false;
    return;
  }

  docsNoResultsState.hidden = true;
  docsLibraryList.hidden = false;
  renderDocumentCollection(docsLibraryList, sorted);
}

function ensureStartupRecovery() {
  if (!startupRecoveryPromise) {
    startupRecoveryPromise = recoverPendingDrafts({ documentStore, recoveryBuffer }).then(
      (recovery) => {
        if (recovery.failedIds.length > 0) {
          setWorkspaceError(
            "Some unsaved edits from an earlier session could not be committed to browser storage yet."
          );
        }
        return recovery;
      },
      () => ({ recoveredIds: [], discardedIds: [], failedIds: [] })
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
    snapshot: flags.content ? (replica ? replica.exportSnapshot() : activeDoc.snapshot) : null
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

async function refreshWorkspaceLists() {
  try {
    await ensureStartupRecovery();
    const docs = await documentStore.listDocuments();
    cachedDocuments = docs;
    setWorkspaceError("");
    renderHomeRecentDocuments(docs);
    renderDocumentsLibrary(docs);
    renderInviteBanner(docs);
  } catch (err) {
    cachedDocuments = [];
    setWorkspaceError(`Unable to load saved documents: ${err.message}`);
    homeDocList.hidden = true;
    homeEmptyState.hidden = false;
    docsLibraryList.hidden = true;
    docsNoResultsState.hidden = true;
    docsEmptyState.hidden = false;
    renderInviteBanner([]);
  }
}

function navigateTo(view) {
  currentView = view;
  homeView.hidden = view !== "home";
  documentsView.hidden = view !== "documents";
  editorView.hidden = view !== "editor";

  navHomeBtn.classList.toggle("active", view === "home");
  navDocumentsBtn.classList.toggle("active", view === "documents");
  sidebarNewDocBtn.classList.remove("active");

  if (view === "home" || view === "documents") {
    if (activeAutosave && activeAutosave.hasPendingChanges()) {
      void activeAutosave.flush().finally(() => {
        void refreshWorkspaceLists();
      });
    } else {
      void refreshWorkspaceLists();
    }
  }
}

function createAutosaveForDocument(doc) {
  const controller = new DocumentAutosaveController({
    docId: doc.id,
    store: documentStore,
    debounceMs: 350,
    captureState: () => ({
      title: activeDoc && activeDoc.id === doc.id ? activeDoc.title : doc.title,
      roomId: activeDoc && activeDoc.id === doc.id ? activeDoc.roomId : doc.roomId,
      snapshot: replica ? replica.exportSnapshot() : doc.snapshot
    }),
    onStatusChange: ({ docId, state, error }) => {
      if (state === "saved") {
        recoveryBuffer.clear(docId);
      }
      if (!activeDoc || activeDoc.id !== docId) {
        syncUnloadProtection();
        return;
      }
      setSaveStatus(state, error ? error.message : "");
      syncUnloadProtection();
    },
    onSaved: (savedRecord) => {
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
      if (currentView === "home" || currentView === "documents") {
        void refreshWorkspaceLists();
      }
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
}

async function detachCurrentSession() {
  activeSessionToken += 1;

  const outgoingAutosave = activeAutosave;
  const outgoingReplica = replica;
  const outgoingDoc = activeDoc;
  const outgoingDocId = outgoingDoc?.id ?? null;
  const outgoingTransport = transport;

  const capturedPayload =
    outgoingAutosave && outgoingAutosave.hasPendingChanges() && outgoingDoc
      ? {
          title: outgoingDoc.title,
          roomId: outgoingDoc.roomId,
          snapshot: outgoingReplica ? outgoingReplica.exportSnapshot() : outgoingDoc.snapshot
        }
      : null;

  activeAutosave = null;
  transport = null;
  replica = null;
  activeDoc = null;
  persistedSignature = "";
  lastSyncedText = "";
  clearConflictPrompt();
  clearJoinDuplicatePrompts();
  setClipboardFeedback("");
  syncUnloadProtection();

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
      recoveryBuffer.clear(outgoingDocId);
    }
    syncUnloadProtection();
  }
}

async function disposeActiveSessionWithoutSaving() {
  activeSessionToken += 1;

  const outgoingAutosave = activeAutosave;
  const outgoingReplica = replica;
  const outgoingDocId = activeDoc?.id ?? null;
  const outgoingTransport = transport;

  activeAutosave = null;
  transport = null;
  replica = null;
  activeDoc = null;
  persistedSignature = "";
  lastSyncedText = "";
  clearConflictPrompt();
  clearJoinDuplicatePrompts();
  setClipboardFeedback("");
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
  }
  syncUnloadProtection();

  documentTitleInput.value = DEFAULT_DOCUMENT_TITLE;
  toolbarDocTitle.textContent = DEFAULT_DOCUMENT_TITLE;
  textarea.value = "";
  updateCharCount("");
  resizeEditorTextarea();
  roomIdInput.value = "";
  activeRoomLabel.textContent = "—";
  activeSiteLabel.textContent = "—";
  setCollabPhase("disconnected");
  setConnectionControlsState({
    inputsDisabled: true,
    canConnect: false,
    canDisconnect: false,
    canEdit: false
  });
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
  if (!activeDoc || !replica) {
    return;
  }

  const targetDocId = activeDoc.id;
  const roomId = activeDoc.roomId;
  const token = activeSessionToken;
  const url = wsUrlInput.value.trim();
  const siteId = siteIdInput.value.trim();

  if (!url || !siteId || !isValidDocumentRoomId(roomId)) {
    if (isManual) setConnectionPanelOpen(true);
    setCollabPhase("error", { detail: "Server URL, Room ID, and Site ID are required." });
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
    if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) {
      return;
    }
  }

  if (replica.getSiteId() !== siteId) {
    const snapshot = replica.exportSnapshot();
    const rebound = new ReplicaSession(siteId);
    rebound.importSnapshot(snapshot);
    replica = rebound;
  }

  clearConflictPrompt();
  setClipboardFeedback("");
  setCollabPhase("connecting", { detail: `Connecting to ${url}…` });
  setConnectionControlsState({
    inputsDisabled: true,
    canConnect: false,
    canDisconnect: false,
    canEdit: false
  });

  let sawSyncDownload = false;

  const nextTransport = new WebSocketTransportAdapter({
    url,
    roomId,
    replica,
    seedRoomOnSoloJoin: true,
    checkSyncCompatibility: allowReplaceOnConflict
      ? undefined
      : ({ localSnapshot, remoteSnapshot }) => checkSnapshotCompatibility(localSnapshot, remoteSnapshot),
    replaceReplicaForSync: (syncSiteId) => new ReplicaSession(syncSiteId),
    onReplicaReplaced: (replacementReplica) => {
      if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) return;
      replica = replacementReplica;
    },
    onSyncStateChange: ({ state }) => {
      if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) return;
      if (state === "connected") {
        setCollabPhase("connected");
      } else if (state === "synchronizing") {
        sawSyncDownload = true;
        setCollabPhase("synchronizing");
      } else if (state === "synchronized") {
        syncUiFromReplica({ persistIfChanged: true });
      }
    },
    onRemoteOperation: () => {
      if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) return;
      syncUiFromReplica({ persistIfChanged: true });
    },
    onError: (err) => {
      if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) return;
      setCollabPhase("error", { detail: err.message });
    },
    onClose: () => {
      if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) return;
      if (transport === nextTransport) {
        transport = null;
        replica?.setTransport(null);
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
      }
    }
  });

  transport = nextTransport;

  try {
    const joinedInfo = await nextTransport.connect();
    if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) {
      await nextTransport.close();
      return;
    }

    syncUiFromReplica({ persistIfChanged: true });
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
      focusEditorWhenReady &&
      currentView === "editor" &&
      !textarea.disabled &&
      (document.activeElement === document.body || document.activeElement === null)
    ) {
      focusEditorWhenReady = false;
      textarea.focus();
    }
  } catch (err) {
    if (token !== activeSessionToken || !activeDoc || activeDoc.id !== targetDocId) {
      return;
    }
    if (transport === nextTransport) {
      transport = null;
    }
    replica?.setTransport(null);
    activeSiteLabel.textContent = "—";

    if (err.code === "SYNC_DIVERGENCE_CONFLICT" && err.conflict) {
      const localChars = countCodePoints(replica.getText());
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
      focusEditorWhenReady &&
      currentView === "editor" &&
      !textarea.disabled &&
      (document.activeElement === document.body || document.activeElement === null)
    ) {
      focusEditorWhenReady = false;
      textarea.focus();
    }
  }
}

async function disconnect() {
  if (!transport) return;
  const activeTransport = transport;
  transport = null;
  replica?.setTransport(null);
  clearConflictPrompt();
  await activeTransport.close();

  if (!activeDoc) return;
  activeSiteLabel.textContent = "—";
  setCollabPhase("disconnected");
  setConnectionControlsState({
    inputsDisabled: false,
    canConnect: true,
    canDisconnect: false,
    canEdit: true
  });
}

function activateLoadedDocument(doc, { openConnectionPanel = false } = {}) {
  const siteId = ensureValidSiteId();
  const nextReplica = new ReplicaSession(siteId);
  nextReplica.importSnapshot(doc.snapshot);

  activeDoc = {
    ...doc,
    title: normalizeDocumentTitle(doc.title)
  };
  replica = nextReplica;
  transport = null;
  activeAutosave = createAutosaveForDocument(activeDoc);

  const restoredText = nextReplica.getText();
  lastSyncedText = restoredText;
  persistedSignature = computeReplicaSignature(nextReplica);

  documentTitleInput.value = activeDoc.title;
  toolbarDocTitle.textContent = activeDoc.title;
  textarea.value = restoredText;
  updateCharCount(restoredText);
  if (mainContent) {
    mainContent.scrollTop = 0;
  }
  resizeEditorTextarea();
  isComposing = false;
  focusEditorWhenReady = true;

  roomIdInput.value = activeDoc.roomId;
  activeRoomLabel.textContent = activeDoc.roomId;
  activeSiteLabel.textContent = "—";
  joinRoomInput.value = "";
  clearConflictPrompt();
  clearJoinDuplicatePrompts();
  setClipboardFeedback("");
  setSaveStatus("saved");
  syncUnloadProtection();
  setCollabPhase("disconnected", { detail: "Connecting to collaboration room…" });
  setConnectionControlsState({
    inputsDisabled: false,
    canConnect: true,
    canDisconnect: false,
    canEdit: true
  });
  setConnectionPanelOpen(openConnectionPanel);
  navigateTo("editor");
  void refreshWorkspaceLists();

  // Best-effort collaboration connection; editing remains available offline
  void connect({ isManual: false });
}

async function createNewDocument() {
  if (isCreatingDocument || isJoiningRoom) return;
  isCreatingDocument = true;
  homeNewDocBtn.disabled = true;
  sidebarNewDocBtn.disabled = true;
  docsNewDocBtn.disabled = true;

  const mySeq = ++transitionSeq;
  try {
    setWorkspaceError("");
    await ensureStartupRecovery();
    await detachCurrentSession();
    const createdDoc = await documentStore.createDocument({
      title: DEFAULT_DOCUMENT_TITLE
    });
    if (mySeq !== transitionSeq) {
      return;
    }
    activateLoadedDocument(createdDoc);
    textarea.focus();
  } catch (err) {
    setWorkspaceError(`Could not create document: ${err.message}`);
    navigateTo(currentView === "documents" ? "documents" : "home");
  } finally {
    isCreatingDocument = false;
    homeNewDocBtn.disabled = false;
    sidebarNewDocBtn.disabled = false;
    docsNewDocBtn.disabled = false;
  }
}

async function createAndOpenRoomDocument(roomId) {
  if (isJoiningRoom || isCreatingDocument) return;
  isJoiningRoom = true;
  joinRoomBtn.disabled = true;
  homeJoinSubmitBtn.disabled = true;

  const mySeq = ++transitionSeq;
  try {
    setWorkspaceError("");
    setHomeJoinFeedback("");
    clearJoinDuplicatePrompts();

    await ensureStartupRecovery();
    await detachCurrentSession();
    const joinedDoc = await documentStore.createDocument({
      title: DEFAULT_DOCUMENT_TITLE,
      roomId
    });
    if (mySeq !== transitionSeq) {
      return;
    }

    pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
    clearInviteQueryParam();
    homeJoinBar.hidden = true;
    homeJoinRoomInput.value = "";

    activateLoadedDocument(joinedDoc);
  } catch (err) {
    setWorkspaceError(`Unable to join room "${roomId}": ${err.message}`);
    if (currentView === "editor") {
      setClipboardFeedback(`Unable to join room "${roomId}": ${err.message}`, true);
    }
  } finally {
    isJoiningRoom = false;
    joinRoomBtn.disabled = false;
    homeJoinSubmitBtn.disabled = false;
  }
}

async function openDocumentById(docId) {
  if (!docId) return;

  if (activeDoc && activeDoc.id === docId) {
    setWorkspaceError("");
    pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
    clearInviteQueryParam();
    homeJoinBar.hidden = true;
    clearJoinDuplicatePrompts();
    navigateTo("editor");
    return;
  }

  const mySeq = ++transitionSeq;
  try {
    setWorkspaceError("");
    await ensureStartupRecovery();
    await detachCurrentSession();
    const doc = await documentStore.getDocument(docId);
    if (mySeq !== transitionSeq) {
      return;
    }
    if (!doc) {
      setWorkspaceError("Selected document could not be found in local storage.");
      await refreshWorkspaceLists();
      navigateTo(currentView === "documents" ? "documents" : "home");
      return;
    }
    pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
    clearInviteQueryParam();
    homeJoinBar.hidden = true;
    activateLoadedDocument(doc);
  } catch (err) {
    setWorkspaceError(`Could not open document: ${err.message}`);
    await refreshWorkspaceLists();
    navigateTo(currentView === "documents" ? "documents" : "home");
  }
}

async function handleJoinRoomRequest(rawRoomId, source) {
  if (isJoiningRoom || isCreatingDocument) return;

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
    const docs = await documentStore.listDocuments();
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

  await createAndOpenRoomDocument(targetRoomId);
}

// ============================================================================
// Workspace Document Actions: Rename, Duplicate, Delete
// ============================================================================

function openRenameDialog(docId) {
  const doc = cachedDocuments.find((d) => d.id === docId) || (activeDoc?.id === docId ? activeDoc : null);
  if (!doc) return;
  pendingRenameDocId = doc.id;
  renameModalError.textContent = "";
  renameModalInput.value = doc.title || DEFAULT_DOCUMENT_TITLE;
  renameModal.hidden = false;
  renameModalInput.focus();
  renameModalInput.select();
}

function closeRenameDialog() {
  pendingRenameDocId = null;
  renameModalError.textContent = "";
  renameModal.hidden = true;
}

async function submitRenameDialog() {
  if (!pendingRenameDocId || isMutatingAction) return;
  const targetDocId = pendingRenameDocId;
  const validated = validateExplicitRename(renameModalInput.value);
  if (!validated.ok) {
    renameModalError.textContent = validated.error;
    renameModalInput.focus();
    return;
  }

  isMutatingAction = true;
  renameModalSaveBtn.disabled = true;
  try {
    const updated = await documentStore.updateMetadata(targetDocId, {
      title: validated.title
    });
    if (activeDoc && activeDoc.id === targetDocId) {
      activeDoc.title = updated.title;
      activeDoc.updatedAt = updated.updatedAt;
      documentTitleInput.value = updated.title;
      toolbarDocTitle.textContent = updated.title;
    }
    closeRenameDialog();
    await refreshWorkspaceLists();
  } catch (err) {
    renameModalError.textContent = `Rename failed: ${err.message}`;
  } finally {
    isMutatingAction = false;
    renameModalSaveBtn.disabled = false;
  }
}

async function handleDuplicateDocument(docId) {
  if (!docId || isMutatingAction) return;
  isMutatingAction = true;
  try {
    setWorkspaceError("");
    await ensureStartupRecovery();
    if (activeDoc && activeDoc.id === docId && activeAutosave && activeAutosave.hasPendingChanges()) {
      await activeAutosave.flush();
    }
    await documentStore.duplicateDocument(docId);
    await refreshWorkspaceLists();
  } catch (err) {
    setWorkspaceError(`Could not duplicate document: ${err.message}`);
  } finally {
    isMutatingAction = false;
  }
}

function openDeleteDialog(docId) {
  const doc = cachedDocuments.find((d) => d.id === docId) || (activeDoc?.id === docId ? activeDoc : null);
  if (!doc) return;
  pendingDeleteDoc = { id: doc.id, title: doc.title || DEFAULT_DOCUMENT_TITLE };
  deleteModalError.textContent = "";
  deleteModalDesc.textContent =
    `Permanently delete "${pendingDeleteDoc.title}" from local browser storage? ` +
    "This cannot be undone.";
  deleteModal.hidden = false;
  deleteModalCancelBtn.focus();
}

function closeDeleteDialog() {
  pendingDeleteDoc = null;
  deleteModalError.textContent = "";
  deleteModal.hidden = true;
}

async function confirmDeleteDialog() {
  if (!pendingDeleteDoc || isMutatingAction) return;
  const targetId = pendingDeleteDoc.id;

  isMutatingAction = true;
  deleteModalConfirmBtn.disabled = true;
  try {
    await ensureStartupRecovery();
    if (activeDoc && activeDoc.id === targetId) {
      await disposeActiveSessionWithoutSaving();
    }
    await documentStore.deleteDocument(targetId);
    recoveryBuffer.clear(targetId);
    syncUnloadProtection();
    closeDeleteDialog();
    await refreshWorkspaceLists();
    if (currentView === "editor" && !activeDoc) {
      navigateTo("home");
    }
  } catch (err) {
    deleteModalError.textContent = `Delete failed: ${err.message}`;
  } finally {
    isMutatingAction = false;
    deleteModalConfirmBtn.disabled = false;
  }
}

function handleDocumentListClick(event) {
  const target = event.target instanceof Element ? event.target : null;
  if (!target) return;
  const actionBtn = target.closest("[data-action]");
  const item = target.closest(".doc-item");
  const docId = item?.dataset?.docId;
  if (!actionBtn || !docId) return;

  const action = actionBtn.dataset.action;
  if (action === "open") {
    void openDocumentById(docId);
  } else if (action === "rename") {
    openRenameDialog(docId);
  } else if (action === "duplicate") {
    void handleDuplicateDocument(docId);
  } else if (action === "delete") {
    openDeleteDialog(docId);
  }
}

// Responsive initial sidebar state for narrower viewports
if (window.innerWidth <= 768) {
  setSidebarCollapsed(true);
}

// Event Listeners
sidebarToggleBtn.addEventListener("click", () => {
  setSidebarCollapsed(!sidebarCollapsed);
});

navHomeBrandBtn.addEventListener("click", () => {
  navigateTo("home");
});

navHomeBtn.addEventListener("click", () => {
  navigateTo("home");
});

navDocumentsBtn.addEventListener("click", () => {
  navigateTo("documents");
});

homeViewAllBtn.addEventListener("click", () => {
  navigateTo("documents");
});

sidebarSearchBtn.addEventListener("click", () => {
  navigateTo("documents");
  docsSearchInput.focus();
});

sidebarNewDocBtn.addEventListener("click", () => {
  void createNewDocument();
});

homeNewDocBtn.addEventListener("click", () => {
  void createNewDocument();
});

docsNewDocBtn.addEventListener("click", () => {
  void createNewDocument();
});

docsSearchInput.addEventListener("input", () => {
  librarySearchQuery = docsSearchInput.value;
  renderDocumentsLibrary(cachedDocuments);
});

docsClearSearchBtn.addEventListener("click", () => {
  librarySearchQuery = "";
  docsSearchInput.value = "";
  renderDocumentsLibrary(cachedDocuments);
  docsSearchInput.focus();
});

docsResetSearchBtn.addEventListener("click", () => {
  librarySearchQuery = "";
  docsSearchInput.value = "";
  renderDocumentsLibrary(cachedDocuments);
  docsSearchInput.focus();
});

docsSortSelect.addEventListener("change", () => {
  librarySortMode = docsSortSelect.value;
  renderDocumentsLibrary(cachedDocuments);
});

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
  void openDocumentById(existingDocId);
});

homeJoinCreateNewBtn.addEventListener("click", () => {
  if (!pendingHomeJoinDuplicate) return;
  const { roomId } = pendingHomeJoinDuplicate;
  clearJoinDuplicatePrompts();
  void createAndOpenRoomDocument(roomId);
});

homeInvitePrimaryBtn.addEventListener("click", () => {
  if (!pendingInvite || !pendingInvite.valid) return;
  const existingId = homeInvitePrimaryBtn.dataset.existingDocId;
  if (existingId) {
    void openDocumentById(existingId);
  } else {
    void createAndOpenRoomDocument(pendingInvite.roomId);
  }
});

homeInviteSecondaryBtn.addEventListener("click", () => {
  if (!pendingInvite || !pendingInvite.valid) return;
  void createAndOpenRoomDocument(pendingInvite.roomId);
});

homeInviteDismissBtn.addEventListener("click", () => {
  pendingInvite = { hasInvite: false, valid: false, roomId: null, error: null };
  clearInviteQueryParam();
  homeInviteBanner.hidden = true;
});

homeDocList.addEventListener("click", handleDocumentListClick);
docsLibraryList.addEventListener("click", handleDocumentListClick);

// Rename & Delete Modals
renameModalForm.addEventListener("submit", (event) => {
  event.preventDefault();
  void submitRenameDialog();
});
renameModalCancelBtn.addEventListener("click", closeRenameDialog);
renameModal.addEventListener("click", (event) => {
  if (event.target === renameModal) closeRenameDialog();
});

deleteModalConfirmBtn.addEventListener("click", () => {
  void confirmDeleteDialog();
});
deleteModalCancelBtn.addEventListener("click", closeDeleteDialog);
deleteModal.addEventListener("click", (event) => {
  if (event.target === deleteModal) closeDeleteDialog();
});

window.addEventListener("keydown", (event) => {
  if (event.key === "Escape") {
    if (!renameModal.hidden) closeRenameDialog();
    if (!deleteModal.hidden) closeDeleteDialog();
  }
});

connectionToggleBtn.addEventListener("click", () => {
  setConnectionPanelOpen(!connectionPanelOpen);
});

copyRoomBtn.addEventListener("click", async () => {
  if (!activeDoc) return;
  const res = await copyTextToClipboard(activeDoc.roomId);
  if (res.ok) {
    setClipboardFeedback(`Copied room ID "${activeDoc.roomId}".`, false);
  } else {
    setClipboardFeedback(res.error, true);
  }
});

copyInviteBtn.addEventListener("click", async () => {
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
  void openDocumentById(existingDocId);
});

editorJoinCreateNewBtn.addEventListener("click", () => {
  if (!pendingEditorJoinDuplicate) return;
  const { roomId } = pendingEditorJoinDuplicate;
  clearJoinDuplicatePrompts();
  void createAndOpenRoomDocument(roomId);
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
  void createAndOpenRoomDocument(targetRoomId);
});

conflictDiscardSyncBtn.addEventListener("click", () => {
  if (!pendingConflict) return;
  clearConflictPrompt();
  void connect({ isManual: true, allowReplaceOnConflict: true });
});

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
    const changed = applyTextDiff(replica, lastSyncedText, nextText);
    lastSyncedText = replica.getText();
    updateCharCount(lastSyncedText);
    if (changed) {
      persistedSignature = computeReplicaSignature(replica);
      activeAutosave?.markDirty({ content: true });
    }
  } catch (err) {
    setCollabPhase("error", { detail: `Edit failed: ${err.message}` });
  }
}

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

window.addEventListener("resize", () => {
  if (currentView === "editor") {
    resizeEditorTextarea();
  }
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

window.addEventListener("pageshow", () => {
  pendingUnloadClose = false;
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

// Initialize on Home workspace and load persisted documents
navigateTo("home");
