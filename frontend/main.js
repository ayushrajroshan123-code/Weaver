import {
  createIcons,
  Command,
  FilePlus,
  FileText,
  Search,
  Home,
  Clock,
  Files,
  Menu,
  Users,
  Settings,
  PanelLeftClose,
  PanelLeftOpen,
  Activity,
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
  countCodePoints,
  countWords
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
  describeLocalSaveStatus,
  describeCollaborationStatus
} from "./collaboration.js";
import {
  DEFAULT_SORT_MODE,
  DEFAULT_RECENT_LIMIT,
  filterDocumentsByTitle,
  sortDocuments,
  getRecentDocuments,
  validateExplicitRename,
  assignDocumentCardColors
} from "./workspace.js";
import {
  isMacPlatform,
  formatShortcutHint,
  matchGlobalShortcut,
  filterCommands,
  stepSelectedIndex
} from "./command-palette.js";

const APP_ICONS = {
  Command,
  FilePlus,
  FileText,
  Search,
  Home,
  Clock,
  Files,
  Menu,
  Users,
  Settings,
  PanelLeftClose,
  PanelLeftOpen,
  Activity,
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
const sidebarBackdrop = document.getElementById("sidebar-backdrop");
const sidebarToggleBtn = document.getElementById("sidebar-toggle-btn");
const sidebarToggleLabel = document.getElementById("sidebar-toggle-label");
const mobileMenuBtn = document.getElementById("mobile-menu-btn");
const mobileDrawerCloseBtn = document.getElementById("mobile-drawer-close-btn");
const navHomeBrandBtn = document.getElementById("nav-home-brand");
const navHomeBtn = document.getElementById("nav-home-btn");
const navDocumentsBtn = document.getElementById("nav-documents-btn");
const sidebarNewDocBtn = document.getElementById("sidebar-new-doc-btn");
const sidebarSearchBtn = document.getElementById("sidebar-search-btn");
const sidebarRecentList = document.getElementById("sidebar-recent-list");
const sidebarRecentEmpty = document.getElementById("sidebar-recent-empty");
const homeNewDocBtn = document.getElementById("home-new-doc-btn");
const homeEmptyNewDocBtn = document.getElementById("home-empty-new-doc-btn");
const homeJoinRoomToggleBtn = document.getElementById("home-join-room-toggle-btn");
const homeViewAllBtn = document.getElementById("home-view-all-btn");
const homeView = document.getElementById("home-view");
const documentsView = document.getElementById("documents-view");
const editorView = document.getElementById("editor-view");
const homeLoadingState = document.getElementById("home-loading-state");
const homeDocList = document.getElementById("home-doc-list");
const homeEmptyState = document.getElementById("home-empty-state");
const homeErrorBanner = document.getElementById("home-error-banner");

// Documents Library Elements
const docsNewDocBtn = document.getElementById("docs-new-doc-btn");
const docsEmptyNewDocBtn = document.getElementById("docs-empty-new-doc-btn");
const docsSearchInput = document.getElementById("docs-search-input");
const docsClearSearchBtn = document.getElementById("docs-clear-search-btn");
const docsSortSelect = document.getElementById("docs-sort-select");
const docsErrorBanner = document.getElementById("docs-error-banner");
const docsTableShell = document.getElementById("docs-table-shell");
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
const charCountUnit = document.getElementById("char-count-unit");
const wordCountValue = document.getElementById("word-count-value");
const wordCountUnit = document.getElementById("word-count-unit");
const diagnosticsToggleBtn = document.getElementById("diagnostics-toggle-btn");
const diagnosticsPopover = document.getElementById("diagnostics-popover");
const diagnosticsCloseBtn = document.getElementById("diagnostics-close-btn");
const diagSiteId = document.getElementById("diag-site-id");
const diagCounter = document.getElementById("diag-counter");
const diagOpsSent = document.getElementById("diag-ops-sent");
const diagOpsReceived = document.getElementById("diag-ops-received");
const diagPendingDeps = document.getElementById("diag-pending-deps");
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

const commandPaletteModal = document.getElementById("command-palette-modal");
const commandPaletteInput = document.getElementById("command-palette-input");
const commandPaletteList = document.getElementById("command-palette-list");
const commandPaletteEmpty = document.getElementById("command-palette-empty");
const commandPaletteShortcutHint = document.getElementById("command-palette-shortcut-hint");

const IS_MAC = isMacPlatform();
if (commandPaletteShortcutHint) {
  commandPaletteShortcutHint.textContent = formatShortcutHint("K", IS_MAC);
}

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
let mobileDrawerOpen = false;
let connectionPanelOpen = false;
let diagnosticsPopoverOpen = false;
let isCreatingDocument = false;
let isJoiningRoom = false;
let isMutatingAction = false;
let transitionSeq = 0;

// Library Search & Sort State
let librarySearchQuery = "";
let librarySortMode = DEFAULT_SORT_MODE;
let cachedDocuments = [];
let hasLoadedWorkspaceOnce = false;

// Modal Targets
let pendingRenameDocId = null;
let pendingDeleteDoc = null;
let renameModalPreviousFocus = null;
let deleteModalPreviousFocus = null;
let paletteSelectedIndex = 0;
let paletteFilteredCommands = [];
let palettePreviousFocus = null;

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
  sidebarToggleBtn.setAttribute("aria-label", label);
  sidebarToggleBtn.dataset.tooltip = label;
  sidebarToggleBtn.removeAttribute("title");
  if (sidebarToggleLabel) {
    sidebarToggleLabel.textContent = collapsed ? "Expand" : "Collapse";
  }
}

function isMobileViewport() {
  return window.innerWidth <= 768;
}

function setMobileDrawerOpen(open, { restoreFocus = false } = {}) {
  const nextOpen = Boolean(open) && isMobileViewport();
  mobileDrawerOpen = nextOpen;
  sidebar.classList.toggle("mobile-open", nextOpen);
  if (sidebarBackdrop) {
    sidebarBackdrop.hidden = !nextOpen;
  }
  if (mobileMenuBtn) {
    mobileMenuBtn.setAttribute("aria-expanded", String(nextOpen));
  }
  if (nextOpen) {
    mobileDrawerCloseBtn?.focus();
  } else if (restoreFocus) {
    mobileMenuBtn?.focus();
  }
}

function toggleSidebar() {
  if (isMobileViewport()) {
    setMobileDrawerOpen(!mobileDrawerOpen, { restoreFocus: mobileDrawerOpen });
  } else {
    setSidebarCollapsed(!sidebarCollapsed);
  }
}

function getPaletteCommands() {
  return [
    {
      id: "new-document",
      label: "New document",
      icon: "file-plus",
      keywords: ["create", "blank", "write", "doc", "new"],
      run: () => {
        if (mobileDrawerOpen) {
          setMobileDrawerOpen(false);
        }
        closeCommandPalette({ restoreFocus: false });
        void createNewDocument();
      }
    },
    {
      id: "go-recent",
      label: "Go to Recent",
      icon: "clock",
      keywords: ["home", "recent", "workspace", "cards"],
      run: () => {
        closeCommandPalette({ restoreFocus: false });
        navigateTo("home");
      }
    },
    {
      id: "go-documents",
      label: "Go to Documents",
      icon: "files",
      keywords: ["library", "all", "list", "files", "documents"],
      run: () => {
        closeCommandPalette({ restoreFocus: false });
        navigateTo("documents");
      }
    },
    {
      id: "search-documents",
      label: "Search documents",
      icon: "search",
      keywords: ["find", "filter", "library", "search"],
      run: () => {
        closeCommandPalette({ restoreFocus: false });
        navigateTo("documents");
        docsSearchInput.focus();
      }
    },
    {
      id: "toggle-sidebar",
      label: "Toggle sidebar",
      icon: sidebarCollapsed ? "panel-left-open" : "panel-left-close",
      shortcut: formatShortcutHint("\\", IS_MAC),
      keywords: ["collapse", "expand", "menu", "drawer", "navigation", "sidebar"],
      run: () => {
        closeCommandPalette({ restoreFocus: true });
        toggleSidebar();
      }
    }
  ];
}

function syncCommandPaletteSelection({ scrollIntoView = false } = {}) {
  const buttons = commandPaletteList.querySelectorAll(".command-palette-item");
  buttons.forEach((btn, idx) => {
    const selected = idx === paletteSelectedIndex;
    btn.classList.toggle("is-selected", selected);
    btn.setAttribute("aria-selected", String(selected));
    if (selected && scrollIntoView) {
      btn.scrollIntoView({ block: "nearest" });
    }
  });

  const activeCmd = paletteFilteredCommands[paletteSelectedIndex];
  if (activeCmd) {
    commandPaletteInput.setAttribute("aria-activedescendant", `cmd-opt-${activeCmd.id}`);
  } else {
    commandPaletteInput.removeAttribute("aria-activedescendant");
  }
}

function renderCommandPalette() {
  paletteFilteredCommands = filterCommands(getPaletteCommands(), commandPaletteInput.value);
  if (paletteFilteredCommands.length === 0) {
    paletteSelectedIndex = -1;
  } else if (paletteSelectedIndex < 0 || paletteSelectedIndex >= paletteFilteredCommands.length) {
    paletteSelectedIndex = 0;
  }

  commandPaletteList.innerHTML = "";
  const isEmpty = paletteFilteredCommands.length === 0;
  commandPaletteList.hidden = isEmpty;
  commandPaletteEmpty.hidden = !isEmpty;

  for (let i = 0; i < paletteFilteredCommands.length; i += 1) {
    const cmd = paletteFilteredCommands[i];
    const itemBtn = document.createElement("button");
    itemBtn.type = "button";
    itemBtn.id = `cmd-opt-${cmd.id}`;
    itemBtn.className = "command-palette-item";
    itemBtn.setAttribute("role", "option");
    itemBtn.setAttribute("aria-selected", String(i === paletteSelectedIndex));
    if (i === paletteSelectedIndex) {
      itemBtn.classList.add("is-selected");
    }

    const leftSpan = document.createElement("span");
    leftSpan.className = "command-palette-item-left";

    const iconEl = document.createElement("i");
    iconEl.dataset.lucide = cmd.icon;
    iconEl.className = "icon icon-toolbar";

    const labelSpan = document.createElement("span");
    labelSpan.className = "command-palette-item-label";
    labelSpan.textContent = cmd.label;

    leftSpan.appendChild(iconEl);
    leftSpan.appendChild(labelSpan);
    itemBtn.appendChild(leftSpan);

    if (cmd.shortcut) {
      const kbdEl = document.createElement("kbd");
      kbdEl.className = "command-palette-kbd";
      kbdEl.textContent = cmd.shortcut;
      itemBtn.appendChild(kbdEl);
    }

    itemBtn.addEventListener("mouseenter", () => {
      if (paletteSelectedIndex !== i) {
        paletteSelectedIndex = i;
        syncCommandPaletteSelection();
      }
    });

    itemBtn.addEventListener("click", () => {
      cmd.run();
    });

    commandPaletteList.appendChild(itemBtn);
  }

  createIcons({ icons: APP_ICONS });
  syncCommandPaletteSelection();
}

function openCommandPalette() {
  if (!renameModal.hidden || !deleteModal.hidden) {
    return;
  }
  if (diagnosticsPopoverOpen) {
    setDiagnosticsPopoverOpen(false);
  }
  if (commandPaletteModal.hidden) {
    palettePreviousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  }
  commandPaletteInput.value = "";
  paletteSelectedIndex = 0;
  renderCommandPalette();
  commandPaletteModal.hidden = false;
  commandPaletteInput.focus();
}

function restoreFocusIfVisible(target) {
  if (target && target.isConnected && !target.closest("[hidden]") && typeof target.focus === "function") {
    target.focus();
  }
}

function trapModalTabKey(modalEl, event) {
  if (event.key !== "Tab" || !modalEl || modalEl.hidden) {
    return;
  }
  const focusables = Array.from(
    modalEl.querySelectorAll(
      'button:not([disabled]):not([hidden]), input:not([disabled]):not([hidden]), select:not([disabled]):not([hidden]), textarea:not([disabled]):not([hidden]), a[href], [tabindex]:not([tabindex="-1"])'
    )
  ).filter((el) => el instanceof HTMLElement && !el.closest("[hidden]") && el.offsetParent !== null);

  if (focusables.length === 0) {
    event.preventDefault();
    return;
  }
  const first = focusables[0];
  const last = focusables[focusables.length - 1];
  if (event.shiftKey) {
    if (document.activeElement === first || !modalEl.contains(document.activeElement)) {
      event.preventDefault();
      last.focus();
    }
  } else if (document.activeElement === last || !modalEl.contains(document.activeElement)) {
    event.preventDefault();
    first.focus();
  }
}

function closeCommandPalette({ restoreFocus = true } = {}) {
  if (commandPaletteModal.hidden) return;
  commandPaletteModal.hidden = true;
  const target = palettePreviousFocus;
  palettePreviousFocus = null;
  if (restoreFocus) {
    restoreFocusIfVisible(target);
  }
}

function setConnectionPanelOpen(open) {
  connectionPanelOpen = open;
  connectionPanel.hidden = !open;
  connectionToggleBtn.setAttribute("aria-expanded", String(open));
}

function formatPendingDependencies(pending) {
  if (!pending) return "0";
  const operations = pending.operations ?? 0;
  const deletions = pending.deletions ?? 0;
  const total = operations + deletions;
  if (total === 0) return "0";
  return `${total} (${operations} ins, ${deletions} del)`;
}

function updateDiagnostics() {
  if (!replica || !activeDoc) {
    diagSiteId.textContent = "—";
    diagCounter.textContent = "0";
    diagOpsSent.textContent = "0";
    diagOpsReceived.textContent = "0";
    diagPendingDeps.textContent = "0";
    return;
  }

  const stats = replica.getExchangeStats();
  const pending = replica.getPendingCount();
  diagSiteId.textContent = replica.getSiteId();
  diagCounter.textContent = String(replica.getCounter());
  diagOpsSent.textContent = String(stats.sent);
  diagOpsReceived.textContent = String(stats.received);
  diagPendingDeps.textContent = formatPendingDependencies(pending);
}

function setDiagnosticsPopoverOpen(open, { restoreFocus = false } = {}) {
  diagnosticsPopoverOpen = open;
  diagnosticsPopover.hidden = !open;
  diagnosticsToggleBtn.setAttribute("aria-expanded", String(open));
  if (open) {
    updateDiagnostics();
  } else if (restoreFocus) {
    diagnosticsToggleBtn.focus();
  }
}

function setSaveStatus(state, message = "") {
  const info = describeLocalSaveStatus({ state, detail: message });
  saveStatusLabel.className = `toolbar-meta save-status save-status-${state}`;
  saveStatusLabel.textContent = info.label;
  saveStatusLabel.title = info.title;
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

function updateCharCount(text) {
  const charCount = countCodePoints(text);
  const wordCount = countWords(text);
  charCountValue.textContent = String(charCount);
  charCountUnit.textContent = charCount === 1 ? "character" : "characters";
  wordCountValue.textContent = String(wordCount);
  wordCountUnit.textContent = wordCount === 1 ? "word" : "words";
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
      "Join this collaboration room to create a local document and connect to the shared room.";
    homeInvitePrimaryBtn.textContent = "Join room";
    delete homeInvitePrimaryBtn.dataset.existingDocId;
    homeInviteSecondaryBtn.hidden = true;
  }
}

function createDocumentItemElement(doc) {
  const title = doc.title || DEFAULT_DOCUMENT_TITLE;
  const charCount = Number.isFinite(doc.charCount) ? doc.charCount : 0;
  const charLabel = `${charCount} ${charCount === 1 ? "char" : "chars"}`;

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
  openBtn.setAttribute("aria-label", `Open "${title}"`);

  const main = document.createElement("span");
  main.className = "doc-row-main";
  main.appendChild(createLucidePlaceholder("file-text", "icon icon-toolbar doc-row-icon"));

  const titleSpan = document.createElement("span");
  titleSpan.className = "doc-row-title";
  titleSpan.textContent = title;
  titleSpan.title = title;
  main.appendChild(titleSpan);

  const updatedSpan = document.createElement("span");
  updatedSpan.className = "doc-row-updated";
  updatedSpan.textContent = formatModifiedTime(doc.updatedAt);
  updatedSpan.title = new Date(doc.updatedAt).toLocaleString();

  const charsSpan = document.createElement("span");
  charsSpan.className = "doc-row-chars";
  charsSpan.textContent = charLabel;

  openBtn.appendChild(main);
  openBtn.appendChild(updatedSpan);
  openBtn.appendChild(charsSpan);

  const actions = document.createElement("div");
  actions.className = "doc-item-actions";
  actions.setAttribute("role", "group");
  actions.setAttribute("aria-label", `Actions for ${title}`);

  const renameBtn = document.createElement("button");
  renameBtn.type = "button";
  renameBtn.className = "icon-btn doc-action-btn";
  renameBtn.dataset.action = "rename";
  renameBtn.title = `Rename "${title}"`;
  renameBtn.setAttribute("aria-label", `Rename ${title}`);
  renameBtn.appendChild(createLucidePlaceholder("pencil", "icon icon-toolbar"));

  const dupBtn = document.createElement("button");
  dupBtn.type = "button";
  dupBtn.className = "icon-btn doc-action-btn";
  dupBtn.dataset.action = "duplicate";
  dupBtn.title = `Duplicate "${title}"`;
  dupBtn.setAttribute("aria-label", `Duplicate ${title}`);
  dupBtn.appendChild(createLucidePlaceholder("copy", "icon icon-toolbar"));

  const delBtn = document.createElement("button");
  delBtn.type = "button";
  delBtn.className = "icon-btn doc-action-btn doc-action-danger";
  delBtn.dataset.action = "delete";
  delBtn.title = `Delete "${title}"`;
  delBtn.setAttribute("aria-label", `Delete ${title}`);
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

function renderSidebarRecentDocuments(docs = []) {
  if (!sidebarRecentList || !sidebarRecentEmpty) return;
  const recent = getRecentDocuments(docs, DEFAULT_RECENT_LIMIT);
  const hasRecent = recent.length > 0;
  sidebarRecentList.hidden = !hasRecent;
  sidebarRecentEmpty.hidden = hasRecent;
  sidebarRecentList.replaceChildren();

  if (!hasRecent) {
    return;
  }

  for (const doc of recent) {
    const title = doc.title || DEFAULT_DOCUMENT_TITLE;
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "sidebar-item sidebar-recent-item";
    btn.dataset.docId = doc.id;
    btn.title = title;
    btn.setAttribute("aria-label", title);

    const isCurrent = Boolean(activeDoc && activeDoc.id === doc.id && currentView === "editor");
    if (isCurrent) {
      btn.classList.add("active");
      btn.setAttribute("aria-current", "page");
    }

    btn.appendChild(createLucidePlaceholder("file-text", "icon icon-sidebar"));
    const labelSpan = document.createElement("span");
    labelSpan.className = "sidebar-label";
    labelSpan.textContent = title;
    btn.appendChild(labelSpan);

    sidebarRecentList.appendChild(btn);
  }
  createIcons({ icons: APP_ICONS });
}

function createHomeDocumentCardElement(doc, cardColor = "blue") {
  const title = doc.title || DEFAULT_DOCUMENT_TITLE;
  const charCount = Number.isFinite(doc.charCount) ? doc.charCount : 0;
  const charLabel = `${charCount} ${charCount === 1 ? "char" : "chars"}`;

  const card = document.createElement("article");
  card.className = "home-doc-card doc-item";
  if (activeDoc && activeDoc.id === doc.id) {
    card.classList.add("doc-row-current");
  }
  card.dataset.docId = doc.id;
  card.dataset.roomId = doc.roomId;
  card.dataset.cardColor = cardColor;

  const topRow = document.createElement("div");
  topRow.className = "home-card-top";

  const iconWrap = document.createElement("span");
  iconWrap.className = "home-card-icon";
  iconWrap.setAttribute("aria-hidden", "true");
  iconWrap.appendChild(createLucidePlaceholder("file-text", "icon icon-toolbar"));

  const actions = document.createElement("div");
  actions.className = "home-card-actions";
  actions.setAttribute("role", "group");
  actions.setAttribute("aria-label", `Actions for ${title}`);

  const renameBtn = document.createElement("button");
  renameBtn.type = "button";
  renameBtn.className = "icon-btn doc-action-btn";
  renameBtn.dataset.action = "rename";
  renameBtn.title = `Rename "${title}"`;
  renameBtn.setAttribute("aria-label", `Rename ${title}`);
  renameBtn.appendChild(createLucidePlaceholder("pencil", "icon icon-toolbar"));

  const dupBtn = document.createElement("button");
  dupBtn.type = "button";
  dupBtn.className = "icon-btn doc-action-btn";
  dupBtn.dataset.action = "duplicate";
  dupBtn.title = `Duplicate "${title}"`;
  dupBtn.setAttribute("aria-label", `Duplicate ${title}`);
  dupBtn.appendChild(createLucidePlaceholder("copy", "icon icon-toolbar"));

  const delBtn = document.createElement("button");
  delBtn.type = "button";
  delBtn.className = "icon-btn doc-action-btn doc-action-danger";
  delBtn.dataset.action = "delete";
  delBtn.title = `Delete "${title}"`;
  delBtn.setAttribute("aria-label", `Delete ${title}`);
  delBtn.appendChild(createLucidePlaceholder("trash-2", "icon icon-toolbar"));

  actions.appendChild(renameBtn);
  actions.appendChild(dupBtn);
  actions.appendChild(delBtn);

  topRow.appendChild(iconWrap);
  topRow.appendChild(actions);

  const openBtn = document.createElement("button");
  openBtn.type = "button";
  openBtn.className = "home-card-open";
  openBtn.dataset.action = "open";
  openBtn.setAttribute("aria-label", `Open "${title}"`);

  const titleEl = document.createElement("span");
  titleEl.className = "home-card-title";
  titleEl.textContent = title;
  titleEl.title = title;

  const metaEl = document.createElement("span");
  metaEl.className = "home-card-meta";
  metaEl.textContent = `${formatModifiedTime(doc.updatedAt)} · ${charLabel}`;
  metaEl.title = new Date(doc.updatedAt).toLocaleString();

  openBtn.appendChild(titleEl);
  openBtn.appendChild(metaEl);

  card.appendChild(topRow);
  card.appendChild(openBtn);
  return card;
}

function renderHomeRecentDocuments(docs) {
  const recent = getRecentDocuments(docs, DEFAULT_RECENT_LIMIT);
  const cardColors = assignDocumentCardColors(recent);
  const hasRecent = recent.length > 0;
  if (homeLoadingState) {
    homeLoadingState.hidden = true;
  }
  homeDocList.hidden = !hasRecent;
  homeEmptyState.hidden = hasRecent;
  homeViewAllBtn.hidden = docs.length === 0;
  homeDocList.replaceChildren();
  for (const doc of recent) {
    homeDocList.appendChild(createHomeDocumentCardElement(doc, cardColors.get(doc.id)));
  }
  createIcons({ icons: APP_ICONS });
}

function renderDocumentsLibrary(docs) {
  const hasAnyDocs = docs.length > 0;
  const trimmedQuery = librarySearchQuery.trim();
  docsClearSearchBtn.hidden = librarySearchQuery.length === 0;

  if (!hasAnyDocs) {
    if (docsTableShell) docsTableShell.hidden = true;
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
    if (docsTableShell) docsTableShell.hidden = true;
    docsLibraryList.hidden = true;
    docsLibraryList.replaceChildren();
    docsNoResultsState.hidden = false;
    return;
  }

  docsNoResultsState.hidden = true;
  if (docsTableShell) docsTableShell.hidden = false;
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
  if (!hasLoadedWorkspaceOnce && homeLoadingState) {
    homeLoadingState.hidden = false;
    homeDocList.hidden = true;
    homeEmptyState.hidden = true;
  }
  try {
    await ensureStartupRecovery();
    const docs = await documentStore.listDocuments();
    hasLoadedWorkspaceOnce = true;
    cachedDocuments = docs;
    setWorkspaceError("");
    renderSidebarRecentDocuments(docs);
    renderHomeRecentDocuments(docs);
    renderDocumentsLibrary(docs);
    renderInviteBanner(docs);
  } catch (err) {
    hasLoadedWorkspaceOnce = true;
    cachedDocuments = [];
    setWorkspaceError(`Unable to load saved documents: ${err.message}`);
    renderSidebarRecentDocuments([]);
    if (homeLoadingState) {
      homeLoadingState.hidden = true;
    }
    homeDocList.hidden = true;
    homeEmptyState.hidden = false;
    if (docsTableShell) {
      docsTableShell.hidden = true;
    }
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
  if (view === "home") {
    navHomeBtn.setAttribute("aria-current", "page");
  } else {
    navHomeBtn.removeAttribute("aria-current");
  }

  navDocumentsBtn.classList.toggle("active", view === "documents");
  if (view === "documents") {
    navDocumentsBtn.setAttribute("aria-current", "page");
  } else {
    navDocumentsBtn.removeAttribute("aria-current");
  }

  sidebarNewDocBtn.classList.remove("active");
  renderSidebarRecentDocuments(cachedDocuments);

  if (mobileDrawerOpen) {
    setMobileDrawerOpen(false);
  }

  if (view !== "editor" && diagnosticsPopoverOpen) {
    setDiagnosticsPopoverOpen(false);
  }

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
      void refreshWorkspaceLists();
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

  updateDiagnostics();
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
  setDiagnosticsPopoverOpen(false);
  updateDiagnostics();
  roomIdInput.value = "";
  activeRoomLabel.textContent = "—";
  activeSiteLabel.textContent = "—";
  setSaveStatus("saved");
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
        updateDiagnostics();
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
  setDiagnosticsPopoverOpen(false);
  updateDiagnostics();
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
  setCollabPhase("disconnected");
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
  renameModalPreviousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  pendingRenameDocId = doc.id;
  renameModalError.textContent = "";
  renameModalInput.value = doc.title || DEFAULT_DOCUMENT_TITLE;
  renameModal.hidden = false;
  renameModalInput.focus();
  renameModalInput.select();
}

function closeRenameDialog({ restoreFocus = true } = {}) {
  pendingRenameDocId = null;
  renameModalError.textContent = "";
  renameModal.hidden = true;
  const target = renameModalPreviousFocus;
  renameModalPreviousFocus = null;
  if (restoreFocus) {
    restoreFocusIfVisible(target);
  }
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
  deleteModalPreviousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  pendingDeleteDoc = { id: doc.id, title: doc.title || DEFAULT_DOCUMENT_TITLE };
  deleteModalError.textContent = "";
  deleteModalDesc.textContent =
    `Permanently delete "${pendingDeleteDoc.title}" from local browser storage? ` +
    "This cannot be undone.";
  deleteModal.hidden = false;
  deleteModalCancelBtn.focus();
}

function closeDeleteDialog({ restoreFocus = true } = {}) {
  pendingDeleteDoc = null;
  deleteModalError.textContent = "";
  deleteModal.hidden = true;
  const target = deleteModalPreviousFocus;
  deleteModalPreviousFocus = null;
  if (restoreFocus) {
    restoreFocusIfVisible(target);
  }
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

// Event Listeners
sidebarToggleBtn.addEventListener("click", () => {
  setSidebarCollapsed(!sidebarCollapsed);
});

mobileMenuBtn?.addEventListener("click", () => {
  setMobileDrawerOpen(true);
});

mobileDrawerCloseBtn?.addEventListener("click", () => {
  setMobileDrawerOpen(false, { restoreFocus: true });
});

sidebarBackdrop?.addEventListener("click", () => {
  setMobileDrawerOpen(false);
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
  if (mobileDrawerOpen) {
    setMobileDrawerOpen(false);
  }
  void createNewDocument();
});

sidebarRecentList?.addEventListener("click", (event) => {
  const target = event.target instanceof Element ? event.target : null;
  const item = target?.closest("[data-doc-id]");
  const docId = item?.dataset?.docId;
  if (!docId) return;
  if (mobileDrawerOpen) {
    setMobileDrawerOpen(false);
  }
  void openDocumentById(docId);
});

homeNewDocBtn.addEventListener("click", () => {
  void createNewDocument();
});

homeEmptyNewDocBtn?.addEventListener("click", () => {
  void createNewDocument();
});

docsNewDocBtn.addEventListener("click", () => {
  void createNewDocument();
});

docsEmptyNewDocBtn?.addEventListener("click", () => {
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
  if (event.key === "Tab") {
    if (!renameModal.hidden) {
      trapModalTabKey(renameModal, event);
      return;
    }
    if (!deleteModal.hidden) {
      trapModalTabKey(deleteModal, event);
      return;
    }
  }

  const modalBlocked = !renameModal.hidden || !deleteModal.hidden;
  if (!modalBlocked) {
    const shortcut = matchGlobalShortcut(event, IS_MAC);
    if (shortcut === "open-command-palette") {
      event.preventDefault();
      if (commandPaletteModal.hidden) {
        openCommandPalette();
      } else {
        closeCommandPalette({ restoreFocus: true });
      }
      return;
    }
    if (shortcut === "toggle-sidebar") {
      event.preventDefault();
      if (!commandPaletteModal.hidden) {
        closeCommandPalette({ restoreFocus: true });
      }
      toggleSidebar();
      return;
    }
  }

  if (event.key === "Escape") {
    if (!renameModal.hidden) {
      closeRenameDialog();
    } else if (!deleteModal.hidden) {
      closeDeleteDialog();
    } else if (!commandPaletteModal.hidden) {
      event.preventDefault();
      closeCommandPalette({ restoreFocus: true });
    } else if (diagnosticsPopoverOpen) {
      setDiagnosticsPopoverOpen(false, { restoreFocus: true });
    } else if (mobileDrawerOpen) {
      setMobileDrawerOpen(false, { restoreFocus: true });
    }
  }
});

commandPaletteModal.addEventListener("click", (event) => {
  if (event.target === commandPaletteModal) {
    closeCommandPalette({ restoreFocus: true });
  }
});

commandPaletteInput.addEventListener("input", () => {
  paletteSelectedIndex = 0;
  renderCommandPalette();
});

commandPaletteInput.addEventListener("keydown", (event) => {
  if (event.isComposing) return;
  if (event.key === "ArrowDown") {
    event.preventDefault();
    paletteSelectedIndex = stepSelectedIndex(
      paletteSelectedIndex,
      1,
      paletteFilteredCommands.length
    );
    syncCommandPaletteSelection({ scrollIntoView: true });
  } else if (event.key === "ArrowUp") {
    event.preventDefault();
    paletteSelectedIndex = stepSelectedIndex(
      paletteSelectedIndex,
      -1,
      paletteFilteredCommands.length
    );
    syncCommandPaletteSelection({ scrollIntoView: true });
  } else if (event.key === "Enter") {
    const selected = paletteFilteredCommands[paletteSelectedIndex];
    if (selected) {
      event.preventDefault();
      selected.run();
    }
  }
});

diagnosticsToggleBtn.addEventListener("click", (event) => {
  event.stopPropagation();
  setDiagnosticsPopoverOpen(!diagnosticsPopoverOpen);
});

diagnosticsCloseBtn.addEventListener("click", () => {
  setDiagnosticsPopoverOpen(false, { restoreFocus: true });
});

document.addEventListener("click", (event) => {
  if (!diagnosticsPopoverOpen) return;
  if (diagnosticsPopover.contains(event.target) || diagnosticsToggleBtn.contains(event.target)) {
    return;
  }
  setDiagnosticsPopoverOpen(false);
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
    updateDiagnostics();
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
  if (mobileDrawerOpen && !isMobileViewport()) {
    setMobileDrawerOpen(false);
  }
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
