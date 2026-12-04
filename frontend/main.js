import { refreshIcons } from "./ui/icons.js";
import { createDiagnosticsController } from "./ui/diagnostics.js";
import { createShellController } from "./ui/shell.js";
import { createModalsController } from "./ui/modals.js";
import { createWorkspaceUiController } from "./ui/workspace-ui.js";
import { createCollaborationUiController } from "./ui/collaboration-ui.js";
import { createDocumentSessionController } from "./core/document-session.js";
import { createDocumentStore } from "./document-store.js";
import { createRecoveryBuffer } from "./recovery-buffer.js";

// Initialize static Lucide icons
refreshIcons();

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

// Persistence Repository & Synchronous Unload Recovery Buffer
const recoveryBuffer = createRecoveryBuffer();
const documentStore = createDocumentStore({
  onWriteStateChange: () => {
    documentSession.syncUnloadProtection();
  }
});

// Shared Workspace Rename/Duplicate/Delete Mutex
let isMutatingAction = false;

const diagnostics = createDiagnosticsController({
  elements: {
    toggleBtn: diagnosticsToggleBtn,
    popover: diagnosticsPopover,
    closeBtn: diagnosticsCloseBtn,
    siteIdValue: diagSiteId,
    counterValue: diagCounter,
    opsSentValue: diagOpsSent,
    opsReceivedValue: diagOpsReceived,
    pendingDepsValue: diagPendingDeps
  },
  getSession: () => ({
    replica: documentSession.getReplica(),
    activeDoc: documentSession.getActiveDoc()
  })
});

const shell = createShellController({
  elements: {
    sidebar,
    sidebarBackdrop,
    sidebarToggleBtn,
    sidebarToggleLabel,
    mobileMenuBtn,
    mobileDrawerCloseBtn,
    navHomeBrandBtn,
    navHomeBtn,
    navDocumentsBtn,
    sidebarNewDocBtn,
    sidebarSearchBtn,
    sidebarRecentList,
    sidebarRecentEmpty,
    homeViewAllBtn,
    homeView,
    documentsView,
    editorView,
    docsSearchInput
  },
  getDocs: () => workspaceUi.getCachedDocuments(),
  getActiveDoc: () => documentSession.getActiveDoc(),
  isDiagnosticsOpen: () => diagnostics.isOpen(),
  onCloseDiagnostics: () => diagnostics.setOpen(false),
  onWorkspaceViewEntered: () => {
    void documentSession.enterWorkspaceView();
  },
  onCreateNewDocument: () => {
    void documentSession.createNewDocument();
  },
  onOpenDocument: (docId) => {
    void documentSession.openDocumentById(docId);
  },
  onResizeEditor: () => {
    documentSession.resizeEditorTextarea();
  }
});

const modals = createModalsController({
  elements: {
    renameModal,
    renameModalForm,
    renameModalInput,
    renameModalError,
    renameModalCancelBtn,
    renameModalSaveBtn,
    deleteModal,
    deleteModalDesc,
    deleteModalError,
    deleteModalCancelBtn,
    deleteModalConfirmBtn,
    commandPaletteModal,
    commandPaletteInput,
    commandPaletteList,
    commandPaletteEmpty,
    commandPaletteShortcutHint
  },
  documentStore,
  getDocs: () => workspaceUi.getCachedDocuments(),
  getActiveDoc: () => documentSession.getActiveDoc(),
  getIsMutating: () => isMutatingAction,
  setIsMutating: (next) => {
    isMutatingAction = next;
  },
  getCurrentView: () => shell.getCurrentView(),
  isSidebarCollapsed: () => shell.isSidebarCollapsed(),
  isMobileDrawerOpen: () => shell.isMobileDrawerOpen(),
  onCloseMobileDrawer: (opts) => shell.setMobileDrawerOpen(false, opts),
  onToggleSidebar: () => shell.toggleSidebar(),
  isDiagnosticsOpen: () => diagnostics.isOpen(),
  onCloseDiagnostics: (opts) => diagnostics.setOpen(false, opts),
  onNavigate: (view) => shell.navigateTo(view),
  onFocusDocsSearch: () => docsSearchInput.focus(),
  onCreateNewDocument: () => {
    void documentSession.createNewDocument();
  },
  onDocumentRenamed: (updated) => {
    documentSession.applyRenamedDocument(updated);
  },
  ensureStartupRecovery: () => documentSession.ensureStartupRecovery(),
  disposeActiveSessionWithoutSaving: () => documentSession.disposeActiveSessionWithoutSaving(),
  clearRecoveryForDoc: (docId) => documentSession.clearRecoveryStateForDoc(docId),
  syncUnloadProtection: () => documentSession.syncUnloadProtection(),
  refreshWorkspaceLists: () => workspaceUi.refreshWorkspaceLists()
});

const workspaceUi = createWorkspaceUiController({
  elements: {
    homeNewDocBtn,
    homeEmptyNewDocBtn,
    homeErrorBanner,
    homeLoadingState,
    homeEmptyState,
    homeDocList,
    homeViewAllBtn,
    docsNewDocBtn,
    docsEmptyNewDocBtn,
    docsSearchInput,
    docsClearSearchBtn,
    docsSortSelect,
    docsErrorBanner,
    docsEmptyState,
    docsNoResultsState,
    docsResetSearchBtn,
    docsTableShell,
    docsLibraryList
  },
  documentStore,
  recoveryBuffer,
  getUnresolvedError: () => documentSession.getUnresolvedStorageError(),
  getActiveDoc: () => documentSession.getActiveDoc(),
  getActiveAutosave: () => documentSession.getActiveAutosave(),
  getIsMutating: () => isMutatingAction,
  setIsMutating: (next) => {
    isMutatingAction = next;
  },
  ensureStartupRecovery: () => documentSession.ensureStartupRecovery(),
  onCreateNewDocument: () => {
    void documentSession.createNewDocument();
  },
  onOpenDocument: (docId) => {
    void documentSession.openDocumentById(docId);
  },
  onOpenRenameDialog: (docId) => modals.openRenameDialog(docId),
  onOpenDeleteDialog: (docId) => modals.openDeleteDialog(docId),
  onRenderSidebarRecentDocuments: (docs) => shell.renderSidebarRecentDocuments(docs),
  onRenderInviteBanner: (docs) => collaborationUi.renderInviteBanner(docs)
});

const collaborationUi = createCollaborationUiController({
  elements: {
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
  },
  documentStore,
  getActiveDoc: () => documentSession.getActiveDoc(),
  getActiveSessionToken: () => documentSession.getActiveSessionToken(),
  getReplica: () => documentSession.getReplica(),
  setReplica: (nextReplica) => documentSession.setReplica(nextReplica),
  getIsCreatingOrJoining: () => documentSession.getIsCreatingOrJoining(),
  getCurrentView: () => shell.getCurrentView(),
  getFocusEditorWhenReady: () => documentSession.getFocusEditorWhenReady(),
  clearFocusEditorWhenReady: () => documentSession.clearFocusEditorWhenReady(),
  onSyncUiFromReplica: (opts) => documentSession.syncUiFromReplica(opts),
  onDiagnosticsUpdate: () => diagnostics.update(),
  onWorkspaceError: (msg) => workspaceUi.setWorkspaceError(msg),
  onOpenDocument: (docId) => {
    void documentSession.openDocumentById(docId);
  },
  onCreateAndOpenRoomDocument: (roomId) => {
    void documentSession.createAndOpenRoomDocument(roomId);
  }
});

const documentSession = createDocumentSessionController({
  elements: {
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
  },
  documentStore,
  recoveryBuffer,
  getCurrentView: () => shell.getCurrentView(),
  onNavigate: (view) => shell.navigateTo(view),
  onDiagnosticsSetOpen: (open) => diagnostics.setOpen(open),
  onDiagnosticsUpdate: () => diagnostics.update(),
  onWorkspaceError: (msg) => workspaceUi.setWorkspaceError(msg),
  onRefreshWorkspaceLists: (opts) => workspaceUi.refreshWorkspaceLists(opts),
  collaboration: collaborationUi
});

// Initialize on Home workspace and load persisted documents
shell.navigateTo("home");
