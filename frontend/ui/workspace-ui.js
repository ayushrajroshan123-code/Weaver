import { refreshIcons, createLucidePlaceholder } from "./icons.js";
import { DEFAULT_DOCUMENT_TITLE } from "../document-store.js";
import {
  DEFAULT_SORT_MODE,
  DEFAULT_RECENT_LIMIT,
  filterDocumentsByTitle,
  sortDocuments,
  getRecentDocuments,
  assignDocumentCardColors
} from "../workspace.js";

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

export function createWorkspaceUiController({
  elements,
  documentStore,
  recoveryBuffer = null,
  getUnresolvedError = null,
  getActiveDoc,
  getActiveAutosave,
  getIsMutating,
  setIsMutating,
  ensureStartupRecovery,
  onCreateNewDocument,
  onOpenDocument,
  onOpenRenameDialog,
  onOpenDeleteDialog,
  onRenderSidebarRecentDocuments,
  onRenderInviteBanner
}) {
  const {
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
  } = elements;

  let librarySearchQuery = "";
  let librarySortMode = DEFAULT_SORT_MODE;
  let cachedDocuments = [];
  let hasLoadedWorkspaceOnce = false;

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

  function createDocumentItemElement(doc) {
    const activeDoc = getActiveDoc();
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
    refreshIcons();
  }

  function createHomeDocumentCardElement(doc, cardColor = "blue") {
    const activeDoc = getActiveDoc();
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
    refreshIcons();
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

  async function refreshWorkspaceLists({ preserveError = false, unresolvedError = "" } = {}) {
    if (!hasLoadedWorkspaceOnce && homeLoadingState) {
      homeLoadingState.hidden = false;
      homeDocList.hidden = true;
      homeEmptyState.hidden = true;
    }
    try {
      const recovery = await ensureStartupRecovery();
      let docs = [];
      let corruptRecords = [];
      if (typeof documentStore.listDocumentsSafe === "function") {
        const safeResult = await documentStore.listDocumentsSafe();
        docs = Array.isArray(safeResult?.documents) ? safeResult.documents : [];
        corruptRecords = Array.isArray(safeResult?.corruptRecords) ? safeResult.corruptRecords : [];
      } else {
        docs = await documentStore.listDocuments();
      }
      hasLoadedWorkspaceOnce = true;
      cachedDocuments = docs;
      const liveStatus =
        typeof recoveryBuffer?.listAllWithStatus === "function"
          ? recoveryBuffer.listAllWithStatus()
          : null;
      const liveCorruptCount = liveStatus ? liveStatus.corruptEntries.length : recovery?.corruptEntries?.length ?? 0;
      const hasPendingOrCorruptRecovery = Boolean(
        liveCorruptCount > 0 ||
          (recovery?.corruptStoreDocIds?.length ?? 0) > 0 ||
          (recovery?.failedIds?.length ?? 0) > 0
      );
      const effectiveUnresolvedError =
        unresolvedError || (typeof getUnresolvedError === "function" ? getUnresolvedError() : "");

      if (corruptRecords.length > 0 && effectiveUnresolvedError) {
        setWorkspaceError(
          `${effectiveUnresolvedError} Also skipped ${corruptRecords.length} corrupted local document record(s). Existing healthy documents remain available.`
        );
      } else if (corruptRecords.length > 0) {
        setWorkspaceError(
          `Skipped ${corruptRecords.length} corrupted local document record(s). Existing healthy documents remain available.`
        );
      } else if (effectiveUnresolvedError) {
        setWorkspaceError(effectiveUnresolvedError);
      } else if (!preserveError && hasPendingOrCorruptRecovery) {
        setWorkspaceError(
          "Some unsaved or corrupted recovery data from an earlier session could not be restored automatically and has been preserved safely."
        );
      } else if (!preserveError) {
        setWorkspaceError("");
      }
      onRenderSidebarRecentDocuments(docs);
      renderHomeRecentDocuments(docs);
      renderDocumentsLibrary(docs);
      onRenderInviteBanner(docs);
    } catch (err) {
      hasLoadedWorkspaceOnce = true;
      cachedDocuments = [];
      setWorkspaceError(`Unable to load saved documents: ${err.message}`);
      onRenderSidebarRecentDocuments([]);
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
      onRenderInviteBanner([]);
    }
  }

  async function handleDuplicateDocument(docId) {
    if (!docId || getIsMutating()) return;
    setIsMutating(true);
    try {
      setWorkspaceError("");
      await ensureStartupRecovery();
      const activeDoc = getActiveDoc();
      const activeAutosave = getActiveAutosave();
      if (activeDoc && activeDoc.id === docId && activeAutosave && activeAutosave.hasPendingChanges()) {
        await activeAutosave.flush();
      }
      await documentStore.duplicateDocument(docId);
      await refreshWorkspaceLists();
    } catch (err) {
      setWorkspaceError(`Could not duplicate document: ${err.message}`);
    } finally {
      setIsMutating(false);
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
      onOpenDocument(docId);
    } else if (action === "rename") {
      onOpenRenameDialog(docId);
    } else if (action === "duplicate") {
      void handleDuplicateDocument(docId);
    } else if (action === "delete") {
      onOpenDeleteDialog(docId);
    }
  }

  homeNewDocBtn.addEventListener("click", () => {
    onCreateNewDocument();
  });

  homeEmptyNewDocBtn?.addEventListener("click", () => {
    onCreateNewDocument();
  });

  docsNewDocBtn.addEventListener("click", () => {
    onCreateNewDocument();
  });

  docsEmptyNewDocBtn?.addEventListener("click", () => {
    onCreateNewDocument();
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

  homeDocList.addEventListener("click", handleDocumentListClick);
  docsLibraryList.addEventListener("click", handleDocumentListClick);

  return {
    getCachedDocuments: () => cachedDocuments,
    setWorkspaceError,
    refreshWorkspaceLists
  };
}
