/**
 * WEAVER — Application Shell & Navigation Controller
 *
 * Manages view switching (`home`, `documents`, `editor`), desktop sidebar
 * collapse state, mobile navigation drawer, sidebar recently-edited list,
 * and viewport resize handling.
 */

import { DEFAULT_DOCUMENT_TITLE } from "../document-store.js";
import { DEFAULT_RECENT_LIMIT, getRecentDocuments } from "../workspace.js";
import { createLucidePlaceholder, refreshIcons } from "./icons.js";

/**
 * @param {{
 *   elements: {
 *     sidebar: HTMLElement,
 *     sidebarBackdrop: HTMLElement | null,
 *     sidebarToggleBtn: HTMLElement,
 *     sidebarToggleLabel: HTMLElement | null,
 *     mobileMenuBtn: HTMLElement | null,
 *     mobileDrawerCloseBtn: HTMLElement | null,
 *     navHomeBrandBtn: HTMLElement,
 *     navHomeBtn: HTMLElement,
 *     navDocumentsBtn: HTMLElement,
 *     sidebarNewDocBtn: HTMLElement,
 *     sidebarSearchBtn: HTMLElement,
 *     sidebarRecentList: HTMLElement | null,
 *     sidebarRecentEmpty: HTMLElement | null,
 *     homeViewAllBtn: HTMLElement,
 *     homeView: HTMLElement,
 *     documentsView: HTMLElement,
 *     editorView: HTMLElement,
 *     docsSearchInput: HTMLInputElement
 *   },
 *   getDocs: () => any[],
 *   getActiveDoc: () => any,
 *   isDiagnosticsOpen: () => boolean,
 *   onCloseDiagnostics: () => void,
 *   onWorkspaceViewEntered: () => void,
 *   onCreateNewDocument: () => void,
 *   onOpenDocument: (docId: string) => void,
 *   onResizeEditor: () => void
 * }} options
 */
export function createShellController({
  elements,
  getDocs,
  getActiveDoc,
  isDiagnosticsOpen,
  onCloseDiagnostics,
  onWorkspaceViewEntered,
  onCreateNewDocument,
  onOpenDocument,
  onResizeEditor
}) {
  const {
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
  } = elements;

  let currentView = "home";
  let sidebarCollapsed = false;
  let mobileDrawerOpen = false;

  function isMobileViewport() {
    return window.innerWidth <= 768;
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

    const activeDoc = getActiveDoc();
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
    refreshIcons();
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
    renderSidebarRecentDocuments(getDocs());

    if (mobileDrawerOpen) {
      setMobileDrawerOpen(false);
    }

    if (view !== "editor" && isDiagnosticsOpen()) {
      onCloseDiagnostics();
    }

    if (view === "home" || view === "documents") {
      onWorkspaceViewEntered();
    }
  }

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
    onCreateNewDocument();
  });

  sidebarRecentList?.addEventListener("click", (event) => {
    const target = event.target instanceof Element ? event.target : null;
    const item = target?.closest("[data-doc-id]");
    const docId = item?.dataset?.docId;
    if (!docId) return;
    if (mobileDrawerOpen) {
      setMobileDrawerOpen(false);
    }
    onOpenDocument(docId);
  });

  window.addEventListener("resize", () => {
    if (mobileDrawerOpen && !isMobileViewport()) {
      setMobileDrawerOpen(false);
    }
    if (currentView === "editor") {
      onResizeEditor();
    }
  });

  return {
    navigateTo,
    toggleSidebar,
    setMobileDrawerOpen,
    renderSidebarRecentDocuments,
    getCurrentView: () => currentView,
    isSidebarCollapsed: () => sidebarCollapsed,
    isMobileDrawerOpen: () => mobileDrawerOpen
  };
}
