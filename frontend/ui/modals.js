/**
 * WEAVER — Modals, Command Palette & Global Keyboard Shortcuts
 *
 * Manages the Rename modal, Delete confirmation modal, Command Palette modal,
 * modal focus trapping/restoration, and the global keyboard shortcut & Escape
 * handler priority stack.
 */

import { DEFAULT_DOCUMENT_TITLE } from "../document-store.js";
import { validateExplicitRename } from "../workspace.js";
import {
  isMacPlatform,
  formatShortcutHint,
  matchGlobalShortcut,
  filterCommands,
  stepSelectedIndex
} from "../command-palette.js";
import { refreshIcons } from "./icons.js";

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

/**
 * @param {{
 *   elements: {
 *     renameModal: HTMLElement,
 *     renameModalForm: HTMLFormElement,
 *     renameModalInput: HTMLInputElement,
 *     renameModalError: HTMLElement,
 *     renameModalCancelBtn: HTMLElement,
 *     renameModalSaveBtn: HTMLButtonElement,
 *     deleteModal: HTMLElement,
 *     deleteModalDesc: HTMLElement,
 *     deleteModalError: HTMLElement,
 *     deleteModalCancelBtn: HTMLElement,
 *     deleteModalConfirmBtn: HTMLButtonElement,
 *     commandPaletteModal: HTMLElement,
 *     commandPaletteInput: HTMLInputElement,
 *     commandPaletteList: HTMLElement,
 *     commandPaletteEmpty: HTMLElement,
 *     commandPaletteShortcutHint: HTMLElement | null
 *   },
 *   documentStore: any,
 *   getDocs: () => any[],
 *   getActiveDoc: () => any,
 *   getIsMutating: () => boolean,
 *   setIsMutating: (next: boolean) => void,
 *   getCurrentView: () => string,
 *   isSidebarCollapsed: () => boolean,
 *   isMobileDrawerOpen: () => boolean,
 *   onCloseMobileDrawer: (opts?: { restoreFocus?: boolean }) => void,
 *   onToggleSidebar: () => void,
 *   isDiagnosticsOpen: () => boolean,
 *   onCloseDiagnostics: (opts?: { restoreFocus?: boolean }) => void,
 *   onNavigate: (view: string) => void,
 *   onFocusDocsSearch: () => void,
 *   onCreateNewDocument: () => void,
 *   onDocumentRenamed: (updatedDoc: any) => void,
 *   ensureStartupRecovery: () => Promise<any>,
 *   disposeActiveSessionWithoutSaving: () => Promise<void>,
 *   clearRecoveryForDoc: (docId: string) => void,
 *   syncUnloadProtection: () => void,
 *   refreshWorkspaceLists: () => Promise<void>
 * }} options
 */
export function createModalsController({
  elements,
  documentStore,
  getDocs,
  getActiveDoc,
  getIsMutating,
  setIsMutating,
  getCurrentView,
  isSidebarCollapsed,
  isMobileDrawerOpen,
  onCloseMobileDrawer,
  onToggleSidebar,
  isDiagnosticsOpen,
  onCloseDiagnostics,
  onNavigate,
  onFocusDocsSearch,
  onCreateNewDocument,
  onDocumentRenamed,
  ensureStartupRecovery,
  disposeActiveSessionWithoutSaving,
  clearRecoveryForDoc,
  syncUnloadProtection,
  refreshWorkspaceLists
}) {
  const {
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
  } = elements;

  const isMac = isMacPlatform();
  if (commandPaletteShortcutHint) {
    commandPaletteShortcutHint.textContent = formatShortcutHint("K", isMac);
  }

  let pendingRenameDocId = null;
  let pendingDeleteDoc = null;
  let renameModalPreviousFocus = null;
  let deleteModalPreviousFocus = null;
  let paletteSelectedIndex = 0;
  let paletteFilteredCommands = [];
  let palettePreviousFocus = null;

  function findDoc(docId) {
    const activeDoc = getActiveDoc();
    return getDocs().find((d) => d.id === docId) || (activeDoc?.id === docId ? activeDoc : null);
  }

  function getPaletteCommands() {
    return [
      {
        id: "new-document",
        label: "New document",
        icon: "file-plus",
        keywords: ["create", "blank", "write", "doc", "new"],
        run: () => {
          if (isMobileDrawerOpen()) {
            onCloseMobileDrawer();
          }
          closeCommandPalette({ restoreFocus: false });
          onCreateNewDocument();
        }
      },
      {
        id: "go-recent",
        label: "Go to Recent",
        icon: "clock",
        keywords: ["home", "recent", "workspace", "cards"],
        run: () => {
          closeCommandPalette({ restoreFocus: false });
          onNavigate("home");
        }
      },
      {
        id: "go-documents",
        label: "Go to Documents",
        icon: "files",
        keywords: ["library", "all", "list", "files", "documents"],
        run: () => {
          closeCommandPalette({ restoreFocus: false });
          onNavigate("documents");
        }
      },
      {
        id: "search-documents",
        label: "Search documents",
        icon: "search",
        keywords: ["find", "filter", "library", "search"],
        run: () => {
          closeCommandPalette({ restoreFocus: false });
          onNavigate("documents");
          onFocusDocsSearch();
        }
      },
      {
        id: "toggle-sidebar",
        label: "Toggle sidebar",
        icon: isSidebarCollapsed() ? "panel-left-open" : "panel-left-close",
        shortcut: formatShortcutHint("\\", isMac),
        keywords: ["collapse", "expand", "menu", "drawer", "navigation", "sidebar"],
        run: () => {
          closeCommandPalette({ restoreFocus: true });
          onToggleSidebar();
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

    refreshIcons();
    syncCommandPaletteSelection();
  }

  function openCommandPalette() {
    if (!renameModal.hidden || !deleteModal.hidden) {
      return;
    }
    if (isDiagnosticsOpen()) {
      onCloseDiagnostics();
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

  function closeCommandPalette({ restoreFocus = true } = {}) {
    if (commandPaletteModal.hidden) return;
    commandPaletteModal.hidden = true;
    const target = palettePreviousFocus;
    palettePreviousFocus = null;
    if (restoreFocus) {
      restoreFocusIfVisible(target);
    }
  }

  function openRenameDialog(docId) {
    const doc = findDoc(docId);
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
    if (!pendingRenameDocId || getIsMutating()) return;
    const targetDocId = pendingRenameDocId;
    const validated = validateExplicitRename(renameModalInput.value);
    if (!validated.ok) {
      renameModalError.textContent = validated.error;
      renameModalInput.focus();
      return;
    }

    setIsMutating(true);
    renameModalSaveBtn.disabled = true;
    try {
      const updated = await documentStore.updateMetadata(targetDocId, {
        title: validated.title
      });
      onDocumentRenamed(updated);
      closeRenameDialog();
      await refreshWorkspaceLists();
    } catch (err) {
      renameModalError.textContent = `Rename failed: ${err.message}`;
    } finally {
      setIsMutating(false);
      renameModalSaveBtn.disabled = false;
    }
  }

  function openDeleteDialog(docId) {
    const doc = findDoc(docId);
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
    if (!pendingDeleteDoc || getIsMutating()) return;
    const targetId = pendingDeleteDoc.id;

    setIsMutating(true);
    deleteModalConfirmBtn.disabled = true;
    try {
      await ensureStartupRecovery();
      const activeDoc = getActiveDoc();
      if (activeDoc && activeDoc.id === targetId) {
        await disposeActiveSessionWithoutSaving();
      }
      await documentStore.deleteDocument(targetId);
      clearRecoveryForDoc(targetId);
      syncUnloadProtection();
      closeDeleteDialog();
      await refreshWorkspaceLists();
      if (getCurrentView() === "editor" && !getActiveDoc()) {
        onNavigate("home");
      }
    } catch (err) {
      deleteModalError.textContent = `Delete failed: ${err.message}`;
    } finally {
      setIsMutating(false);
      deleteModalConfirmBtn.disabled = false;
    }
  }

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
      const shortcut = matchGlobalShortcut(event, isMac);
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
        onToggleSidebar();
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
      } else if (isDiagnosticsOpen()) {
        onCloseDiagnostics({ restoreFocus: true });
      } else if (isMobileDrawerOpen()) {
        onCloseMobileDrawer({ restoreFocus: true });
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

  return {
    openRenameDialog,
    closeRenameDialog,
    openDeleteDialog,
    closeDeleteDialog,
    openCommandPalette,
    closeCommandPalette
  };
}
