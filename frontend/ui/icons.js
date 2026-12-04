/**
 * WEAVER — Frontend Icon Registry Helpers
 *
 * Centralizes Lucide icon imports and DOM placeholder creation so UI modules
 * can refresh dynamically rendered icon nodes without duplicating icon maps.
 */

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

export const APP_ICONS = {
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

/**
 * Replaces `<i data-lucide="...">` placeholders inside the document with SVGs.
 */
export function refreshIcons() {
  createIcons({ icons: APP_ICONS });
}

/**
 * Creates an accessible `<i data-lucide="...">` placeholder element.
 * @param {string} iconName
 * @param {string} className
 * @returns {HTMLElement}
 */
export function createLucidePlaceholder(iconName, className) {
  const el = document.createElement("i");
  el.setAttribute("data-lucide", iconName);
  el.className = className;
  el.setAttribute("aria-hidden", "true");
  return el;
}
