/**
 * WEAVER — Session Diagnostics Popover Controller
 *
 * Displays live replica metrics (Site ID, Lamport counter, sent/received
 * operation counts, and pending CRDT dependency counts) and manages popover
 * open/close/outside-click interactions.
 */

function formatPendingDependencies(pending) {
  if (!pending) return "0";
  const operations = pending.operations ?? 0;
  const deletions = pending.deletions ?? 0;
  const total = operations + deletions;
  if (total === 0) return "0";
  return `${total} (${operations} ins, ${deletions} del)`;
}

/**
 * @param {{
 *   elements: {
 *     toggleBtn: HTMLElement,
 *     popover: HTMLElement,
 *     closeBtn: HTMLElement,
 *     siteIdValue: HTMLElement,
 *     counterValue: HTMLElement,
 *     opsSentValue: HTMLElement,
 *     opsReceivedValue: HTMLElement,
 *     pendingDepsValue: HTMLElement
 *   },
 *   getSession: () => { replica: any, activeDoc: any }
 * }} options
 */
export function createDiagnosticsController({ elements, getSession }) {
  const {
    toggleBtn,
    popover,
    closeBtn,
    siteIdValue,
    counterValue,
    opsSentValue,
    opsReceivedValue,
    pendingDepsValue
  } = elements;

  let popoverOpen = false;

  function update() {
    const { replica, activeDoc } = getSession();
    if (!replica || !activeDoc) {
      siteIdValue.textContent = "—";
      counterValue.textContent = "0";
      opsSentValue.textContent = "0";
      opsReceivedValue.textContent = "0";
      pendingDepsValue.textContent = "0";
      return;
    }

    const stats = replica.getExchangeStats();
    const pending = replica.getPendingCount();
    siteIdValue.textContent = replica.getSiteId();
    counterValue.textContent = String(replica.getCounter());
    opsSentValue.textContent = String(stats.sent);
    opsReceivedValue.textContent = String(stats.received);
    pendingDepsValue.textContent = formatPendingDependencies(pending);
  }

  function setOpen(open, { restoreFocus = false } = {}) {
    popoverOpen = open;
    popover.hidden = !open;
    toggleBtn.setAttribute("aria-expanded", String(open));
    if (open) {
      update();
    } else if (restoreFocus) {
      toggleBtn.focus();
    }
  }

  function isOpen() {
    return popoverOpen;
  }

  toggleBtn.addEventListener("click", (event) => {
    event.stopPropagation();
    setOpen(!popoverOpen);
  });

  closeBtn.addEventListener("click", () => {
    setOpen(false, { restoreFocus: true });
  });

  document.addEventListener("click", (event) => {
    if (!popoverOpen) return;
    if (popover.contains(event.target) || toggleBtn.contains(event.target)) {
      return;
    }
    setOpen(false);
  });

  return {
    update,
    setOpen,
    isOpen
  };
}
