import type {
  ConnectorActionResult,
  ConnectorDirection,
  ConnectorSnapshot,
  IncomingFilterState,
  RouteStatusView,
  UiActionButton,
  UiBlock,
  UiFormField,
} from "@mnevie/connector-core/ui";
import type {
  AppUiState,
  ConnectorSlotState,
  DesktopNavView,
  DestinationCatalogItem,
  MessagingConnectorBridge,
} from "./ipc-types.js";

declare global {
  interface Window {
    messagingConnector: MessagingConnectorBridge;
  }
}

const SAFE_QR_DATA_URL_REGEX =
  /^data:image\/(?:png|jpeg|webp|svg\+xml);base64,[A-Za-z0-9+/=]+$/i;

const bridge = window.messagingConnector;

let currentState: AppUiState | null = null;
let activeView: DesktopNavView = { kind: "overview" };
let lastRenderedViewKey: string | null = null;
const filterSearchByConnector = new Map<string, string>();
const formDrafts = new Map<string, Record<string, string | number | boolean>>();
const actionFeedbackByConnector = new Map<
  string,
  { tone: "ok" | "error"; message: string }
>();

interface PendingConfirmation {
  key: string;
  direction: ConnectorDirection;
  connectorId: string;
  action: UiActionButton;
}

let pendingConfirm: PendingConfirmation | null = null;
let selectedDiagScope = "all";
let lastDiagFilePath = "";
let lastDiagJson = "";
let uiTransientError: string | null = null;
let destinationCatalog: readonly DestinationCatalogItem[] | null = null;
let destinationCatalogLoading = false;
let destinationCatalogError: string | null = null;
let selectedCatalogDestinationId: string | null = null;
let addDestinationSubmitting = false;
let addDestinationError: string | null = null;

function reportAsyncUiError(err: unknown): void {
  uiTransientError = err instanceof Error ? err.message : String(err);
  if (currentState) {
    render(currentState);
    return;
  }
  const globalErr = document.getElementById("global-error-banner");
  if (globalErr) {
    globalErr.textContent = uiTransientError;
    globalErr.classList.remove("hidden");
  }
}

function handleBridgeStateUpdate(nextState: AppUiState): void {
  uiTransientError = null;
  render(nextState);
}

interface FocusSnapshot {
  focusKey: string;
  selectionStart: number | null;
  selectionEnd: number | null;
}

function captureFocusSnapshot(): FocusSnapshot | null {
  const active = document.activeElement;
  if (!(active instanceof HTMLElement)) {
    return null;
  }
  const focusKey = active.dataset["focusKey"];
  if (!focusKey) {
    return null;
  }
  let selectionStart: number | null = null;
  let selectionEnd: number | null = null;
  if (active instanceof HTMLInputElement) {
    try {
      selectionStart = active.selectionStart;
      selectionEnd = active.selectionEnd;
    } catch {
      selectionStart = null;
      selectionEnd = null;
    }
  }
  return { focusKey, selectionStart, selectionEnd };
}

function restoreFocusSnapshot(snapshot: FocusSnapshot | null): void {
  if (!snapshot) {
    return;
  }
  const allKeyed = document.querySelectorAll<HTMLElement>("[data-focus-key]");
  for (const el of allKeyed) {
    if (el.dataset["focusKey"] === snapshot.focusKey) {
      el.focus({ preventScroll: true });
      if (
        el instanceof HTMLInputElement &&
        snapshot.selectionStart !== null &&
        snapshot.selectionEnd !== null
      ) {
        try {
          el.setSelectionRange(snapshot.selectionStart, snapshot.selectionEnd);
        } catch {
          // Ignore selection restoration for non-text input types.
        }
      }
      break;
    }
  }
}

interface ScrollSnapshot {
  windowX: number;
  windowY: number;
  containers: Array<{ selector: string; index: number; scrollTop: number; scrollLeft: number }>;
}

function getNavViewKey(view: DesktopNavView): string {
  switch (view.kind) {
    case "connector":
      return `connector:${view.direction}:${view.id}`;
    case "filters":
      return `filters:${view.id}`;
    default:
      return view.kind;
  }
}

function captureScrollSnapshot(viewHost: HTMLElement | null): ScrollSnapshot {
  const windowX = typeof window.scrollX === "number" ? window.scrollX : 0;
  const windowY = typeof window.scrollY === "number" ? window.scrollY : 0;
  const containers: ScrollSnapshot["containers"] = [];
  if (viewHost && typeof viewHost.querySelectorAll === "function") {
    for (const selector of [".chat-list", "pre"]) {
      const nodes = viewHost.querySelectorAll<HTMLElement>(selector);
      for (let index = 0; index < nodes.length; index += 1) {
        const node = nodes[index];
        if (!node) continue;
        if (node.scrollTop > 0 || node.scrollLeft > 0) {
          containers.push({
            selector,
            index,
            scrollTop: node.scrollTop,
            scrollLeft: node.scrollLeft,
          });
        }
      }
    }
  }
  return { windowX, windowY, containers };
}

function restoreScrollSnapshot(
  viewHost: HTMLElement | null,
  snapshot: ScrollSnapshot,
): void {
  if (viewHost && typeof viewHost.querySelectorAll === "function") {
    for (const entry of snapshot.containers) {
      const nodes = viewHost.querySelectorAll<HTMLElement>(entry.selector);
      const target = nodes[entry.index];
      if (target) {
        target.scrollTop = entry.scrollTop;
        target.scrollLeft = entry.scrollLeft;
      }
    }
  }
  if (typeof window.scrollTo === "function") {
    window.scrollTo(snapshot.windowX, snapshot.windowY);
  }
}

function isSameNavView(a: DesktopNavView, b: DesktopNavView): boolean {
  if (a.kind !== b.kind) {
    return false;
  }
  if (a.kind === "overview" && b.kind === "overview") {
    return true;
  }
  if (a.kind === "diagnostics" && b.kind === "diagnostics") {
    return true;
  }
  if (a.kind === "add-destination" && b.kind === "add-destination") {
    return true;
  }
  if (a.kind === "filters" && b.kind === "filters") {
    return a.id === b.id;
  }
  if (a.kind === "connector" && b.kind === "connector") {
    return a.direction === b.direction && a.id === b.id;
  }
  return false;
}

function navigateTo(view: DesktopNavView): void {
  if (view.kind === "add-destination") {
    void openAddDestinationView();
    return;
  }
  activeView = view;
  pendingConfirm = null;
  uiTransientError = null;
  if (currentState) {
    render(currentState);
  }
}

async function openAddDestinationView(): Promise<void> {
  activeView = { kind: "add-destination" };
  pendingConfirm = null;
  uiTransientError = null;
  addDestinationError = null;
  destinationCatalogError = null;
  destinationCatalogLoading = true;
  if (currentState) {
    render(currentState);
  }

  try {
    const listCatalog = bridge.destinations?.listCatalog;
    const catalog = typeof listCatalog === "function" ? await listCatalog() : [];
    destinationCatalog = catalog;
    destinationCatalogLoading = false;
    const stillExists = catalog.some((item) => item.id === selectedCatalogDestinationId);
    if (!stillExists) {
      const preferred = catalog.find((item) => item.available) ?? catalog[0] ?? null;
      selectedCatalogDestinationId = preferred ? preferred.id : null;
    }
  } catch (err) {
    destinationCatalogLoading = false;
    destinationCatalogError = err instanceof Error ? err.message : String(err);
  }

  if (currentState) {
    render(currentState);
  }
}

function setTextById(id: string, value: string): void {
  const el = document.getElementById(id);
  if (el) {
    el.textContent = value;
  }
}

function createBadge(status: string, label: string): HTMLElement {
  const badge = document.createElement("span");
  badge.className = "badge";
  badge.setAttribute("data-status", status);
  badge.textContent = label;
  return badge;
}

function slotStatusText(slot: ConnectorSlotState): { status: string; label: string } {
  if (slot.snapshot) {
    return {
      status: slot.snapshot.status,
      label: slot.snapshot.statusLabel,
    };
  }
  if (!slot.enabled) {
    return { status: "disconnected", label: "Disabled" };
  }
  return { status: "unavailable", label: "Unavailable" };
}

function createActionButton(
  direction: ConnectorDirection,
  connectorId: string,
  action: UiActionButton,
  confirmContextKey: string,
): HTMLButtonElement {
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "btn";
  if (action.variant === "primary") {
    btn.classList.add("primary");
  } else if (action.variant === "danger") {
    btn.classList.add("danger");
  }
  btn.textContent = action.label;
  btn.disabled = Boolean(action.disabled);
  btn.dataset["focusKey"] = `action:${confirmContextKey}:${action.actionId}`;
  btn.addEventListener("click", () => {
    if (action.confirmPrompt) {
      pendingConfirm = {
        key: `${direction}:${connectorId}:${confirmContextKey}:${action.actionId}`,
        direction,
        connectorId,
        action,
      };
      if (currentState) {
        render(currentState);
      }
      return;
    }
    void executeConnectorAction(direction, connectorId, action.actionId, action.payload);
  });
  return btn;
}

async function executeConnectorAction(
  direction: ConnectorDirection,
  connectorId: string,
  actionId: string,
  payload?: Record<string, unknown>,
  clearDraftKey?: string,
): Promise<ConnectorActionResult> {
  const feedbackKey = `${direction}:${connectorId}`;
  try {
    const res = await bridge.invokeAction(direction, connectorId, actionId, payload);
    if (res.ok) {
      if (clearDraftKey) {
        formDrafts.delete(clearDraftKey);
      }
      actionFeedbackByConnector.delete(feedbackKey);
    } else {
      actionFeedbackByConnector.set(feedbackKey, {
        tone: "error",
        message: res.errorMessage ?? res.errorCode ?? "Action failed.",
      });
    }
    const nextState = await bridge.getState();
    render(nextState);
    return res;
  } catch (err) {
    actionFeedbackByConnector.set(feedbackKey, {
      tone: "error",
      message: err instanceof Error ? err.message : String(err),
    });
    if (currentState) {
      render(currentState);
    }
    return {
      ok: false,
      errorCode: "action_invoke_failed",
      errorMessage: err instanceof Error ? err.message : String(err),
    };
  }
}

function renderInlineConfirmationBanner(confirm: PendingConfirmation): HTMLElement {
  const banner = document.createElement("div");
  banner.className = "banner danger";
  banner.setAttribute("role", "alertdialog");
  banner.setAttribute("aria-label", "Confirm action");

  const title = document.createElement("div");
  title.className = "banner-title";
  title.textContent = `Confirm: ${confirm.action.label}`;

  const body = document.createElement("div");
  body.className = "banner-body";
  body.textContent = confirm.action.confirmPrompt ?? "Are you sure you want to continue?";

  const actions = document.createElement("div");
  actions.className = "banner-actions";

  const confirmBtn = document.createElement("button");
  confirmBtn.type = "button";
  confirmBtn.className = confirm.action.variant === "primary" ? "btn primary" : "btn danger";
  confirmBtn.textContent = confirm.action.label;
  confirmBtn.dataset["focusKey"] = `confirm-yes:${confirm.key}`;
  confirmBtn.addEventListener("click", () => {
    const target = confirm;
    pendingConfirm = null;
    void executeConnectorAction(
      target.direction,
      target.connectorId,
      target.action.actionId,
      target.action.payload,
    );
  });

  const cancelBtn = document.createElement("button");
  cancelBtn.type = "button";
  cancelBtn.className = "btn";
  cancelBtn.textContent = "Cancel";
  cancelBtn.dataset["focusKey"] = `confirm-no:${confirm.key}`;
  cancelBtn.addEventListener("click", () => {
    pendingConfirm = null;
    if (currentState) {
      render(currentState);
    }
  });

  actions.append(confirmBtn, cancelBtn);
  banner.append(title, body, actions);
  return banner;
}

function renderSidebar(state: AppUiState): void {
  setTextById("brand-title", state.appName);
  setTextById("sidebar-meta", `v${state.appVersion} · ${state.platform}`);

  const navList = document.getElementById("nav-list");
  if (!navList) {
    return;
  }

  const fragment = document.createDocumentFragment();

  const overviewBtn = document.createElement("button");
  overviewBtn.type = "button";
  overviewBtn.className = "nav-item";
  overviewBtn.dataset["focusKey"] = "nav:overview";
  if (isSameNavView(activeView, { kind: "overview" })) {
    overviewBtn.classList.add("active");
  }
  overviewBtn.textContent = "Overview";
  overviewBtn.addEventListener("click", () => navigateTo({ kind: "overview" }));
  fragment.appendChild(overviewBtn);

  const appendConnectorGroup = (
    heading: string,
    direction: ConnectorDirection,
    slots: readonly ConnectorSlotState[],
    alwaysShowHeading = false,
  ): void => {
    if (slots.length === 0 && !alwaysShowHeading) {
      return;
    }
    const label = document.createElement("div");
    label.className = "nav-section-label";
    label.textContent = heading;
    fragment.appendChild(label);

    for (const slot of slots) {
      const id = slot.manifest.id;
      const view: DesktopNavView = { kind: "connector", direction, id };
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "nav-item";
      btn.dataset["focusKey"] = `nav:${direction}:${id}`;
      if (isSameNavView(activeView, view)) {
        btn.classList.add("active");
      }

      const left = document.createElement("span");
      left.className = "nav-dot-wrap";
      const dot = document.createElement("span");
      dot.className = "dot";
      const st = slotStatusText(slot);
      dot.setAttribute("data-status", st.status);
      const nameSpan = document.createElement("span");
      nameSpan.className = "nav-label-text";
      nameSpan.textContent = slot.manifest.displayName;
      left.append(dot, nameSpan);
      btn.appendChild(left);

      if (!slot.available) {
        const pill = document.createElement("span");
        pill.className = "count-pill";
        pill.textContent = slot.enabled ? slot.manifest.platforms.join("/") : "off";
        btn.appendChild(pill);
      }

      btn.addEventListener("click", () => navigateTo(view));
      fragment.appendChild(btn);

      if (
        direction === "incoming" &&
        slot.available &&
        slot.manifest.capabilities.chatFilters === true
      ) {
        const filterView: DesktopNavView = { kind: "filters", id };
        const filterBtn = document.createElement("button");
        filterBtn.type = "button";
        filterBtn.className = "nav-item nav-sub";
        filterBtn.dataset["focusKey"] = `nav:filters:${id}`;
        if (isSameNavView(activeView, filterView)) {
          filterBtn.classList.add("active");
        }
        const fLabel = document.createElement("span");
        fLabel.textContent = "Filters";
        const pill = document.createElement("span");
        pill.className = "count-pill";
        pill.textContent = String(slot.filterState?.includedCount ?? 0);
        filterBtn.append(fLabel, pill);
        filterBtn.addEventListener("click", () => navigateTo(filterView));
        fragment.appendChild(filterBtn);
      }
    }
  };

  appendConnectorGroup("Incoming", "incoming", state.incoming);
  appendConnectorGroup("Outgoing", "outgoing", state.outgoing, true);

  const addDestBtn = document.createElement("button");
  addDestBtn.type = "button";
  addDestBtn.className = "nav-item nav-add-btn";
  addDestBtn.dataset["focusKey"] = "nav:add-destination";
  if (isSameNavView(activeView, { kind: "add-destination" })) {
    addDestBtn.classList.add("active");
  }
  addDestBtn.textContent = "+ Add destination";
  addDestBtn.addEventListener("click", () => {
    void openAddDestinationView();
  });
  fragment.appendChild(addDestBtn);

  const appLabel = document.createElement("div");
  appLabel.className = "nav-section-label";
  appLabel.textContent = "App";
  fragment.appendChild(appLabel);

  const diagBtn = document.createElement("button");
  diagBtn.type = "button";
  diagBtn.className = "nav-item";
  diagBtn.dataset["focusKey"] = "nav:diagnostics";
  if (isSameNavView(activeView, { kind: "diagnostics" })) {
    diagBtn.classList.add("active");
  }
  diagBtn.textContent = "Updates & Diagnostics";
  diagBtn.addEventListener("click", () => navigateTo({ kind: "diagnostics" }));
  fragment.appendChild(diagBtn);

  navList.replaceChildren(fragment);
}

function renderOverviewCard(
  direction: ConnectorDirection,
  slot: ConnectorSlotState,
): HTMLElement {
  const card = document.createElement("div");
  card.className = "card";

  const header = document.createElement("div");
  header.className = "card-header";
  const titleWrap = document.createElement("div");
  const h2 = document.createElement("h2");
  h2.textContent = slot.manifest.displayName;
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent = slot.manifest.subtitle;
  titleWrap.append(h2, sub);

  const st = slotStatusText(slot);
  header.append(titleWrap, createBadge(st.status, st.label));
  card.appendChild(header);

  if (!slot.available || !slot.snapshot) {
    const unavail = document.createElement("div");
    unavail.className = "sub";
    unavail.style.margin = "10px 0";
    unavail.textContent =
      slot.unavailableReason ?? "This connector is unavailable on this platform.";
    card.appendChild(unavail);
  } else {
    const ov = slot.snapshot.uiView.overviewCard;
    if (ov.metrics.length > 0) {
      const grid = document.createElement("div");
      grid.className = "grid";
      for (const item of ov.metrics) {
        const metric = document.createElement("div");
        metric.className = "metric";
        const lbl = document.createElement("div");
        lbl.className = "label";
        lbl.textContent = item.label;
        const val = document.createElement("div");
        val.className = "val";
        val.textContent = item.value;
        metric.append(lbl, val);
        grid.appendChild(metric);
      }
      card.appendChild(grid);
    }

    if (
      pendingConfirm &&
      pendingConfirm.direction === direction &&
      pendingConfirm.connectorId === slot.manifest.id &&
      pendingConfirm.key.startsWith(`${direction}:${slot.manifest.id}:overview:`)
    ) {
      card.appendChild(renderInlineConfirmationBanner(pendingConfirm));
    }

    const footerRow = document.createElement("div");
    footerRow.className = "row";
    footerRow.style.justifyContent = "space-between";

    const leftActions = document.createElement("div");
    leftActions.className = "row";
    if (ov.primaryAction) {
      leftActions.appendChild(
        createActionButton(direction, slot.manifest.id, ov.primaryAction, "overview"),
      );
    }
    if (ov.secondaryAction) {
      leftActions.appendChild(
        createActionButton(direction, slot.manifest.id, ov.secondaryAction, "overview"),
      );
    }

    const rightNav = document.createElement("div");
    rightNav.className = "row";
    if (direction === "incoming" && slot.manifest.capabilities.chatFilters === true) {
      const filtersBtn = document.createElement("button");
      filtersBtn.type = "button";
      filtersBtn.className = "btn";
      filtersBtn.textContent = "Filters";
      filtersBtn.dataset["focusKey"] = `ov-filters:${slot.manifest.id}`;
      filtersBtn.addEventListener("click", () =>
        navigateTo({ kind: "filters", id: slot.manifest.id }),
      );
      rightNav.appendChild(filtersBtn);
    }

    const configBtn = document.createElement("button");
    configBtn.type = "button";
    configBtn.className = "btn primary";
    configBtn.textContent = "Configure →";
    configBtn.dataset["focusKey"] = `ov-config:${direction}:${slot.manifest.id}`;
    configBtn.addEventListener("click", () =>
      navigateTo({ kind: "connector", direction, id: slot.manifest.id }),
    );
    rightNav.appendChild(configBtn);

    footerRow.append(leftActions, rightNav);
    card.appendChild(footerRow);
  }

  return card;
}

function getRouteStatusBadge(route: RouteStatusView): { status: string; label: string } {
  if (!route.enabled) {
    return { status: "paused", label: "Paused" };
  }
  if (route.lastError) {
    return { status: "error", label: "Degraded" };
  }
  return { status: "ok", label: "Active" };
}

function formatShortRouteTimestamp(iso: string): string {
  const parsed = Date.parse(iso);
  if (!Number.isFinite(parsed)) {
    return iso;
  }
  return `${new Date(parsed).toISOString().slice(11, 19)} UTC`;
}

function truncateRouteError(err: string, maxLen = 48): string {
  return err.length <= maxLen ? err : `${err.slice(0, maxLen)}...`;
}

function renderRoutesTable(
  routes: readonly RouteStatusView[],
  state: AppUiState,
  options: {
    includeOutgoingColumn: boolean;
    focusKeyPrefix: string;
    emptyText?: string;
  },
): HTMLElement {
  if (routes.length === 0) {
    const empty = document.createElement("div");
    empty.className = "sub";
    empty.style.marginTop = "8px";
    empty.textContent = options.emptyText ?? "No routes configured.";
    return empty;
  }

  const nameMap = new Map<string, string>();
  for (const s of state.incoming) nameMap.set(`incoming:${s.manifest.id}`, s.manifest.displayName);
  for (const s of state.outgoing) nameMap.set(`outgoing:${s.manifest.id}`, s.manifest.displayName);

  const table = document.createElement("table");
  table.className = "ui-table";
  const thead = document.createElement("thead");
  const headRow = document.createElement("tr");
  const columns = options.includeOutgoingColumn
    ? ["Incoming", "Outgoing", "Status", "Queue", "Delivered", "Enabled"]
    : ["Incoming", "Status", "Queue", "Delivered", "Enabled"];
  for (const col of columns) {
    const th = document.createElement("th");
    th.textContent = col;
    headRow.appendChild(th);
  }
  thead.appendChild(headRow);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  for (const route of routes) {
    const tr = document.createElement("tr");
    const inName = nameMap.get(`incoming:${route.incomingId}`) ?? route.incomingId;
    const outName = nameMap.get(`outgoing:${route.outgoingId}`) ?? route.outgoingId;

    const tdIn = document.createElement("td");
    tdIn.textContent = inName;
    tr.appendChild(tdIn);

    if (options.includeOutgoingColumn) {
      const tdOut = document.createElement("td");
      tdOut.textContent = outName;
      tr.appendChild(tdOut);
    }

    const tdStatus = document.createElement("td");
    const badgeInfo = getRouteStatusBadge(route);
    tdStatus.appendChild(createBadge(badgeInfo.status, badgeInfo.label));
    tr.appendChild(tdStatus);

    const tdQ = document.createElement("td");
    const qMain = document.createElement("div");
    qMain.textContent = String(route.queuedEvents);
    tdQ.appendChild(qMain);
    if (route.droppedEvents > 0 || route.failedDeliveries > 0) {
      const qMeta = document.createElement("div");
      qMeta.className = "route-sub";
      const parts: string[] = [];
      if (route.droppedEvents > 0) {
        parts.push(`${route.droppedEvents} dropped`);
      }
      if (route.failedDeliveries > 0) {
        parts.push(`${route.failedDeliveries} failed`);
      }
      qMeta.textContent = parts.join(" · ");
      tdQ.appendChild(qMeta);
    }
    tr.appendChild(tdQ);

    const tdDel = document.createElement("td");
    const delMain = document.createElement("div");
    delMain.textContent = String(route.deliveredEvents);
    tdDel.appendChild(delMain);
    if (route.lastError) {
      const errMeta = document.createElement("div");
      errMeta.className = "route-sub route-error";
      errMeta.textContent = truncateRouteError(route.lastError);
      tdDel.appendChild(errMeta);
    } else if (route.lastDeliveredAtIso) {
      const timeMeta = document.createElement("div");
      timeMeta.className = "route-sub";
      timeMeta.textContent = `Last: ${formatShortRouteTimestamp(route.lastDeliveredAtIso)}`;
      tdDel.appendChild(timeMeta);
    }
    tr.appendChild(tdDel);

    const tdToggle = document.createElement("td");
    const label = document.createElement("label");
    label.className = "route-switch";
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.setAttribute("role", "switch");
    checkbox.setAttribute("aria-label", `Enable route from ${inName} to ${outName}`);
    checkbox.checked = route.enabled;
    checkbox.dataset["focusKey"] = `${options.focusKeyPrefix}:${route.incomingId}:${route.outgoingId}`;
    checkbox.addEventListener("change", () => {
      void bridge.routes
        .setEnabled(route.incomingId, route.outgoingId, checkbox.checked)
        .then(handleBridgeStateUpdate)
        .catch(reportAsyncUiError);
    });
    const stateText = document.createElement("span");
    stateText.className = "sub";
    stateText.textContent = route.enabled ? "On" : "Off";
    label.append(checkbox, stateText);
    tdToggle.appendChild(label);
    tr.appendChild(tdToggle);

    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
  return table;
}

function renderRoutesSection(
  routes: readonly RouteStatusView[],
  state: AppUiState,
): HTMLElement {
  const card = document.createElement("div");
  card.className = "card";

  const h2 = document.createElement("h2");
  h2.textContent = "Routes";
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent = "Active message delivery paths from incoming sources to outgoing destinations.";
  card.append(h2, sub);
  card.appendChild(
    renderRoutesTable(routes, state, {
      includeOutgoingColumn: true,
      focusKeyPrefix: "route",
    }),
  );
  return card;
}

function renderOutgoingRoutesCard(
  state: AppUiState,
  outgoingId: string,
): HTMLElement {
  const card = document.createElement("div");
  card.className = "card";

  const h2 = document.createElement("h2");
  h2.textContent = "Routing";
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent = "Control which incoming sources deliver messages to this destination.";
  card.append(h2, sub);

  const destRoutes = state.routes.filter((r) => r.outgoingId === outgoingId);
  card.appendChild(
    renderRoutesTable(destRoutes, state, {
      includeOutgoingColumn: false,
      focusKeyPrefix: "dest-route",
      emptyText: "No incoming sources configured for this destination.",
    }),
  );
  return card;
}

function renderOverviewView(state: AppUiState): DocumentFragment {
  const frag = document.createDocumentFragment();

  const header = document.createElement("div");
  header.className = "page-header";
  const titleWrap = document.createElement("div");
  const h1 = document.createElement("h1");
  h1.textContent = "Overview";
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent =
    "Each connector runs with its own isolated storage, secrets, and worker lifecycle.";
  titleWrap.append(h1, sub);
  header.appendChild(titleWrap);
  frag.appendChild(header);

  const inHeading = document.createElement("div");
  inHeading.className = "section-heading";
  inHeading.textContent = "Incoming";
  frag.appendChild(inHeading);

  const inGrid = document.createElement("div");
  inGrid.className = "cards-2col";
  for (const slot of state.incoming) {
    inGrid.appendChild(renderOverviewCard("incoming", slot));
  }
  frag.appendChild(inGrid);

  const outHeaderRow = document.createElement("div");
  outHeaderRow.className = "section-header-row";
  const outHeading = document.createElement("div");
  outHeading.className = "section-heading";
  outHeading.textContent = "Outgoing";
  const ovAddDestBtn = document.createElement("button");
  ovAddDestBtn.type = "button";
  ovAddDestBtn.className = "btn";
  ovAddDestBtn.textContent = "+ Add destination";
  ovAddDestBtn.dataset["focusKey"] = "ov:add-destination";
  ovAddDestBtn.addEventListener("click", () => {
    void openAddDestinationView();
  });
  outHeaderRow.append(outHeading, ovAddDestBtn);
  frag.appendChild(outHeaderRow);

  const outGrid = document.createElement("div");
  outGrid.className = "cards-2col";
  for (const slot of state.outgoing) {
    outGrid.appendChild(renderOverviewCard("outgoing", slot));
  }
  frag.appendChild(outGrid);

  if (state.routes.length > 0) {
    const routesHeading = document.createElement("div");
    routesHeading.className = "section-heading";
    routesHeading.textContent = "Routing";
    frag.appendChild(routesHeading);
    frag.appendChild(renderRoutesSection(state.routes, state));
  }

  return frag;
}

function getFormFieldDraftValue(
  formKey: string,
  field: UiFormField,
): string | number | boolean {
  const draft = formDrafts.get(formKey);
  if (draft && Object.prototype.hasOwnProperty.call(draft, field.name)) {
    return draft[field.name]!;
  }
  if (field.value !== undefined) {
    return field.value;
  }
  if (field.type === "checkbox" || field.type === "toggle") {
    return false;
  }
  if (field.type === "select" && field.options && field.options.length > 0) {
    return field.options[0]!.value;
  }
  return "";
}

function setFormFieldDraftValue(
  formKey: string,
  fieldName: string,
  value: string | number | boolean,
): void {
  let draft = formDrafts.get(formKey);
  if (!draft) {
    draft = {};
    formDrafts.set(formKey, draft);
  }
  draft[fieldName] = value;
}

function renderUiBlock(
  direction: ConnectorDirection,
  connectorId: string,
  sectionId: string,
  blockIndex: number,
  block: UiBlock,
): HTMLElement {
  const contextKey = `section:${sectionId}:block:${blockIndex}`;

  switch (block.type) {
    case "banner": {
      const banner = document.createElement("div");
      banner.className = `banner ${block.tone}`;
      const title = document.createElement("div");
      title.className = "banner-title";
      title.textContent = block.title;
      banner.appendChild(title);
      if (block.body) {
        const body = document.createElement("div");
        body.className = "banner-body";
        body.textContent = block.body;
        banner.appendChild(body);
      }
      if (block.actions && block.actions.length > 0) {
        const row = document.createElement("div");
        row.className = "banner-actions";
        for (const action of block.actions) {
          row.appendChild(createActionButton(direction, connectorId, action, contextKey));
        }
        banner.appendChild(row);
      }
      return banner;
    }

    case "metrics": {
      const grid = document.createElement("div");
      grid.className = "grid";
      for (const item of block.items) {
        const metric = document.createElement("div");
        metric.className = "metric";
        const lbl = document.createElement("div");
        lbl.className = "label";
        lbl.textContent = item.label;
        const val = document.createElement("div");
        val.className = "val";
        val.textContent = item.value;
        metric.append(lbl, val);
        grid.appendChild(metric);
      }
      return grid;
    }

    case "steps": {
      const list = document.createElement("div");
      list.className = "step-list";
      for (const step of block.items) {
        const item = document.createElement("div");
        item.className = "step-item";
        const head = document.createElement("div");
        head.className = "step-head";
        const title = document.createElement("div");
        title.className = "step-title";
        title.textContent = step.title;
        head.append(title, createBadge(step.status, step.status));
        item.appendChild(head);

        if (step.description) {
          const desc = document.createElement("div");
          desc.className = "sub";
          desc.style.marginTop = "4px";
          desc.textContent = step.description;
          item.appendChild(desc);
        }
        if (step.actions && step.actions.length > 0) {
          const row = document.createElement("div");
          row.className = "row";
          row.style.marginTop = "8px";
          for (const action of step.actions) {
            row.appendChild(
              createActionButton(direction, connectorId, action, `${contextKey}:${step.id}`),
            );
          }
          item.appendChild(row);
        }
        list.appendChild(item);
      }
      return list;
    }

    case "qr": {
      const box = document.createElement("div");
      box.className = "qr-box";
      if (SAFE_QR_DATA_URL_REGEX.test(block.dataUrl)) {
        const img = document.createElement("img");
        img.alt = block.caption ?? "Pairing QR Code";
        img.src = block.dataUrl;
        box.appendChild(img);
      } else {
        const warn = document.createElement("div");
        warn.className = "sub";
        warn.textContent = "Invalid QR image data.";
        box.appendChild(warn);
      }
      if (block.caption) {
        const caption = document.createElement("div");
        caption.className = "sub";
        caption.style.marginTop = "8px";
        caption.textContent = block.caption;
        box.appendChild(caption);
      }
      if (block.expiresAtIso) {
        const exp = document.createElement("div");
        exp.className = "sub";
        exp.textContent = `Expires: ${block.expiresAtIso}`;
        box.appendChild(exp);
      }
      return box;
    }

    case "code": {
      const wrap = document.createElement("div");
      wrap.className = "code-block";
      const lbl = document.createElement("div");
      lbl.className = "sub";
      lbl.textContent = block.label;
      const val = document.createElement("div");
      val.className = "code-value";
      val.textContent = block.value;
      wrap.append(lbl, val);
      if (block.hint) {
        const hint = document.createElement("div");
        hint.className = "sub";
        hint.style.marginTop = "6px";
        hint.textContent = block.hint;
        wrap.appendChild(hint);
      }
      return wrap;
    }

    case "form": {
      const formKey = `${direction}:${connectorId}:${sectionId}:${block.actionId}`;
      const form = document.createElement("form");
      form.className = "ui-form";

      const getCurrentPayload = (): Record<string, unknown> => {
        const payload: Record<string, unknown> = {};
        for (const field of block.fields) {
          const val = getFormFieldDraftValue(formKey, field);
          if (field.type === "number") {
            if (typeof val === "number") {
              if (Number.isFinite(val)) {
                payload[field.name] = val;
              }
            } else if (typeof val === "string") {
              const trimmed = val.trim();
              if (trimmed.length > 0) {
                const num = Number(trimmed);
                if (Number.isFinite(num)) {
                  payload[field.name] = num;
                }
              }
            }
          } else {
            payload[field.name] = val;
          }
        }
        return payload;
      };

      for (const field of block.fields) {
        const currentVal = getFormFieldDraftValue(formKey, field);
        const fieldWrap = document.createElement("div");
        const isInline = field.type === "checkbox" || field.type === "toggle";
        fieldWrap.className = isInline ? "ui-form-field inline" : "ui-form-field";
        const inputId = `field-${formKey}-${field.name}`;
        const focusKey = `form:${formKey}:${field.name}`;

        if (isInline) {
          const input = document.createElement("input");
          input.type = "checkbox";
          input.id = inputId;
          input.checked = Boolean(currentVal);
          input.dataset["focusKey"] = focusKey;
          input.addEventListener("change", () => {
            setFormFieldDraftValue(formKey, field.name, input.checked);
          });
          const label = document.createElement("label");
          label.htmlFor = inputId;
          label.className = "ui-form-label";
          label.textContent = field.label;
          fieldWrap.append(input, label);
        } else if (field.type === "select") {
          const label = document.createElement("label");
          label.htmlFor = inputId;
          label.className = "ui-form-label";
          label.textContent = field.label;

          const select = document.createElement("select");
          select.id = inputId;
          select.required = Boolean(field.required);
          select.dataset["focusKey"] = focusKey;
          for (const opt of field.options ?? []) {
            const option = document.createElement("option");
            option.value = opt.value;
            option.textContent = opt.label;
            select.appendChild(option);
          }
          select.value = String(currentVal);
          select.addEventListener("change", () => {
            setFormFieldDraftValue(formKey, field.name, select.value);
          });
          fieldWrap.append(label, select);
        } else {
          const label = document.createElement("label");
          label.htmlFor = inputId;
          label.className = "ui-form-label";
          label.textContent = field.label;

          const input = document.createElement("input");
          input.id = inputId;
          input.type = field.type;
          input.value = String(currentVal);
          if (field.placeholder) {
            input.placeholder = field.placeholder;
          }
          if (field.required) {
            input.required = true;
          }
          if (field.min !== undefined) {
            input.min = String(field.min);
          }
          if (field.max !== undefined) {
            input.max = String(field.max);
          }
          input.dataset["focusKey"] = focusKey;
          input.addEventListener("input", () => {
            setFormFieldDraftValue(formKey, field.name, input.value);
          });
          fieldWrap.append(label, input);
        }
        form.appendChild(fieldWrap);
      }

      const submitRow = document.createElement("div");
      submitRow.className = "row";
      const submitBtn = document.createElement("button");
      submitBtn.type = "submit";
      submitBtn.className = "btn primary";
      submitBtn.textContent = block.submitLabel;
      submitBtn.dataset["focusKey"] = `form-submit:${formKey}`;
      submitRow.appendChild(submitBtn);
      form.appendChild(submitRow);

      form.addEventListener("submit", (event) => {
        event.preventDefault();
        if (!form.reportValidity()) {
          return;
        }
        void executeConnectorAction(
          direction,
          connectorId,
          block.actionId,
          getCurrentPayload(),
          formKey,
        );
      });

      return form;
    }

    case "actions": {
      const row = document.createElement("div");
      row.className = "row";
      row.style.marginTop = "8px";
      for (const action of block.items) {
        row.appendChild(createActionButton(direction, connectorId, action, contextKey));
      }
      return row;
    }

    case "table": {
      if (block.rows.length === 0) {
        const empty = document.createElement("div");
        empty.className = "sub";
        empty.textContent = block.emptyText ?? "No entries.";
        return empty;
      }
      const table = document.createElement("table");
      table.className = "ui-table";
      const thead = document.createElement("thead");
      const headRow = document.createElement("tr");
      for (const col of block.columns) {
        const th = document.createElement("th");
        th.textContent = col;
        headRow.appendChild(th);
      }
      thead.appendChild(headRow);
      table.appendChild(thead);

      const tbody = document.createElement("tbody");
      for (const row of block.rows) {
        const tr = document.createElement("tr");
        for (const cell of row) {
          const td = document.createElement("td");
          td.textContent = cell;
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
      table.appendChild(tbody);
      return table;
    }
  }
}

function renderConnectorDetailView(
  state: AppUiState,
  direction: ConnectorDirection,
  connectorId: string,
): DocumentFragment {
  const frag = document.createDocumentFragment();
  const slots = direction === "incoming" ? state.incoming : state.outgoing;
  const slot = slots.find((s) => s.manifest.id === connectorId);

  if (!slot) {
    const missing = document.createElement("div");
    missing.className = "card";
    const h2 = document.createElement("h2");
    h2.textContent = "Connector Not Found";
    const sub = document.createElement("div");
    sub.className = "sub";
    sub.textContent = `No ${direction} connector with id "${connectorId}" is configured.`;
    missing.append(h2, sub);
    frag.appendChild(missing);
    return frag;
  }

  const header = document.createElement("div");
  header.className = "page-header";
  const left = document.createElement("div");
  const titleRow = document.createElement("div");
  titleRow.className = "row";
  const h1 = document.createElement("h1");
  h1.textContent = slot.manifest.displayName;
  const st = slotStatusText(slot);
  titleRow.append(h1, createBadge(st.status, st.label));
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent = slot.manifest.subtitle;
  left.append(titleRow, sub);
  header.appendChild(left);

  if (direction === "incoming" && slot.available && slot.manifest.capabilities.chatFilters === true) {
    const headerActions = document.createElement("div");
    headerActions.className = "row";
    const filtersBtn = document.createElement("button");
    filtersBtn.type = "button";
    filtersBtn.className = "btn";
    filtersBtn.textContent = "Filters →";
    filtersBtn.dataset["focusKey"] = `detail-filters:${connectorId}`;
    filtersBtn.addEventListener("click", () =>
      navigateTo({ kind: "filters", id: connectorId }),
    );
    headerActions.appendChild(filtersBtn);
    header.appendChild(headerActions);
  }
  frag.appendChild(header);

  const feedback = actionFeedbackByConnector.get(`${direction}:${connectorId}`);
  if (feedback) {
    const fb = document.createElement("div");
    fb.className = `banner ${feedback.tone}`;
    fb.textContent = feedback.message;
    frag.appendChild(fb);
  }

  if (
    pendingConfirm &&
    pendingConfirm.direction === direction &&
    pendingConfirm.connectorId === connectorId
  ) {
    frag.appendChild(renderInlineConfirmationBanner(pendingConfirm));
  }

  if (!slot.available || !slot.snapshot) {
    const card = document.createElement("div");
    card.className = "card";
    const h2 = document.createElement("h2");
    h2.textContent = slot.enabled ? "Unavailable on This Platform" : "Connector Disabled";
    const p = document.createElement("div");
    p.className = "sub";
    p.textContent = slot.unavailableReason ?? "This connector is not active.";
    card.append(h2, p);
    frag.appendChild(card);
    return frag;
  }

  const snapshot: ConnectorSnapshot = slot.snapshot;
  for (const section of snapshot.uiView.sections) {
    const card = document.createElement("div");
    card.className = "card";
    const h2 = document.createElement("h2");
    h2.textContent = section.title;
    card.appendChild(h2);

    if (section.description) {
      const desc = document.createElement("div");
      desc.className = "sub";
      desc.style.marginBottom = "10px";
      desc.textContent = section.description;
      card.appendChild(desc);
    }

    section.blocks.forEach((block, index) => {
      card.appendChild(renderUiBlock(direction, connectorId, section.id, index, block));
    });
    frag.appendChild(card);
  }

  if (direction === "outgoing") {
    frag.appendChild(renderOutgoingRoutesCard(state, connectorId));
  }

  return frag;
}

function renderFilterChatRows(
  container: HTMLElement,
  slot: ConnectorSlotState,
  filterState: IncomingFilterState,
  searchQuery: string,
): void {
  const connectorId = slot.manifest.id;
  const supportsAttachments = slot.manifest.capabilities.attachments !== false;
  const q = searchQuery.trim().toLowerCase();

  const filtered = filterState.chats.filter((chat) => {
    if (!q) {
      return true;
    }
    return (
      chat.displayName.toLowerCase().includes(q) ||
      chat.externalId.toLowerCase().includes(q)
    );
  });

  if (filtered.length === 0) {
    const empty = document.createElement("div");
    empty.className = "sub";
    empty.textContent = "No chats match this filter.";
    container.replaceChildren(empty);
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const chat of filtered) {
    const row = document.createElement("div");
    row.className = `chat-item${chat.excluded ? " excluded" : ""}`;

    const meta = document.createElement("div");
    meta.className = "chat-meta";
    const title = document.createElement("div");
    title.className = "chat-title";
    title.textContent = chat.displayName || chat.externalId;
    const sub = document.createElement("div");
    sub.className = "chat-sub";
    const kindLabel = chat.isGroup ? "Group" : "Direct";
    sub.textContent = chat.lastMessageAtIso
      ? `${kindLabel} · ${chat.externalId} · ${chat.lastMessageAtIso}`
      : `${kindLabel} · ${chat.externalId}`;
    meta.append(title, sub);

    const controls = document.createElement("div");
    controls.className = "chat-controls";

    const syncLabel = document.createElement("label");
    syncLabel.className = "row";
    const syncInput = document.createElement("input");
    syncInput.type = "checkbox";
    syncInput.checked = !chat.excluded;
    syncInput.dataset["focusKey"] = `filter-sync:${connectorId}:${chat.externalId}`;
    syncInput.addEventListener("change", () => {
      void bridge.filters
        .toggleExcluded(connectorId, chat.externalId, !syncInput.checked)
        .then(handleBridgeStateUpdate)
        .catch(reportAsyncUiError);
    });
    syncLabel.append(syncInput, document.createTextNode("Sync"));
    controls.appendChild(syncLabel);

    if (supportsAttachments) {
      const attLabel = document.createElement("label");
      attLabel.className = "row";
      const attInput = document.createElement("input");
      attInput.type = "checkbox";
      attInput.checked = chat.attachmentsEnabled;
      attInput.disabled = chat.excluded;
      attInput.dataset["focusKey"] = `filter-att:${connectorId}:${chat.externalId}`;
      attInput.addEventListener("change", () => {
        void bridge.filters
          .toggleAttachments(connectorId, chat.externalId, attInput.checked)
          .then(handleBridgeStateUpdate)
          .catch(reportAsyncUiError);
      });
      attLabel.append(attInput, document.createTextNode("Attachments"));
      controls.appendChild(attLabel);
    }

    row.append(meta, controls);
    fragment.appendChild(row);
  }

  container.replaceChildren(fragment);
}

function renderFiltersView(state: AppUiState, connectorId: string): DocumentFragment {
  const frag = document.createDocumentFragment();
  const slot = state.incoming.find((s) => s.manifest.id === connectorId);

  if (!slot || !slot.available || !slot.filterState) {
    const card = document.createElement("div");
    card.className = "card";
    const h2 = document.createElement("h2");
    h2.textContent = "Filters Unavailable";
    const sub = document.createElement("div");
    sub.className = "sub";
    sub.textContent = slot
      ? slot.unavailableReason ?? "This connector does not expose chat filters."
      : `Incoming connector "${connectorId}" was not found.`;
    card.append(h2, sub);
    frag.appendChild(card);
    return frag;
  }

  const filterState = slot.filterState;
  const searchQuery = filterSearchByConnector.get(connectorId) ?? "";

  const header = document.createElement("div");
  header.className = "page-header";
  const left = document.createElement("div");
  const h1 = document.createElement("h1");
  h1.textContent = `${slot.manifest.displayName} › Filters`;
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent =
    "Excluded chats never sync message bodies or participant lists. Attachments default to OFF.";
  left.append(h1, sub);

  const headerActions = document.createElement("div");
  headerActions.className = "row";
  const refreshBtn = document.createElement("button");
  refreshBtn.type = "button";
  refreshBtn.className = "btn";
  refreshBtn.textContent = "Refresh Chats";
  refreshBtn.dataset["focusKey"] = `filter-refresh:${connectorId}`;
  refreshBtn.addEventListener("click", () => {
    void bridge.filters
      .refreshChats(connectorId)
      .then(handleBridgeStateUpdate)
      .catch(reportAsyncUiError);
  });

  const backBtn = document.createElement("button");
  backBtn.type = "button";
  backBtn.className = "btn";
  backBtn.textContent = `← ${slot.manifest.displayName}`;
  backBtn.dataset["focusKey"] = `filter-back:${connectorId}`;
  backBtn.addEventListener("click", () =>
    navigateTo({ kind: "connector", direction: "incoming", id: connectorId }),
  );

  headerActions.append(refreshBtn, backBtn);
  header.append(left, headerActions);
  frag.appendChild(header);

  const card = document.createElement("div");
  card.className = "card";

  const toolbar = document.createElement("div");
  toolbar.className = "row";
  toolbar.style.marginBottom = "10px";

  const searchInput = document.createElement("input");
  searchInput.type = "text";
  searchInput.placeholder = `Filter ${slot.manifest.displayName} chats by title or ID…`;
  searchInput.style.flex = "1";
  searchInput.style.minWidth = "180px";
  searchInput.value = searchQuery;
  searchInput.dataset["focusKey"] = `filter-search:${connectorId}`;
  searchInput.addEventListener("input", () => {
    filterSearchByConnector.set(connectorId, searchInput.value);
    const listEl = document.getElementById(`filter-chat-list-${connectorId}`);
    if (listEl && currentState) {
      const latestSlot = currentState.incoming.find((s) => s.manifest.id === connectorId);
      if (latestSlot?.filterState) {
        renderFilterChatRows(listEl, latestSlot, latestSlot.filterState, searchInput.value);
      }
    }
  });

  const modeSelect = document.createElement("select");
  modeSelect.dataset["focusKey"] = `filter-mode:${connectorId}`;
  const optOut = document.createElement("option");
  optOut.value = "opt_out";
  optOut.textContent = "Local Mode: Opt-out (sync except excluded)";
  const optIn = document.createElement("option");
  optIn.value = "opt_in";
  optIn.textContent = "Local Mode: Opt-in (sync only included)";
  modeSelect.append(optOut, optIn);
  modeSelect.value = filterState.filterMode;
  modeSelect.addEventListener("change", () => {
    const mode = modeSelect.value === "opt_in" ? "opt_in" : "opt_out";
    void bridge.filters
      .setMode(connectorId, mode)
      .then(handleBridgeStateUpdate)
      .catch(reportAsyncUiError);
  });

  toolbar.append(searchInput, modeSelect);
  card.appendChild(toolbar);

  const countsMeta = document.createElement("div");
  countsMeta.className = "sub";
  countsMeta.textContent = `Included: ${filterState.includedCount} · Excluded: ${filterState.excludedCount}`;
  card.appendChild(countsMeta);

  const chatList = document.createElement("div");
  chatList.id = `filter-chat-list-${connectorId}`;
  chatList.className = "chat-list";
  renderFilterChatRows(chatList, slot, filterState, searchQuery);
  card.appendChild(chatList);

  frag.appendChild(card);
  return frag;
}

function renderDiagnosticsView(state: AppUiState): DocumentFragment {
  const frag = document.createDocumentFragment();

  const header = document.createElement("div");
  header.className = "page-header";
  const left = document.createElement("div");
  const h1 = document.createElement("h1");
  h1.textContent = "Updates & Diagnostics";
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent = "Desktop auto-updater and connector-scoped redacted diagnostics export.";
  left.append(h1, sub);
  header.appendChild(left);
  frag.appendChild(header);

  const updateCard = document.createElement("div");
  updateCard.className = "card";
  const uh2 = document.createElement("h2");
  uh2.textContent = "Software Updates";
  const uStatus = document.createElement("div");
  uStatus.className = "sub";
  uStatus.style.marginBottom = "10px";
  uStatus.textContent = `Status: ${state.updaterStatus.state}${
    state.updaterStatus.version ? ` (v${state.updaterStatus.version})` : ""
  }`;
  const uRow = document.createElement("div");
  uRow.className = "row";

  const checkBtn = document.createElement("button");
  checkBtn.type = "button";
  checkBtn.className = "btn";
  checkBtn.textContent = "Check for Updates";
  checkBtn.dataset["focusKey"] = "diag-check-updates";
  checkBtn.addEventListener("click", () => {
    void bridge.checkForUpdates().then(handleBridgeStateUpdate).catch(reportAsyncUiError);
  });
  uRow.appendChild(checkBtn);

  if (state.updaterStatus.state === "available") {
    const dlBtn = document.createElement("button");
    dlBtn.type = "button";
    dlBtn.className = "btn primary";
    dlBtn.textContent = "Download & Install";
    dlBtn.dataset["focusKey"] = "diag-download-update";
    dlBtn.addEventListener("click", () => {
      void bridge.downloadAndInstallUpdate().then(handleBridgeStateUpdate).catch(reportAsyncUiError);
    });
    uRow.appendChild(dlBtn);
  }
  if (state.updaterStatus.state === "downloaded") {
    const quitBtn = document.createElement("button");
    quitBtn.type = "button";
    quitBtn.className = "btn primary";
    quitBtn.textContent = "Quit & Restart to Install";
    quitBtn.dataset["focusKey"] = "diag-quit-install";
    quitBtn.addEventListener("click", () => {
      void bridge.quitAndInstallUpdate().catch(reportAsyncUiError);
    });
    uRow.appendChild(quitBtn);
  }

  updateCard.append(uh2, uStatus, uRow);
  frag.appendChild(updateCard);

  const diagCard = document.createElement("div");
  diagCard.className = "card";
  const dHeader = document.createElement("div");
  dHeader.className = "card-header";
  const dh2 = document.createElement("h2");
  dh2.textContent = "Redacted Diagnostics Export";

  const scopeSelect = document.createElement("select");
  scopeSelect.dataset["focusKey"] = "diag-scope-select";
  const validScopes: Array<{ value: string; label: string }> = [
    { value: "all", label: "Scope: All Connectors" },
  ];
  for (const slot of state.incoming) {
    if (slot.available && slot.manifest.capabilities.diagnostics !== false) {
      validScopes.push({
        value: `incoming:${slot.manifest.id}`,
        label: `Incoming: ${slot.manifest.displayName}`,
      });
    }
  }
  for (const slot of state.outgoing) {
    if (slot.available && slot.manifest.capabilities.diagnostics !== false) {
      validScopes.push({
        value: `outgoing:${slot.manifest.id}`,
        label: `Outgoing: ${slot.manifest.displayName}`,
      });
    }
  }
  for (const optDef of validScopes) {
    const opt = document.createElement("option");
    opt.value = optDef.value;
    opt.textContent = optDef.label;
    scopeSelect.appendChild(opt);
  }
  if (!validScopes.some((s) => s.value === selectedDiagScope)) {
    selectedDiagScope = "all";
  }
  scopeSelect.value = selectedDiagScope;
  scopeSelect.addEventListener("change", () => {
    selectedDiagScope = scopeSelect.value;
  });

  dHeader.append(dh2, scopeSelect);

  const dDesc = document.createElement("p");
  dDesc.className = "sub";
  dDesc.textContent =
    "Exports sanitized counters, installation metadata, and error codes with zero phone numbers, tokens, or message content.";

  const dActions = document.createElement("div");
  dActions.className = "row";
  dActions.style.margin = "10px 0";

  const exportBtn = document.createElement("button");
  exportBtn.type = "button";
  exportBtn.className = "btn primary";
  exportBtn.textContent = "Export Redacted Diagnostics";
  exportBtn.dataset["focusKey"] = "diag-export-btn";

  const copyBtn = document.createElement("button");
  copyBtn.type = "button";
  copyBtn.className = "btn";
  copyBtn.textContent = "Copy JSON";
  copyBtn.disabled = !lastDiagJson;
  copyBtn.dataset["focusKey"] = "diag-copy-btn";

  const filePathEl = document.createElement("div");
  filePathEl.className = "sub";
  filePathEl.textContent = lastDiagFilePath ? `Saved to: ${lastDiagFilePath}` : "";

  const previewEl = document.createElement("pre");
  previewEl.textContent =
    lastDiagJson || 'Click "Export Redacted Diagnostics" to generate a sanitized snapshot.';

  exportBtn.addEventListener("click", () => {
    void bridge
      .exportDiagnostics(selectedDiagScope)
      .then((res) => {
        uiTransientError = null;
        lastDiagFilePath = res.filePath;
        lastDiagJson = JSON.stringify(res.snapshot, null, 2);
        filePathEl.textContent = `Saved to: ${res.filePath}`;
        previewEl.textContent = lastDiagJson;
        copyBtn.disabled = false;
      })
      .catch(reportAsyncUiError);
  });

  copyBtn.addEventListener("click", () => {
    if (lastDiagJson && navigator.clipboard) {
      void navigator.clipboard.writeText(lastDiagJson).catch(reportAsyncUiError);
    }
  });

  dActions.append(exportBtn, copyBtn);
  diagCard.append(dHeader, dDesc, dActions, filePathEl, previewEl);
  frag.appendChild(diagCard);

  return frag;
}

function isPlainObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function extractFormFieldsFromConfigSchema(item: DestinationCatalogItem): {
  fields: UiFormField[];
  hasSecretFields: boolean;
} {
  const schema = item.configSchema;
  const props = isPlainObjectRecord(schema["properties"]) ? schema["properties"] : null;
  if (!props) {
    return { fields: [], hasSecretFields: false };
  }

  const requiredSet = new Set<string>();
  if (Array.isArray(schema["required"])) {
    for (const req of schema["required"]) {
      if (typeof req === "string" && req.trim()) {
        requiredSet.add(req);
      }
    }
  }

  const fields: UiFormField[] = [];
  let hasSecretFields = false;

  for (const [name, rawProp] of Object.entries(props)) {
    const prop = isPlainObjectRecord(rawProp) ? rawProp : {};
    const isSecret =
      prop["type"] === "password" ||
      prop["format"] === "password" ||
      prop["secret"] === true ||
      prop["x-secret"] === true;
    if (isSecret) {
      hasSecretFields = true;
    }

    const label =
      typeof prop["title"] === "string" && prop["title"].trim() ? prop["title"].trim() : name;
    const required = requiredSet.has(name) || prop["required"] === true;
    const placeholder =
      typeof prop["placeholder"] === "string"
        ? prop["placeholder"]
        : typeof prop["description"] === "string"
          ? prop["description"]
          : undefined;

    let type: UiFormField["type"] = "text";
    let options: Array<{ label: string; value: string }> | undefined;
    let min: number | undefined;
    let max: number | undefined;

    if (isSecret) {
      type = "password";
    } else if (prop["type"] === "boolean") {
      type = "checkbox";
    } else if (prop["type"] === "number" || prop["type"] === "integer") {
      type = "number";
      if (typeof prop["minimum"] === "number") {
        min = prop["minimum"];
      }
      if (typeof prop["maximum"] === "number") {
        max = prop["maximum"];
      }
    } else if (prop["type"] === "string" && Array.isArray(prop["enum"])) {
      type = "select";
      options = prop["enum"].map((val) => ({
        label: String(val),
        value: String(val),
      }));
    }

    let initialValue: string | number | boolean | undefined;
    if (!isSecret) {
      const candidate =
        item.currentConfig[name] ?? item.defaultConfig[name] ?? prop["default"];
      if (
        typeof candidate === "string" ||
        typeof candidate === "number" ||
        typeof candidate === "boolean"
      ) {
        initialValue = candidate;
      }
    }

    fields.push({
      name,
      label: required ? `${label} *` : label,
      type,
      value: initialValue,
      placeholder,
      required,
      options,
      min,
      max,
    });
  }

  return { fields, hasSecretFields };
}

function renderAddDestinationView(_state: AppUiState): DocumentFragment {
  const frag = document.createDocumentFragment();

  const header = document.createElement("div");
  header.className = "page-header";
  const left = document.createElement("div");
  const h1 = document.createElement("h1");
  h1.textContent = "Add Destination";
  const sub = document.createElement("div");
  sub.className = "sub";
  sub.textContent =
    "Discover and enable outgoing destination templates configured in connectors.config.json.";
  left.append(h1, sub);

  const headerActions = document.createElement("div");
  headerActions.className = "row";
  const refreshBtn = document.createElement("button");
  refreshBtn.type = "button";
  refreshBtn.className = "btn";
  refreshBtn.textContent = "Refresh";
  refreshBtn.dataset["focusKey"] = "add-dest:refresh";
  refreshBtn.addEventListener("click", () => {
    void openAddDestinationView();
  });

  const backBtn = document.createElement("button");
  backBtn.type = "button";
  backBtn.className = "btn";
  backBtn.textContent = "← Overview";
  backBtn.dataset["focusKey"] = "add-dest:back";
  backBtn.addEventListener("click", () => navigateTo({ kind: "overview" }));

  headerActions.append(refreshBtn, backBtn);
  header.append(left, headerActions);
  frag.appendChild(header);

  if (destinationCatalogError) {
    const errBanner = document.createElement("div");
    errBanner.className = "banner error";
    errBanner.textContent = destinationCatalogError;
    frag.appendChild(errBanner);
  }

  if (addDestinationError) {
    const errBanner = document.createElement("div");
    errBanner.className = "banner error";
    errBanner.textContent = addDestinationError;
    frag.appendChild(errBanner);
  }

  if (destinationCatalogLoading) {
    const loadingCard = document.createElement("div");
    loadingCard.className = "card";
    const msg = document.createElement("div");
    msg.className = "sub";
    msg.textContent = "Loading available outgoing destination templates…";
    loadingCard.appendChild(msg);
    frag.appendChild(loadingCard);
    return frag;
  }

  const catalog = destinationCatalog ?? [];
  if (catalog.length === 0) {
    const emptyCard = document.createElement("div");
    emptyCard.className = "card";
    const h2 = document.createElement("h2");
    h2.textContent = "No Additional Destinations Available";
    const body = document.createElement("div");
    body.className = "sub";
    body.textContent =
      "All outgoing destinations declared in connectors.config.json are already enabled. To register a new destination plugin (such as Muse or a custom sink), add it to connectors.config.json with enabled: false and click Refresh.";
    emptyCard.append(h2, body);
    frag.appendChild(emptyCard);
    return frag;
  }

  const catalogCard = document.createElement("div");
  catalogCard.className = "card";
  const catHeading = document.createElement("h2");
  catHeading.textContent = "Available Templates";
  catalogCard.appendChild(catHeading);

  const grid = document.createElement("div");
  grid.className = "catalog-grid";
  const selectedItem =
    catalog.find((item) => item.id === selectedCatalogDestinationId) ?? catalog[0]!;
  selectedCatalogDestinationId = selectedItem.id;

  for (const item of catalog) {
    const cardBtn = document.createElement("button");
    cardBtn.type = "button";
    cardBtn.className = "catalog-card";
    if (item.id === selectedItem.id) {
      cardBtn.classList.add("selected");
    }
    if (!item.available) {
      cardBtn.classList.add("unavailable");
    }
    cardBtn.dataset["focusKey"] = `add-dest:select:${item.id}`;

    const head = document.createElement("div");
    head.className = "card-header";
    const title = document.createElement("strong");
    title.textContent = item.displayName;
    const badge = createBadge(
      item.available ? "ok" : "unavailable",
      item.available ? "Available" : "Unavailable",
    );
    head.append(title, badge);

    const subText = document.createElement("div");
    subText.className = "sub";
    subText.textContent = item.subtitle;

    const idMeta = document.createElement("div");
    idMeta.className = "route-sub";
    idMeta.textContent = `${item.id} · ${item.platforms.join(", ")}`;

    cardBtn.append(head, subText, idMeta);
    cardBtn.addEventListener("click", () => {
      selectedCatalogDestinationId = item.id;
      addDestinationError = null;
      if (currentState) {
        render(currentState);
      }
    });
    grid.appendChild(cardBtn);
  }
  catalogCard.appendChild(grid);
  frag.appendChild(catalogCard);

  const configCard = document.createElement("div");
  configCard.className = "card";
  const cfgTitle = document.createElement("h2");
  cfgTitle.textContent = `Configure ${selectedItem.displayName}`;
  configCard.appendChild(cfgTitle);

  if (!selectedItem.available) {
    const unavail = document.createElement("div");
    unavail.className = "banner warn";
    unavail.textContent =
      selectedItem.unavailableReason ??
      `${selectedItem.displayName} is unavailable on this platform.`;
    configCard.appendChild(unavail);
    frag.appendChild(configCard);
    return frag;
  }

  const { fields, hasSecretFields } = extractFormFieldsFromConfigSchema(selectedItem);
  if (hasSecretFields) {
    const secretNotice = document.createElement("div");
    secretNotice.className = "sub";
    secretNotice.style.marginBottom = "10px";
    secretNotice.textContent =
      "Password and token fields are encrypted in OS keychain storage and are never saved in plaintext to connectors.user.json.";
    configCard.appendChild(secretNotice);
  }

  const formKey = `add-destination:${selectedItem.id}`;
  const form = document.createElement("form");
  form.className = "ui-form";

  if (fields.length === 0) {
    const noFields = document.createElement("div");
    noFields.className = "sub";
    noFields.textContent = "No additional configuration fields are required for this destination.";
    form.appendChild(noFields);
  } else {
    for (const field of fields) {
      const currentVal = getFormFieldDraftValue(formKey, field);
      const fieldWrap = document.createElement("div");
      const isInline = field.type === "checkbox" || field.type === "toggle";
      fieldWrap.className = isInline ? "ui-form-field inline" : "ui-form-field";
      const inputId = `field-${formKey}-${field.name}`;
      const focusKey = `form:${formKey}:${field.name}`;

      if (isInline) {
        const input = document.createElement("input");
        input.type = "checkbox";
        input.id = inputId;
        input.checked = Boolean(currentVal);
        input.dataset["focusKey"] = focusKey;
        input.addEventListener("change", () => {
          setFormFieldDraftValue(formKey, field.name, input.checked);
        });
        const label = document.createElement("label");
        label.htmlFor = inputId;
        label.className = "ui-form-label";
        label.textContent = field.label;
        fieldWrap.append(input, label);
      } else if (field.type === "select") {
        const label = document.createElement("label");
        label.htmlFor = inputId;
        label.className = "ui-form-label";
        label.textContent = field.label;

        const select = document.createElement("select");
        select.id = inputId;
        select.required = Boolean(field.required);
        select.dataset["focusKey"] = focusKey;
        for (const opt of field.options ?? []) {
          const option = document.createElement("option");
          option.value = opt.value;
          option.textContent = opt.label;
          select.appendChild(option);
        }
        select.value = String(currentVal);
        select.addEventListener("change", () => {
          setFormFieldDraftValue(formKey, field.name, select.value);
        });
        fieldWrap.append(label, select);
      } else {
        const label = document.createElement("label");
        label.htmlFor = inputId;
        label.className = "ui-form-label";
        label.textContent = field.label;

        const input = document.createElement("input");
        input.id = inputId;
        input.type = field.type;
        input.value = String(currentVal);
        if (field.placeholder) {
          input.placeholder = field.placeholder;
        }
        if (field.required) {
          input.required = true;
        }
        if (field.min !== undefined) {
          input.min = String(field.min);
        }
        if (field.max !== undefined) {
          input.max = String(field.max);
        }
        input.dataset["focusKey"] = focusKey;
        input.addEventListener("input", () => {
          setFormFieldDraftValue(formKey, field.name, input.value);
        });
        fieldWrap.append(label, input);
      }
      form.appendChild(fieldWrap);
    }
  }

  const submitRow = document.createElement("div");
  submitRow.className = "row";
  submitRow.style.marginTop = "6px";

  const submitBtn = document.createElement("button");
  submitBtn.type = "submit";
  submitBtn.className = "btn primary";
  submitBtn.disabled = addDestinationSubmitting;
  submitBtn.textContent = addDestinationSubmitting ? "Adding…" : "Add Destination";
  submitBtn.dataset["focusKey"] = `add-dest:submit:${selectedItem.id}`;

  const cancelBtn = document.createElement("button");
  cancelBtn.type = "button";
  cancelBtn.className = "btn";
  cancelBtn.textContent = "Cancel";
  cancelBtn.dataset["focusKey"] = "add-dest:cancel";
  cancelBtn.addEventListener("click", () => {
    navigateTo({ kind: "overview" });
  });

  submitRow.append(submitBtn, cancelBtn);
  form.appendChild(submitRow);

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!form.reportValidity() || addDestinationSubmitting) {
      return;
    }

    const configPayload: Record<string, unknown> = {};
    for (const field of fields) {
      const val = getFormFieldDraftValue(formKey, field);
      if (field.type === "number") {
        if (typeof val === "number") {
          if (Number.isFinite(val)) {
            configPayload[field.name] = val;
          }
        } else if (typeof val === "string") {
          const trimmed = val.trim();
          if (trimmed.length > 0) {
            const num = Number(trimmed);
            if (Number.isFinite(num)) {
              configPayload[field.name] = num;
            }
          }
        }
      } else if (field.type === "checkbox" || field.type === "toggle") {
        configPayload[field.name] = Boolean(val);
      } else {
        const str = String(val);
        if (str.length > 0 || field.required) {
          configPayload[field.name] = str;
        }
      }
    }

    const addFn = bridge.destinations?.addDestination;
    if (typeof addFn !== "function") {
      addDestinationError = "Destination catalog bridge is unavailable.";
      if (currentState) {
        render(currentState);
      }
      return;
    }

    addDestinationSubmitting = true;
    addDestinationError = null;
    if (currentState) {
      render(currentState);
    }

    void addFn({ id: selectedItem.id, config: configPayload })
      .then((res) => {
        addDestinationSubmitting = false;
        if (!res.ok) {
          addDestinationError =
            res.errorMessage ?? res.errorCode ?? "Failed to add destination.";
          render(res.state);
          return;
        }
        formDrafts.delete(formKey);
        destinationCatalog = null;
        actionFeedbackByConnector.set(`outgoing:${selectedItem.id}`, {
          tone: "ok",
          message: `${selectedItem.displayName} added and active.`,
        });
        activeView = {
          kind: "connector",
          direction: "outgoing",
          id: selectedItem.id,
        };
        render(res.state);
      })
      .catch((err) => {
        addDestinationSubmitting = false;
        addDestinationError = err instanceof Error ? err.message : String(err);
        if (currentState) {
          render(currentState);
        }
      });
  });

  configCard.appendChild(form);
  frag.appendChild(configCard);
  return frag;
}

function render(state: AppUiState): void {
  const focusSnapshot = captureFocusSnapshot();
  currentState = state;

  const globalErr = document.getElementById("global-error-banner");
  if (globalErr) {
    const bannerMessage = uiTransientError ?? state.lastError ?? "";
    globalErr.textContent = bannerMessage;
    globalErr.classList.toggle("hidden", !bannerMessage);
  }

  renderSidebar(state);

  const viewHost = document.getElementById("view-host");
  const viewKey = getNavViewKey(activeView);
  const sameView = lastRenderedViewKey === viewKey;
  const scrollSnapshot = sameView ? captureScrollSnapshot(viewHost) : null;

  if (viewHost) {
    let fragment: DocumentFragment;
    switch (activeView.kind) {
      case "overview":
        fragment = renderOverviewView(state);
        break;
      case "connector":
        fragment = renderConnectorDetailView(state, activeView.direction, activeView.id);
        break;
      case "filters":
        fragment = renderFiltersView(state, activeView.id);
        break;
      case "add-destination":
        fragment = renderAddDestinationView(state);
        break;
      case "diagnostics":
        fragment = renderDiagnosticsView(state);
        break;
    }
    viewHost.replaceChildren(fragment);
  }

  restoreFocusSnapshot(focusSnapshot);
  lastRenderedViewKey = viewKey;
  if (sameView && scrollSnapshot) {
    restoreScrollSnapshot(viewHost, scrollSnapshot);
  } else if (!sameView && typeof window.scrollTo === "function") {
    window.scrollTo(0, 0);
  }
}

bridge.onStateChanged(render);
bridge.onNavigateView((view) => {
  navigateTo(view);
});
void bridge.getState().then(render).catch(() => {});
