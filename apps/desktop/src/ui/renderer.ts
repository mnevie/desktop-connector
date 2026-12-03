import type {
  DesktopControlUiState,
  DesktopDiagnosticsScope,
  DesktopNavView,
  MnevieDesktopBridge,
} from "./ipc-types.js";

declare global {
  interface Window {
    mnevieDesktop: MnevieDesktopBridge;
  }
}

const bridge = window.mnevieDesktop;
let currentState: DesktopControlUiState | null = null;
let txtSearch = "";
let waSearch = "";
let lastDiagJson = "";

function setVisible(el: Element | null, show: boolean): void {
  if (!el) return;
  el.classList.toggle("hidden", !show);
}

function setText(id: string, value: string): void {
  const el = document.getElementById(id);
  if (el) el.textContent = value;
}

function setActiveView(view: DesktopNavView): void {
  document.querySelectorAll<HTMLElement>("[data-nav]").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.nav === view);
  });
  document.querySelectorAll<HTMLElement>(".view-panel").forEach((panel) => {
    panel.classList.toggle("hidden", panel.id !== `view-${view}`);
  });
}

function renderChatList(
  containerId: string,
  chats: Array<{
    externalId: string;
    type: string;
    title: string | null;
    lastActivityIso: string;
    effectiveExcluded: boolean;
    effectiveAttachmentsEnabled: boolean;
  }>,
  search: string,
  onToggleExcluded: (externalId: string, excluded: boolean) => void,
  onToggleAttachments: (externalId: string, enabled: boolean) => void,
): void {
  const container = document.getElementById(containerId);
  if (!container) return;
  const q = search.trim().toLowerCase();
  const filtered = chats.filter((c) => {
    if (!q) return true;
    return (c.title ?? "").toLowerCase().includes(q) || c.externalId.toLowerCase().includes(q);
  });

  container.innerHTML = "";
  if (filtered.length === 0) {
    const empty = document.createElement("div");
    empty.className = "sub";
    empty.textContent = "No chats match this filter.";
    container.appendChild(empty);
    return;
  }

  for (const chat of filtered) {
    const row = document.createElement("div");
    row.className = `chat-item${chat.effectiveExcluded ? " excluded" : ""}`;

    const meta = document.createElement("div");
    meta.className = "chat-meta";
    const title = document.createElement("div");
    title.className = "chat-title";
    title.textContent = chat.title ?? chat.externalId;
    const sub = document.createElement("div");
    sub.className = "chat-sub";
    sub.textContent = `${chat.type} · ${chat.externalId}`;
    meta.append(title, sub);

    const controls = document.createElement("div");
    controls.className = "chat-controls";

    const syncLabel = document.createElement("label");
    syncLabel.className = "row";
    const syncInput = document.createElement("input");
    syncInput.type = "checkbox";
    syncInput.checked = !chat.effectiveExcluded;
    syncInput.addEventListener("change", () => {
      onToggleExcluded(chat.externalId, !syncInput.checked);
    });
    syncLabel.append(syncInput, document.createTextNode("Sync"));

    const attLabel = document.createElement("label");
    attLabel.className = "row";
    const attInput = document.createElement("input");
    attInput.type = "checkbox";
    attInput.checked = chat.effectiveAttachmentsEnabled;
    attInput.disabled = chat.effectiveExcluded;
    attInput.addEventListener("change", () => {
      onToggleAttachments(chat.externalId, attInput.checked);
    });
    attLabel.append(attInput, document.createTextNode("Attachments"));

    controls.append(syncLabel, attLabel);
    row.append(meta, controls);
    container.appendChild(row);
  }
}

function render(state: DesktopControlUiState): void {
  currentState = state;
  setText("sidebar-meta", `v${state.appVersion} · ${state.platform}`);

  const globalErr = document.getElementById("global-error-banner");
  if (globalErr) {
    globalErr.textContent = state.lastError ?? "";
    setVisible(globalErr, Boolean(state.lastError));
  }

  // Texting channel
  const txtAvail = state.texting.available && state.texting.state !== null;
  const ts = state.texting.state;
  setVisible(document.getElementById("nav-texting-os-pill"), !txtAvail);
  setVisible(document.getElementById("nav-texting-filters"), txtAvail);
  setVisible(document.getElementById("ov-txt-unavail"), !txtAvail);
  setVisible(document.getElementById("ov-txt-metrics"), txtAvail);
  setVisible(document.getElementById("btn-ov-txt-filters"), txtAvail);
  setVisible(document.getElementById("txt-unavailable-card"), !txtAvail);
  setVisible(document.getElementById("txt-content"), txtAvail);
  setVisible(document.getElementById("txt-header-actions"), txtAvail);

  const navDotTxt = document.getElementById("nav-dot-texting");
  const ovTxtBadge = document.getElementById("ov-txt-badge");
  const txtBadge = document.getElementById("txt-badge");
  if (ts) {
    if (navDotTxt) navDotTxt.setAttribute("data-status", ts.shellStatus);
    if (ovTxtBadge) {
      ovTxtBadge.textContent = ts.shellStatus;
      ovTxtBadge.setAttribute("data-status", ts.shellStatus);
    }
    if (txtBadge) {
      txtBadge.textContent = ts.shellStatus;
      txtBadge.setAttribute("data-status", ts.shellStatus);
    }
    setText("nav-count-texting", String(ts.chats.length));
    setText("ov-txt-auth", ts.authState);
    setText("ov-txt-seen", ts.lastSeenAtIso ?? "Never");
    setText("ov-txt-queued", String(ts.queuedEvents));
    setText("btn-ov-txt-pause", ts.syncSettings.localCapturePaused ? "Resume" : "Pause");
    setText("btn-txt-pause", ts.syncSettings.localCapturePaused ? "Resume Sync" : "Pause Sync");

    setText("txt-m-auth", ts.authState);
    setText("txt-m-account", ts.accountLabel ?? "Not linked");
    setText("txt-m-fda", ts.fdaStatus);
    setText("txt-m-contacts", ts.contactsStatus);
    setText("txt-m-seen", ts.lastSeenAtIso ?? "Never");
    setText("txt-m-queued", String(ts.queuedEvents));

    setVisible(document.getElementById("txt-takeover-banner"), ts.takeoverDisplaced);
    setVisible(document.getElementById("txt-schema-banner"), !ts.schemaSupported);
    setVisible(document.getElementById("txt-fda-banner"), ts.fdaStatus !== "granted");

    const fdaBadge = document.getElementById("txt-fda-badge");
    if (fdaBadge) {
      fdaBadge.textContent = ts.fdaStatus;
      fdaBadge.setAttribute("data-status", ts.fdaStatus);
    }
    const cBadge = document.getElementById("txt-contacts-badge");
    if (cBadge) {
      cBadge.textContent = ts.contactsStatus;
      cBadge.setAttribute("data-status", ts.contactsStatus);
    }

    const txtModeSel = document.getElementById("select-txt-filter-mode") as HTMLSelectElement | null;
    if (txtModeSel) txtModeSel.value = ts.localFilterMode;
    setText("txt-policy-meta", `Server filter mode: ${ts.serverFilterMode ?? "not synced"}`);

    renderChatList(
      "txt-chat-list",
      ts.chats,
      txtSearch,
      (id, excl) => void bridge.textingToggleChatExcluded(id, excl).then(render),
      (id, en) => void bridge.textingToggleChatAttachments(id, en).then(render),
    );
  } else {
    if (ovTxtBadge) {
      ovTxtBadge.textContent = "macOS only";
      ovTxtBadge.setAttribute("data-status", "paused");
    }
    (document.getElementById("btn-ov-txt-signin") as HTMLButtonElement).disabled = true;
    (document.getElementById("btn-ov-txt-pause") as HTMLButtonElement).disabled = true;
  }

  // WhatsApp channel
  const ws = state.whatsapp.state;
  const navDotWa = document.getElementById("nav-dot-whatsapp");
  const ovWaBadge = document.getElementById("ov-wa-badge");
  const waBadge = document.getElementById("wa-badge");
  if (ws) {
    if (navDotWa) navDotWa.setAttribute("data-status", ws.shellStatus);
    if (ovWaBadge) {
      ovWaBadge.textContent = ws.shellStatus;
      ovWaBadge.setAttribute("data-status", ws.shellStatus);
    }
    if (waBadge) {
      waBadge.textContent = ws.shellStatus;
      waBadge.setAttribute("data-status", ws.shellStatus);
    }
    setText("nav-count-whatsapp", String(ws.chats.length));
    setText("ov-wa-auth", ws.authState);
    setText("ov-wa-seen", ws.lastSeenAtIso ?? "Never");
    setText("ov-wa-queued", String(ws.queuedEvents));
    setText("btn-ov-wa-pause", ws.syncSettings.localCapturePaused ? "Resume" : "Pause");
    setText("btn-wa-pause", ws.syncSettings.localCapturePaused ? "Resume Sync" : "Pause Sync");

    setText("wa-m-auth", ws.authState);
    setText("wa-m-account", ws.accountLabel ?? "Not paired");
    setText("wa-m-pairing", ws.pairingState);
    setText("wa-m-seen", ws.lastSeenAtIso ?? "Never");
    setText("wa-m-queued", String(ws.queuedEvents));

    setVisible(document.getElementById("wa-takeover-banner"), ws.takeoverDisplaced);
    setVisible(document.getElementById("wa-risk-gate"), !ws.riskDisclosure.accepted);
    setText(
      "wa-pairing-note",
      ws.riskDisclosure.accepted
        ? "Generate a QR code or request a phone-number pairing code."
        : "Accept the account-risk disclosure above before pairing.",
    );

    const qrImg = document.getElementById("wa-qr-img") as HTMLImageElement | null;
    if (qrImg && ws.qrDataUrl) qrImg.src = ws.qrDataUrl;
    setVisible(document.getElementById("wa-qr-box"), Boolean(ws.qrDataUrl));
    setText("wa-code-val", ws.pairingCode ?? "");
    setVisible(document.getElementById("wa-code-box"), Boolean(ws.pairingCode));

    const waModeSel = document.getElementById("select-wa-filter-mode") as HTMLSelectElement | null;
    if (waModeSel) waModeSel.value = ws.localFilterMode;
    setText("wa-policy-meta", `Server filter mode: ${ws.serverFilterMode ?? "not synced"}`);

    renderChatList(
      "wa-chat-list",
      ws.chats,
      waSearch,
      (id, excl) => void bridge.whatsappToggleChatExcluded(id, excl).then(render),
      (id, en) => void bridge.whatsappToggleChatAttachments(id, en).then(render),
    );
  }

  // Updates
  setText(
    "updater-status-text",
    `Status: ${state.updaterStatus.state}${state.updaterStatus.version ? ` (v${state.updaterStatus.version})` : ""}`,
  );
  setVisible(document.getElementById("btn-download-update"), state.updaterStatus.state === "available");
  setVisible(document.getElementById("btn-quit-install"), state.updaterStatus.state === "downloaded");
}

function wireEvents(): void {
  document.querySelectorAll<HTMLElement>("[data-nav]").forEach((btn) => {
    btn.addEventListener("click", () => {
      setActiveView(btn.dataset.nav as DesktopNavView);
    });
  });
  document.querySelectorAll<HTMLElement>("[data-goto]").forEach((btn) => {
    btn.addEventListener("click", () => {
      setActiveView(btn.dataset.goto as DesktopNavView);
    });
  });

  // Overview
  document.getElementById("btn-ov-txt-signin")?.addEventListener("click", () => {
    void bridge.textingSignInMnevie().then(render);
  });
  document.getElementById("btn-ov-txt-pause")?.addEventListener("click", () => {
    const paused = currentState?.texting.state?.syncSettings.localCapturePaused;
    void (paused ? bridge.textingResumeCapture() : bridge.textingPauseCapture()).then(render);
  });
  document.getElementById("btn-ov-wa-signin")?.addEventListener("click", () => {
    void bridge.whatsappSignInMnevie().then(render);
  });
  document.getElementById("btn-ov-wa-pause")?.addEventListener("click", () => {
    const paused = currentState?.whatsapp.state?.syncSettings.localCapturePaused;
    void (paused ? bridge.whatsappResumeCapture() : bridge.whatsappPauseCapture()).then(render);
  });

  // Texting
  document.getElementById("btn-txt-signin")?.addEventListener("click", () => void bridge.textingSignInMnevie().then(render));
  document.getElementById("btn-txt-pause")?.addEventListener("click", () => {
    const paused = currentState?.texting.state?.syncSettings.localCapturePaused;
    void (paused ? bridge.textingResumeCapture() : bridge.textingPauseCapture()).then(render);
  });
  document.getElementById("btn-txt-takeover")?.addEventListener("click", () => void bridge.textingTakeOverHere().then(render));
  document.getElementById("btn-txt-open-fda")?.addEventListener("click", () => void bridge.textingOpenFullDiskAccessSettings());
  document.getElementById("btn-txt-banner-open-fda")?.addEventListener("click", () => void bridge.textingOpenFullDiskAccessSettings());
  document.getElementById("btn-txt-recheck-fda")?.addEventListener("click", () => void bridge.textingProbeFullDiskAccess().then(render));
  document.getElementById("btn-txt-banner-recheck-fda")?.addEventListener("click", () => void bridge.textingProbeFullDiskAccess().then(render));
  document.getElementById("btn-txt-request-contacts")?.addEventListener("click", () => void bridge.textingRequestContactsAccess().then(render));
  document.getElementById("btn-txt-open-contacts")?.addEventListener("click", () => void bridge.textingOpenContactsSettings());
  document.getElementById("btn-txt-skip-contacts")?.addEventListener("click", () => void bridge.textingSkipContacts().then(render));
  document.getElementById("btn-txt-save-window")?.addEventListener("click", () => {
    const backfill = (document.getElementById("txt-radio-backfill") as HTMLInputElement).checked;
    const days = Number((document.getElementById("txt-select-days") as HTMLSelectElement).value);
    void bridge.textingSetSyncSettings({ mode: backfill ? "backfill" : "live", backfillDays: days }).then(render);
  });
  document.getElementById("btn-txt-disconnect-ask")?.addEventListener("click", () => setVisible(document.getElementById("txt-disconnect-confirm"), true));
  document.getElementById("btn-txt-disconnect-no")?.addEventListener("click", () => setVisible(document.getElementById("txt-disconnect-confirm"), false));
  document.getElementById("btn-txt-disconnect-yes")?.addEventListener("click", () => {
    setVisible(document.getElementById("txt-disconnect-confirm"), false);
    void bridge.textingDisconnectAndUnlink().then(render);
  });

  // Texting Filters
  document.getElementById("input-txt-search")?.addEventListener("input", (e) => {
    txtSearch = (e.target as HTMLInputElement).value;
    if (currentState) render(currentState);
  });
  document.getElementById("select-txt-filter-mode")?.addEventListener("change", (e) => {
    const mode = (e.target as HTMLSelectElement).value as "opt_out" | "opt_in";
    void bridge.textingSetLocalFilterMode(mode).then(render);
  });
  document.getElementById("btn-txt-refresh-chats")?.addEventListener("click", () => void bridge.textingRefreshChats().then(render));
  document.getElementById("btn-txt-refresh-policy")?.addEventListener("click", () => void bridge.textingRefreshPolicy().then(render));
  document.getElementById("btn-txt-web-settings")?.addEventListener("click", () => void bridge.openWebChannelSettings());

  // WhatsApp
  document.getElementById("btn-wa-signin")?.addEventListener("click", () => void bridge.whatsappSignInMnevie().then(render));
  document.getElementById("btn-wa-pause")?.addEventListener("click", () => {
    const paused = currentState?.whatsapp.state?.syncSettings.localCapturePaused;
    void (paused ? bridge.whatsappResumeCapture() : bridge.whatsappPauseCapture()).then(render);
  });
  document.getElementById("btn-wa-relink")?.addEventListener("click", () => void bridge.whatsappRelink().then(render));
  document.getElementById("btn-wa-takeover")?.addEventListener("click", () => void bridge.whatsappTakeOverHere().then(render));
  document.getElementById("chk-wa-risk")?.addEventListener("change", (e) => {
    (document.getElementById("btn-wa-accept-risk") as HTMLButtonElement).disabled = !(e.target as HTMLInputElement).checked;
  });
  document.getElementById("btn-wa-accept-risk")?.addEventListener("click", () => void bridge.whatsappAcceptRiskDisclosure().then(render));
  document.getElementById("btn-wa-start-qr")?.addEventListener("click", () => void bridge.whatsappStartPairing({ pairingCodeMode: false }).then(render));
  document.getElementById("btn-wa-pair-code")?.addEventListener("click", () => {
    const phone = (document.getElementById("input-wa-phone") as HTMLInputElement).value.trim();
    if (!phone) return;
    void bridge.whatsappRequestPairingCode(phone).then((res) => render(res.state));
  });
  document.getElementById("btn-wa-save-window")?.addEventListener("click", () => {
    const backfill = (document.getElementById("wa-radio-backfill") as HTMLInputElement).checked;
    const days = Number((document.getElementById("wa-select-days") as HTMLSelectElement).value);
    void bridge.whatsappSetSyncSettings({ mode: backfill ? "backfill" : "live", backfillDays: days }).then(render);
  });
  document.getElementById("btn-wa-disconnect-ask")?.addEventListener("click", () => setVisible(document.getElementById("wa-disconnect-confirm"), true));
  document.getElementById("btn-wa-disconnect-no")?.addEventListener("click", () => setVisible(document.getElementById("wa-disconnect-confirm"), false));
  document.getElementById("btn-wa-disconnect-yes")?.addEventListener("click", () => {
    setVisible(document.getElementById("wa-disconnect-confirm"), false);
    void bridge.whatsappDisconnectAndUnlink().then(render);
  });

  // WhatsApp Filters
  document.getElementById("input-wa-search")?.addEventListener("input", (e) => {
    waSearch = (e.target as HTMLInputElement).value;
    if (currentState) render(currentState);
  });
  document.getElementById("select-wa-filter-mode")?.addEventListener("change", (e) => {
    const mode = (e.target as HTMLSelectElement).value as "opt_out" | "opt_in";
    void bridge.whatsappSetLocalFilterMode(mode).then(render);
  });
  document.getElementById("btn-wa-refresh-policy")?.addEventListener("click", () => void bridge.whatsappRefreshPolicy().then(render));
  document.getElementById("btn-wa-web-settings")?.addEventListener("click", () => void bridge.openWebChannelSettings());

  // Updates & Diagnostics
  document.getElementById("btn-check-updates")?.addEventListener("click", () => void bridge.checkForUpdates().then(render));
  document.getElementById("btn-download-update")?.addEventListener("click", () => void bridge.downloadAndInstallUpdate().then(render));
  document.getElementById("btn-quit-install")?.addEventListener("click", () => void bridge.quitAndInstallUpdate());
  document.getElementById("btn-export-diag")?.addEventListener("click", () => {
    const scope = (document.getElementById("select-diag-scope") as HTMLSelectElement).value as DesktopDiagnosticsScope;
    void bridge.exportDiagnostics(scope).then((res) => {
      lastDiagJson = JSON.stringify(res.snapshot, null, 2);
      setText("diag-file-path", `Saved to: ${res.filePath}`);
      setText("diag-preview", lastDiagJson);
      (document.getElementById("btn-copy-diag") as HTMLButtonElement).disabled = false;
    });
  });
  document.getElementById("btn-copy-diag")?.addEventListener("click", () => {
    if (lastDiagJson && navigator.clipboard) {
      void navigator.clipboard.writeText(lastDiagJson);
    }
  });
}

wireEvents();
bridge.onStateChanged(render);
bridge.onNavigateView(setActiveView);
void bridge.getState().then(render);
