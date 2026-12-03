import { contextBridge, ipcRenderer } from "electron";
import type {
  DesktopControlUiState,
  DesktopDiagnosticsScope,
  DesktopNavView,
  ExportDesktopDiagnosticsResult,
  MnevieDesktopBridge,
} from "./ipc-types.js";

const bridge: MnevieDesktopBridge = {
  getState: () => ipcRenderer.invoke("desktop:get-state") as Promise<DesktopControlUiState>,
  onStateChanged: (listener) => {
    const wrapped = (_event: unknown, state: DesktopControlUiState) => listener(state);
    ipcRenderer.on("desktop:state", wrapped);
    return () => ipcRenderer.off("desktop:state", wrapped);
  },
  onNavigateView: (listener) => {
    const wrapped = (_event: unknown, view: DesktopNavView) => listener(view);
    ipcRenderer.on("desktop:navigate-view", wrapped);
    return () => ipcRenderer.off("desktop:navigate-view", wrapped);
  },

  checkForUpdates: () =>
    ipcRenderer.invoke("desktop:app:check-updates") as Promise<DesktopControlUiState>,
  downloadAndInstallUpdate: () =>
    ipcRenderer.invoke("desktop:app:download-update") as Promise<DesktopControlUiState>,
  quitAndInstallUpdate: () =>
    ipcRenderer.invoke("desktop:app:quit-install-update") as Promise<void>,
  exportDiagnostics: (scope: DesktopDiagnosticsScope) =>
    ipcRenderer.invoke("desktop:app:export-diagnostics", scope) as Promise<ExportDesktopDiagnosticsResult>,
  openWebChannelSettings: () =>
    ipcRenderer.invoke("desktop:app:open-web-settings") as Promise<void>,

  textingProbeFullDiskAccess: () =>
    ipcRenderer.invoke("desktop:texting:probe-fda") as Promise<DesktopControlUiState>,
  textingOpenFullDiskAccessSettings: () =>
    ipcRenderer.invoke("desktop:texting:open-fda-settings") as Promise<void>,
  textingRequestContactsAccess: () =>
    ipcRenderer.invoke("desktop:texting:request-contacts") as Promise<DesktopControlUiState>,
  textingOpenContactsSettings: () =>
    ipcRenderer.invoke("desktop:texting:open-contacts-settings") as Promise<void>,
  textingSkipContacts: () =>
    ipcRenderer.invoke("desktop:texting:skip-contacts") as Promise<DesktopControlUiState>,
  textingSignInMnevie: () =>
    ipcRenderer.invoke("desktop:texting:sign-in") as Promise<DesktopControlUiState>,
  textingTakeOverHere: () =>
    ipcRenderer.invoke("desktop:texting:takeover-here") as Promise<DesktopControlUiState>,
  textingSetSyncSettings: (input) =>
    ipcRenderer.invoke("desktop:texting:set-sync-settings", input) as Promise<DesktopControlUiState>,
  textingSetLocalFilterMode: (filterMode) =>
    ipcRenderer.invoke("desktop:texting:set-local-filter-mode", filterMode) as Promise<DesktopControlUiState>,
  textingToggleChatExcluded: (externalId, excluded) =>
    ipcRenderer.invoke("desktop:texting:toggle-chat-excluded", externalId, excluded) as Promise<DesktopControlUiState>,
  textingToggleChatAttachments: (externalId, enabled) =>
    ipcRenderer.invoke("desktop:texting:toggle-chat-attachments", externalId, enabled) as Promise<DesktopControlUiState>,
  textingRefreshChats: () =>
    ipcRenderer.invoke("desktop:texting:refresh-chats") as Promise<DesktopControlUiState>,
  textingRefreshPolicy: () =>
    ipcRenderer.invoke("desktop:texting:refresh-policy") as Promise<DesktopControlUiState>,
  textingPauseCapture: () =>
    ipcRenderer.invoke("desktop:texting:pause-capture") as Promise<DesktopControlUiState>,
  textingResumeCapture: () =>
    ipcRenderer.invoke("desktop:texting:resume-capture") as Promise<DesktopControlUiState>,
  textingDisconnectAndUnlink: () =>
    ipcRenderer.invoke("desktop:texting:disconnect-unlink") as Promise<DesktopControlUiState>,

  whatsappAcceptRiskDisclosure: () =>
    ipcRenderer.invoke("desktop:whatsapp:accept-risk") as Promise<DesktopControlUiState>,
  whatsappSignInMnevie: () =>
    ipcRenderer.invoke("desktop:whatsapp:sign-in") as Promise<DesktopControlUiState>,
  whatsappStartPairing: (options) =>
    ipcRenderer.invoke("desktop:whatsapp:start-pairing", options) as Promise<DesktopControlUiState>,
  whatsappRequestPairingCode: (phoneNumber) =>
    ipcRenderer.invoke("desktop:whatsapp:request-pairing-code", phoneNumber) as Promise<{
      code: string;
      state: DesktopControlUiState;
    }>,
  whatsappRelink: () =>
    ipcRenderer.invoke("desktop:whatsapp:relink") as Promise<DesktopControlUiState>,
  whatsappSetSyncSettings: (input) =>
    ipcRenderer.invoke("desktop:whatsapp:set-sync-settings", input) as Promise<DesktopControlUiState>,
  whatsappSetLocalFilterMode: (filterMode) =>
    ipcRenderer.invoke("desktop:whatsapp:set-local-filter-mode", filterMode) as Promise<DesktopControlUiState>,
  whatsappToggleChatExcluded: (externalId, excluded) =>
    ipcRenderer.invoke("desktop:whatsapp:toggle-chat-excluded", externalId, excluded) as Promise<DesktopControlUiState>,
  whatsappToggleChatAttachments: (externalId, enabled) =>
    ipcRenderer.invoke("desktop:whatsapp:toggle-chat-attachments", externalId, enabled) as Promise<DesktopControlUiState>,
  whatsappRefreshPolicy: () =>
    ipcRenderer.invoke("desktop:whatsapp:refresh-policy") as Promise<DesktopControlUiState>,
  whatsappPauseCapture: () =>
    ipcRenderer.invoke("desktop:whatsapp:pause-capture") as Promise<DesktopControlUiState>,
  whatsappResumeCapture: () =>
    ipcRenderer.invoke("desktop:whatsapp:resume-capture") as Promise<DesktopControlUiState>,
  whatsappDisconnectAndUnlink: () =>
    ipcRenderer.invoke("desktop:whatsapp:disconnect-unlink") as Promise<DesktopControlUiState>,
  whatsappTakeOverHere: () =>
    ipcRenderer.invoke("desktop:whatsapp:takeover-here") as Promise<DesktopControlUiState>,
};

contextBridge.exposeInMainWorld("mnevieDesktop", bridge);
