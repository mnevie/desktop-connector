import { contextBridge, ipcRenderer } from "electron";
import type {
  ConnectorActionResult,
  ConnectorDirection,
} from "@mnevie/connector-core/ui";
import type {
  AddDestinationInput,
  AddDestinationResult,
  AppUiState,
  DesktopDiagnosticsScope,
  DesktopNavView,
  DestinationCatalogItem,
  ExportDesktopDiagnosticsResult,
  MessagingConnectorBridge,
} from "./ipc-types.js";

const bridge: MessagingConnectorBridge = {
  getState: () => ipcRenderer.invoke("mc:get-state") as Promise<AppUiState>,
  onStateChanged: (listener) => {
    const wrapped = (_event: unknown, state: AppUiState) => listener(state);
    ipcRenderer.on("mc:state", wrapped);
    return () => ipcRenderer.off("mc:state", wrapped);
  },
  onNavigateView: (listener) => {
    const wrapped = (_event: unknown, view: DesktopNavView) => listener(view);
    ipcRenderer.on("mc:navigate-view", wrapped);
    return () => ipcRenderer.off("mc:navigate-view", wrapped);
  },

  invokeAction: (
    direction: ConnectorDirection,
    connectorId: string,
    actionId: string,
    payload?: Record<string, unknown>,
  ) =>
    ipcRenderer.invoke(
      "mc:invoke-action",
      direction,
      connectorId,
      actionId,
      payload,
    ) as Promise<ConnectorActionResult>,

  filters: {
    setMode: (connectorId, mode) =>
      ipcRenderer.invoke("mc:filters:set-mode", connectorId, mode) as Promise<AppUiState>,
    toggleExcluded: (connectorId, externalId, excluded) =>
      ipcRenderer.invoke(
        "mc:filters:toggle-excluded",
        connectorId,
        externalId,
        excluded,
      ) as Promise<AppUiState>,
    toggleAttachments: (connectorId, externalId, enabled) =>
      ipcRenderer.invoke(
        "mc:filters:toggle-attachments",
        connectorId,
        externalId,
        enabled,
      ) as Promise<AppUiState>,
    refreshChats: (connectorId) =>
      ipcRenderer.invoke("mc:filters:refresh-chats", connectorId) as Promise<AppUiState>,
  },

  routes: {
    setEnabled: (incomingId, outgoingId, enabled) =>
      ipcRenderer.invoke(
        "mc:routes:set-enabled",
        incomingId,
        outgoingId,
        enabled,
      ) as Promise<AppUiState>,
  },

  destinations: {
    listCatalog: () =>
      ipcRenderer.invoke("mc:destinations:list-catalog") as Promise<
        readonly DestinationCatalogItem[]
      >,
    addDestination: (input: AddDestinationInput) =>
      ipcRenderer.invoke("mc:destinations:add", input) as Promise<AddDestinationResult>,
  },

  checkForUpdates: () =>
    ipcRenderer.invoke("mc:app:check-updates") as Promise<AppUiState>,
  downloadAndInstallUpdate: () =>
    ipcRenderer.invoke("mc:app:download-update") as Promise<AppUiState>,
  quitAndInstallUpdate: () =>
    ipcRenderer.invoke("mc:app:quit-install-update") as Promise<void>,
  exportDiagnostics: (scope: DesktopDiagnosticsScope) =>
    ipcRenderer.invoke(
      "mc:app:export-diagnostics",
      scope,
    ) as Promise<ExportDesktopDiagnosticsResult>,
};

contextBridge.exposeInMainWorld("messagingConnector", bridge);
