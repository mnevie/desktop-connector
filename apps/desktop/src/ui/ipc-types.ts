import type {
  ConnectorActionResult,
  ConnectorDirection,
  ConnectorPluginManifest,
  ConnectorSnapshot,
  IncomingFilterState,
  PlatformKind,
  RouteStatusView,
} from "@mnevie/connector-core/ui";
import type { SanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import type { UpdaterStatusEvent } from "@mnevie/connector-kit/platform";

export type DesktopNavView =
  | { kind: "overview" }
  | { kind: "connector"; direction: ConnectorDirection; id: string }
  | { kind: "filters"; id: string }
  | { kind: "add-destination" }
  | { kind: "diagnostics" };

export interface DestinationCatalogItem {
  id: string;
  package: string;
  displayName: string;
  subtitle: string;
  platforms: readonly PlatformKind[];
  available: boolean;
  unavailableReason: string | null;
  configSchema: Record<string, unknown>;
  defaultConfig: Record<string, unknown>;
  currentConfig: Record<string, unknown>;
}

export interface AddDestinationInput {
  id: string;
  config?: Record<string, unknown>;
}

export interface AddDestinationResult {
  ok: boolean;
  state: AppUiState;
  errorCode?: string;
  errorMessage?: string;
}

export type DesktopDiagnosticsScope = string;

export interface ConnectorSlotState {
  manifest: ConnectorPluginManifest;
  enabled: boolean;
  available: boolean;
  unavailableReason: string | null;
  snapshot: ConnectorSnapshot | null;
  filterState?: IncomingFilterState | null;
}

export interface AppUiState {
  appName: string;
  appVersion: string;
  platform: PlatformKind;
  updaterStatus: UpdaterStatusEvent;
  incoming: readonly ConnectorSlotState[];
  outgoing: readonly ConnectorSlotState[];
  routes: readonly RouteStatusView[];
  lastError: string | null;
}

export interface ExportDesktopDiagnosticsResult {
  scope: DesktopDiagnosticsScope;
  filePath: string;
  snapshot: {
    appName: string;
    appVersion: string;
    platform: PlatformKind;
    exportedAtIso: string;
    incoming: Record<string, SanitizedDiagnosticsSnapshot>;
    outgoing: Record<string, SanitizedDiagnosticsSnapshot>;
  };
}

export interface MessagingConnectorBridge {
  getState(): Promise<AppUiState>;
  onStateChanged(listener: (state: AppUiState) => void): () => void;
  onNavigateView(listener: (view: DesktopNavView) => void): () => void;

  invokeAction(
    direction: ConnectorDirection,
    connectorId: string,
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult>;

  filters: {
    setMode(connectorId: string, mode: "opt_out" | "opt_in"): Promise<AppUiState>;
    toggleExcluded(
      connectorId: string,
      externalId: string,
      excluded: boolean,
    ): Promise<AppUiState>;
    toggleAttachments(
      connectorId: string,
      externalId: string,
      enabled: boolean,
    ): Promise<AppUiState>;
    refreshChats(connectorId: string): Promise<AppUiState>;
  };

  routes: {
    setEnabled(incomingId: string, outgoingId: string, enabled: boolean): Promise<AppUiState>;
  };

  destinations?: {
    listCatalog(): Promise<readonly DestinationCatalogItem[]>;
    addDestination(input: AddDestinationInput): Promise<AddDestinationResult>;
  };

  checkForUpdates(): Promise<AppUiState>;
  downloadAndInstallUpdate(): Promise<AppUiState>;
  quitAndInstallUpdate(): Promise<void>;
  exportDiagnostics(scope: DesktopDiagnosticsScope): Promise<ExportDesktopDiagnosticsResult>;
}
