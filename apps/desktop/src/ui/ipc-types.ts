import type {
  ExportDiagnosticsResult as TextingDiagnosticsResult,
  TextingControlUiState,
} from "@mnevie/channel-texting";
import type {
  RequestPairingCodeResult as WhatsAppPairingCodeResult,
  WhatsAppControlUiState,
} from "@mnevie/channel-whatsapp";
import type { PlatformKind, UpdaterStatusEvent } from "@mnevie/connector-kit/platform";

export type DesktopNavView =
  | "overview"
  | "texting"
  | "texting-filters"
  | "whatsapp"
  | "whatsapp-filters"
  | "diagnostics";

export type DesktopDiagnosticsScope = "all" | "texting" | "whatsapp";

export interface DesktopChannelSlot<TState> {
  available: boolean;
  unavailableReason: string | null;
  state: TState | null;
}

export interface DesktopControlUiState {
  appName: string;
  appVersion: string;
  platform: PlatformKind;
  updaterStatus: UpdaterStatusEvent;
  texting: DesktopChannelSlot<TextingControlUiState>;
  whatsapp: DesktopChannelSlot<WhatsAppControlUiState>;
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
    channels: {
      texting?: TextingDiagnosticsResult["snapshot"];
      whatsapp?: TextingDiagnosticsResult["snapshot"];
    };
  };
}

export interface MnevieDesktopBridge {
  getState(): Promise<DesktopControlUiState>;
  onStateChanged(listener: (state: DesktopControlUiState) => void): () => void;
  onNavigateView(listener: (view: DesktopNavView) => void): () => void;

  // App-wide controls
  checkForUpdates(): Promise<DesktopControlUiState>;
  downloadAndInstallUpdate(): Promise<DesktopControlUiState>;
  quitAndInstallUpdate(): Promise<void>;
  exportDiagnostics(scope: DesktopDiagnosticsScope): Promise<ExportDesktopDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;

  // Apple Messages (Texting) controls
  textingProbeFullDiskAccess(): Promise<DesktopControlUiState>;
  textingOpenFullDiskAccessSettings(): Promise<void>;
  textingRequestContactsAccess(): Promise<DesktopControlUiState>;
  textingOpenContactsSettings(): Promise<void>;
  textingSkipContacts(): Promise<DesktopControlUiState>;
  textingSignInMnevie(): Promise<DesktopControlUiState>;
  textingTakeOverHere(): Promise<DesktopControlUiState>;
  textingSetSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<DesktopControlUiState>;
  textingSetLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<DesktopControlUiState>;
  textingToggleChatExcluded(externalId: string, excluded: boolean): Promise<DesktopControlUiState>;
  textingToggleChatAttachments(externalId: string, enabled: boolean): Promise<DesktopControlUiState>;
  textingRefreshChats(): Promise<DesktopControlUiState>;
  textingRefreshPolicy(): Promise<DesktopControlUiState>;
  textingPauseCapture(): Promise<DesktopControlUiState>;
  textingResumeCapture(): Promise<DesktopControlUiState>;
  textingDisconnectAndUnlink(): Promise<DesktopControlUiState>;

  // WhatsApp controls
  whatsappAcceptRiskDisclosure(): Promise<DesktopControlUiState>;
  whatsappSignInMnevie(): Promise<DesktopControlUiState>;
  whatsappStartPairing(options?: { pairingCodeMode?: boolean }): Promise<DesktopControlUiState>;
  whatsappRequestPairingCode(phoneNumber: string): Promise<{
    code: string;
    state: DesktopControlUiState;
  }>;
  whatsappRelink(): Promise<DesktopControlUiState>;
  whatsappSetSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<DesktopControlUiState>;
  whatsappSetLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<DesktopControlUiState>;
  whatsappToggleChatExcluded(externalId: string, excluded: boolean): Promise<DesktopControlUiState>;
  whatsappToggleChatAttachments(externalId: string, enabled: boolean): Promise<DesktopControlUiState>;
  whatsappRefreshPolicy(): Promise<DesktopControlUiState>;
  whatsappPauseCapture(): Promise<DesktopControlUiState>;
  whatsappResumeCapture(): Promise<DesktopControlUiState>;
  whatsappDisconnectAndUnlink(): Promise<DesktopControlUiState>;
  whatsappTakeOverHere(): Promise<DesktopControlUiState>;
}

export type { WhatsAppPairingCodeResult };
