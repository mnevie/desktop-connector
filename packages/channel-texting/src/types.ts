import type { SanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import type { UpdaterStatusEvent } from "@mnevie/connector-kit/platform";
import type { ConnectorShellStatus } from "@mnevie/connector-kit/shell";

export type ContactsPermissionStatus =
  | "authorized"
  | "denied"
  | "restricted"
  | "not_determined"
  | "skipped"
  | "unavailable";

export type ControlWindowTab = "overview" | "onboarding" | "chats" | "diagnostics";

export type FdaStatus =
  | "granted"
  | "full_disk_access_denied"
  | "chat_db_not_found"
  | "chat_db_invalid"
  | "database_busy"
  | "database_corrupt"
  | "unknown";

export interface SyncSettingsState {
  mode: "live" | "backfill";
  backfillDays: number;
  localCapturePaused: boolean;
}

export interface ContactsOnboardingState {
  skipped: boolean;
  lastStatus: ContactsPermissionStatus;
  promptedAtIso: string | null;
}

export interface ChatListItemView {
  externalId: string;
  type: "direct" | "group";
  title: string | null;
  lastActivityIso: string;
  localExcluded: boolean;
  serverExcluded: boolean;
  effectiveExcluded: boolean;
  localAttachmentsEnabled: boolean;
  localAttachmentsDisabled: boolean;
  serverAttachmentsEnabled: boolean;
  effectiveAttachmentsEnabled: boolean;
}

export interface TextingControlUiState {
  clientVersion: string;
  shellStatus: ConnectorShellStatus;
  statusDetail: string | null;
  accountLabel: string | null;
  authState:
    | "signed_out"
    | "authenticated"
    | "requires_reconnect"
    | "revoked"
    | "takeover_displaced";
  installationId: string | null;
  deviceKey: string;
  generation: number;
  queuedEvents: number;
  queueAgeSec: number;
  fdaStatus: FdaStatus;
  fdaSettingsUrl: string;
  schemaSupported: boolean;
  schemaFamily: string | null;
  schemaErrorReason: string | null;
  contactsStatus: ContactsPermissionStatus;
  contactsSkipped: boolean;
  contactsCount: number;
  contactsSettingsUrl: string;
  syncSettings: SyncSettingsState;
  localFilterMode: "opt_out" | "opt_in";
  serverFilterMode: "opt_out" | "opt_in" | null;
  lastSeenAtIso: string | null;
  offlineSinceIso: string | null;
  offlineDurationSec: number;
  offlineNudgeActive: boolean;
  wiped: boolean;
  takeoverDisplaced: boolean;
  updateRequiredMinVersion: string | null;
  updaterStatus: UpdaterStatusEvent;
  lastPolicySyncAtIso: string | null;
  chats: ChatListItemView[];
  lastError: string | null;
  webChannelSettingsUrl: string;
}

export interface ExportDiagnosticsResult {
  snapshot: SanitizedDiagnosticsSnapshot;
  filePath: string;
}

export interface MnevieTextingBridge {
  getState(): Promise<TextingControlUiState>;
  onStateChanged(listener: (state: TextingControlUiState) => void): () => void;
  onNavigateTab(listener: (tab: ControlWindowTab) => void): () => void;
  probeFullDiskAccess(): Promise<TextingControlUiState>;
  openFullDiskAccessSettings(): Promise<void>;
  requestContactsAccess(): Promise<TextingControlUiState>;
  openContactsSettings(): Promise<void>;
  skipContacts(): Promise<TextingControlUiState>;
  signInMnevie(): Promise<TextingControlUiState>;
  takeOverHere(): Promise<TextingControlUiState>;
  setSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<TextingControlUiState>;
  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<TextingControlUiState>;
  toggleChatExcluded(externalId: string, excluded: boolean): Promise<TextingControlUiState>;
  toggleChatAttachments(externalId: string, enabled: boolean): Promise<TextingControlUiState>;
  refreshChats(): Promise<TextingControlUiState>;
  refreshPolicy(): Promise<TextingControlUiState>;
  pauseCapture(): Promise<TextingControlUiState>;
  resumeCapture(): Promise<TextingControlUiState>;
  disconnectAndUnlink(): Promise<TextingControlUiState>;
  checkForUpdates(): Promise<TextingControlUiState>;
  downloadAndInstallUpdate(): Promise<TextingControlUiState>;
  quitAndInstallUpdate(): Promise<void>;
  exportDiagnostics(): Promise<ExportDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;
}
