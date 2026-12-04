import type { SanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import type {
  AppPaths,
  NotificationAdapter,
  PermissionAdapter,
  PlatformInfo,
  PlatformKind,
  SecretStore,
  UpdaterAdapter,
} from "@mnevie/connector-kit/platform";
import type { IngestEvent } from "@mnevie/ingestion-protocol";
import type {
  ConnectorActionResult,
  ConnectorPluginManifest,
  ConnectorSnapshot,
  IncomingFilterState,
  PlatformKind as UiPlatformKind,
} from "./ui-types.js";

type AssertExactType<T, U> =
  (<G>() => G extends T ? 1 : 2) extends <G>() => G extends U ? 1 : 2 ? true : never;
const _platformKindMatchesConnectorKit: AssertExactType<UiPlatformKind, PlatformKind> = true;
void _platformKindMatchesConnectorKit;

export interface ConnectorPluginLogger {
  info(code: string, meta?: Record<string, string | number | boolean>): void;
  warn(code: string, meta?: Record<string, string | number | boolean>): void;
  error(code: string, err?: unknown): void;
}

export interface ConnectorPluginContext<TConfig = Record<string, unknown>> {
  readonly connectorId: string;
  readonly appName: string;
  readonly appVersion: string;
  readonly platform: PlatformKind;
  readonly platformInfo: PlatformInfo;
  readonly config: TConfig;
  /** Isolated directory tree: incoming/<id>/ or outgoing/<id>/ */
  readonly paths: AppPaths;
  /** Isolated OS keychain / safeStorage namespace for this plugin only. */
  readonly secretStore: SecretStore;
  readonly permissions: PermissionAdapter;
  readonly notifications: NotificationAdapter;
  readonly updater: UpdaterAdapter;
  openExternalUrl(url: string): Promise<void>;
  /** Content-free structured logger (never logs message bodies or secrets). */
  logger: ConnectorPluginLogger;
  onError(err: unknown): void;
}

export interface LocalAttachmentHandle {
  attachmentId: string;
  fileName?: string;
  mimeType?: string;
  sizeBytes?: number;
  /** Lazily reads bytes when an Outgoing plugin needs to upload it. */
  readBytes(): Promise<Uint8Array>;
  localPath?: string;
}

export interface NormalizedIncomingEvent {
  /** Matches IncomingConnectorPlugin.manifest.id */
  sourceId: string;
  /** Canonical event envelope (supports imessage, sms, rcs, whatsapp, edits, reactions). */
  event: IngestEvent;
  attachments?: readonly LocalAttachmentHandle[];
  receivedAtIso: string;
}

export interface IncomingChatFilterApi {
  getFilterState(): IncomingFilterState;
  setFilterMode(mode: "opt_out" | "opt_in"): Promise<void>;
  toggleChatExcluded(externalId: string, excluded: boolean): Promise<void>;
  toggleChatAttachments(externalId: string, enabled: boolean): Promise<void>;
  refreshChats(): Promise<void>;
}

export interface IncomingConnectorInstance {
  start(): Promise<void>;
  stop(): Promise<void>;
  getSnapshot(): ConnectorSnapshot;
  onStateChanged(listener: (snapshot: ConnectorSnapshot) => void): () => void;
  onEvents(
    listener: (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>,
  ): () => void;
  invokeAction(
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult>;
  /** Present when manifest.capabilities.chatFilters === true */
  readonly filters?: IncomingChatFilterApi;
  exportDiagnostics?(): Promise<SanitizedDiagnosticsSnapshot>;
}

export interface IncomingConnectorPlugin<TConfig = Record<string, unknown>> {
  readonly manifest: ConnectorPluginManifest & { direction: "incoming" };
  create(ctx: ConnectorPluginContext<TConfig>): Promise<IncomingConnectorInstance>;
}

export interface OutgoingSourceRegistration {
  id: string;
  displayName: string;
  /** e.g. "apple-messages", "whatsapp", "google-messages" */
  kind: string;
}

export interface OutgoingConnectorInstance {
  start(): Promise<void>;
  stop(): Promise<void>;
  /**
   * Called by DesktopHostService for each enabled incoming source.
   * Allows single-OAuth sinks like Mnevie to provision per-source installationIds & spools.
   */
  registerSource?(source: OutgoingSourceRegistration): Promise<void>;
  /** Enqueues/delivers normalized events from a specific incoming source. */
  ingest(sourceId: string, events: readonly NormalizedIncomingEvent[]): Promise<void>;
  getSnapshot(): ConnectorSnapshot;
  onStateChanged(listener: (snapshot: ConnectorSnapshot) => void): () => void;
  invokeAction(
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult>;
  exportDiagnostics?(): Promise<SanitizedDiagnosticsSnapshot>;
}

export interface OutgoingConnectorPlugin<TConfig = Record<string, unknown>> {
  readonly manifest: ConnectorPluginManifest & { direction: "outgoing" };
  create(ctx: ConnectorPluginContext<TConfig>): Promise<OutgoingConnectorInstance>;
}

export type ConnectorPlugin<TConfig = Record<string, unknown>> =
  | IncomingConnectorPlugin<TConfig>
  | OutgoingConnectorPlugin<TConfig>;
