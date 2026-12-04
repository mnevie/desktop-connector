import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  INGESTION_API_BASE_URL,
  type ConversationUpsertedEvent,
  type IngestEvent,
  type InstallationPolicyResponse,
} from "@mnevie/ingestion-protocol";
import {
  DEFAULT_AUTH_BASE_URL,
  OAuthPkceTokenProvider,
  PersonalTokenProvider,
  type TokenProvider,
} from "@mnevie/connector-kit/auth";
import {
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import {
  ElectronAutoUpdaterAdapter,
  createElectronPlatformAdapters,
  getPlatformInfo,
  getPlatformKind,
  isElectronRuntime,
  whenElectronReady,
  type ElectronUpdaterLike,
  type PlatformAdapters,
  type SecretStore,
  type TrayMenuItem,
  type UpdaterStatusEvent,
} from "@mnevie/connector-kit/platform";
import { ConnectorLifecycleRuntime } from "@mnevie/connector-kit/runtime";
import {
  createConnectorShell,
  type ConnectorShell,
  type ConnectorShellStatus,
} from "@mnevie/connector-kit/shell";
import {
  EncryptedConnectorStore,
  EncryptedDatabaseError,
} from "@mnevie/connector-kit/storage";
import {
  MacOsContactsAdapter,
  type ContactsLookupPort,
  type ContactsPermissionStatus,
} from "../contacts/contacts-adapter.js";
import {
  TextingToIngestMapper,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  extractTextingAttachmentDescriptors,
  formatMetadataSourceEventId,
  type SyncWindowConfig,
  type TextingAttachmentDescriptor,
} from "../mapper/texting-to-ingest.js";
import { resolveTextingEventAttachments } from "../media/texting-attachment-uploader.js";
import {
  ChatDbAccessError,
  ChatDbReader,
  ChatDbSchemaUnsupportedError,
  checkFullDiskAccess,
  getDefaultChatDbPath,
  unixMsToCocoaNanoseconds,
  type ChatDbChatRow,
  type FullDiskAccessProbeResult,
} from "../reader/chat-db-reader.js";
import type { VerifySchemaOptions } from "../reader/schema-guard.js";
import {
  MAX_CHAT_CATALOG_ENTRIES,
  OFFLINE_NUDGE_THRESHOLD_MS,
  TextingPrefsStore,
  normalizeTextingConversationId,
  type ChatCatalogEntry,
} from "../store/texting-prefs.js";
import { TextingSpoolStore } from "../store/texting-spool-store.js";
import type {
  ChatListItemView,
  ControlWindowTab,
  ExportDiagnosticsResult,
  FdaStatus,
  TextingControlUiState,
} from "../types.js";

export const TEXTING_CONNECTOR_APP_NAME = "Mnevie Texting Connector" as const;
export const TEXTING_CONNECTOR_APP_ID = "com.mnevie.texting-connector" as const;
export const TEXTING_CONNECTOR_CLIENT_ID = "mnevie-texting-connector" as const;
export const TEXTING_CONNECTOR_VERSION = "0.1.0" as const;
export const DEFAULT_UPDATE_FEED_URL =
  "https://github.com/mnevie/texting-connector/releases/latest/download" as const;
export const WEB_CHANNEL_SETTINGS_URL =
  "https://mnevie.com/settings/whatsapp-channels" as const;

export const TEXTING_SYNC_CURSOR_SCOPE = "texting_chat_db_v1" as const;
const DEFAULT_FDA_REPROBE_MS = 2_000;
const DEFAULT_POLL_INTERVAL_MS = 5_000;
const DEFAULT_RESYNC_INTERVAL_MS = 30_000;
const DEFAULT_WATCH_DEBOUNCE_MS = 200;
const CHAT_LIST_PAGE_SIZE = 500;

interface TextingSyncCursor {
  lastRowId: number;
  lastMutationCocoaRaw: number | null;
  connectedAtIso: string;
  initialSyncDone: boolean;
}

export interface TextingConnectorServiceOptions {
  appName?: string;
  appId?: string;
  clientId?: string;
  clientVersion?: string;
  baseUrl?: string;
  authBaseUrl?: string;
  deviceKey?: string;
  userDataDir?: string;
  personalToken?: string;
  chatDbPath?: string;
  attachmentsRootDir?: string;
  schemaOptions?: VerifySchemaOptions;
  contactsAdapter?: ContactsLookupPort;
  checkFullDiskAccessImpl?: (dbPath: string) => FullDiskAccessProbeResult;
  trayIconPath?: string;
  updateFeedUrl?: string;
  expectedUpdatePublishers?: readonly string[];
  expectedUpdateTeamIds?: readonly string[];
  webChannelSettingsUrl?: string;
  adapters?: PlatformAdapters;
  secretStore?: SecretStore;
  fetchImpl?: typeof fetch;
  now?: () => number;
  syncWindow?: SyncWindowConfig;
  autoStartSync?: boolean;
  watchChatDb?: boolean;
  fdaReprobeIntervalMs?: number;
  pollIntervalMs?: number;
  resyncIntervalMs?: number;
  watchDebounceMs?: number;
  policyPollIntervalMs?: number;
  drainIntervalMs?: number;
  heartbeatIntervalMs?: number;
  commandPollIntervalMs?: number;
  onRequiresReconnect?: (reason: string) => void;
  onWiped?: (params: { reason: string; takeover: boolean }) => void;
  onError?: (err: unknown) => void;
  onOpenControlWindow?: (tab?: ControlWindowTab) => Promise<void> | void;
}

export interface TextingConnectorServiceHandle {
  readonly acquired: boolean;
  readonly store: EncryptedConnectorStore | null;
  readonly spoolStore: TextingSpoolStore | null;
  readonly prefsStore: TextingPrefsStore | null;
  readonly runtime: ConnectorLifecycleRuntime | null;
  readonly mapper: TextingToIngestMapper | null;
  readonly shell: ConnectorShell | null;
  readonly tokenProvider: TokenProvider | null;
  readonly adapters: PlatformAdapters | null;
  readonly contactsAdapter: ContactsLookupPort | null;
  probeFullDiskAccess(): Promise<TextingControlUiState>;
  openFullDiskAccessSettings(): Promise<void>;
  requestContactsAccess(): Promise<TextingControlUiState>;
  openContactsSettings(): Promise<void>;
  skipContacts(): Promise<TextingControlUiState>;
  refreshContacts(options?: { forceEmit?: boolean }): Promise<TextingControlUiState>;
  signInMnevie(): Promise<TextingControlUiState>;
  setSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<TextingControlUiState>;
  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<TextingControlUiState>;
  toggleChatExcluded(externalId: string, excluded: boolean): Promise<TextingControlUiState>;
  toggleChatAttachments(externalId: string, enabled: boolean): Promise<TextingControlUiState>;
  isConversationAttachmentsEnabled(conversationExternalId: string): boolean;
  refreshChats(): Promise<TextingControlUiState>;
  syncNow(): Promise<TextingControlUiState>;
  resyncNow(): Promise<TextingControlUiState>;
  pauseCapture(): Promise<TextingControlUiState>;
  resumeCapture(): Promise<TextingControlUiState>;
  disconnectAndUnlink(): Promise<TextingControlUiState>;
  takeOverHere(): Promise<TextingControlUiState>;
  refreshPolicy(): Promise<TextingControlUiState>;
  checkForUpdates(): Promise<TextingControlUiState>;
  downloadAndInstallUpdate(): Promise<TextingControlUiState>;
  quitAndInstallUpdate(): void;
  exportDiagnostics(): Promise<ExportDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;
  getUiState(): TextingControlUiState;
  onStateChanged(listener: (state: TextingControlUiState) => void): () => void;
  setWindowOpener(opener: (tab?: ControlWindowTab) => Promise<void> | void): void;
  stop(): Promise<void>;
}

function resolveDefaultTrayIconPath(): string | undefined {
  const fileName = getPlatformKind() === "macos" ? "trayTemplate.png" : "tray.png";
  const candidates = [
    fileURLToPath(new URL(`../assets/${fileName}`, import.meta.url)),
    fileURLToPath(new URL(`../../assets/${fileName}`, import.meta.url)),
  ];
  return candidates.find((candidate) => fs.existsSync(candidate));
}

function resolveUpdateFeedUrl(explicit?: string): string {
  const raw = explicit ?? (process.env.MNEVIE_UPDATE_FEED_URL?.trim() || DEFAULT_UPDATE_FEED_URL);
  const parsed = new URL(raw);
  if (parsed.protocol !== "https:") {
    throw new Error(`Update feed URL must use https: (got ${parsed.protocol}).`);
  }
  return parsed.toString();
}

export async function loadElectronAutoUpdater(
  importer: () => Promise<unknown> = () => import("electron-updater"),
): Promise<ElectronUpdaterLike> {
  const mod = (await importer()) as {
    autoUpdater?: ElectronUpdaterLike;
    default?: { autoUpdater?: ElectronUpdaterLike };
  };
  const updater = mod.autoUpdater ?? mod.default?.autoUpdater;
  if (!updater) {
    throw new Error("electron-updater module did not expose autoUpdater.");
  }
  return updater;
}

export function createTextingAutoUpdaterAdapter(options: {
  currentVersion: string;
  feedUrl?: string;
  expectedPublishers?: readonly string[];
  expectedTeamIds?: readonly string[];
  updaterLoader?: () => Promise<ElectronUpdaterLike>;
}): ElectronAutoUpdaterAdapter {
  return new ElectronAutoUpdaterAdapter({
    currentVersion: options.currentVersion,
    feedUrl: options.feedUrl,
    expectedPublishers: options.expectedPublishers,
    expectedTeamIds: options.expectedTeamIds,
    updaterLoader: options.updaterLoader ?? loadElectronAutoUpdater,
  });
}

function shortHash(value: string): string {
  return crypto.createHash("sha256").update(value).digest("hex").slice(0, 8);
}

function listAllChats(
  reader: ChatDbReader,
  maxEntries: number = MAX_CHAT_CATALOG_ENTRIES,
): ChatDbChatRow[] {
  const allChats: ChatDbChatRow[] = [];
  let offset = 0;
  while (allChats.length < maxEntries) {
    const remaining = maxEntries - allChats.length;
    const pageLimit = Math.min(CHAT_LIST_PAGE_SIZE, remaining);
    const page = reader.listChats({ limit: pageLimit, offset });
    if (page.length === 0) {
      break;
    }
    allChats.push(...page);
    if (page.length < pageLimit) {
      break;
    }
    offset += page.length;
  }
  return allChats;
}

function resolveChatExternalId(chat: ChatDbChatRow): string {
  const guid = chat.guid?.trim();
  if (guid) return guid;
  const ident = chat.chatIdentifier?.trim();
  if (ident) return ident;
  return `chat:${chat.rowId}`;
}

function resolveChatType(chat: ChatDbChatRow): "direct" | "group" {
  if (chat.style === 43) return "group";
  if (chat.guid.includes(";-;")) return "direct";
  if (chat.guid.includes(";+;")) return "group";
  return chat.style === 45 ? "direct" : "group";
}

function sanitizeLabelFromSelf(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const withoutPrefix = trimmed.replace(/^[pe]:/i, "").trim();
  return withoutPrefix || null;
}

function resolveEffectiveMinDateMs(params: {
  nowMs: number;
  lookbackDays?: number;
  policySyncFrom?: string | null;
}): number {
  const lookbackDays = params.lookbackDays ?? 7;
  const lookbackFloor = params.nowMs - lookbackDays * 86_400_000;
  if (!params.policySyncFrom) {
    return lookbackFloor;
  }
  const syncFromMs = Date.parse(params.policySyncFrom);
  if (!Number.isFinite(syncFromMs)) {
    return lookbackFloor;
  }
  return Math.max(lookbackFloor, syncFromMs);
}

export async function startTextingConnectorService(
  options: TextingConnectorServiceOptions = {},
): Promise<TextingConnectorServiceHandle> {
  const appName = options.appName ?? TEXTING_CONNECTOR_APP_NAME;
  const appId = options.appId ?? TEXTING_CONNECTOR_APP_ID;
  const clientId = options.clientId ?? TEXTING_CONNECTOR_CLIENT_ID;
  const clientVersion = options.clientVersion ?? TEXTING_CONNECTOR_VERSION;
  const baseUrl = options.baseUrl ?? INGESTION_API_BASE_URL;
  const authBaseUrl = options.authBaseUrl ?? DEFAULT_AUTH_BASE_URL;
  const webChannelSettingsUrl = options.webChannelSettingsUrl ?? WEB_CHANNEL_SETTINGS_URL;
  const chatDbPath = options.chatDbPath ?? getDefaultChatDbPath();
  const fdaProbeFn = options.checkFullDiskAccessImpl ?? checkFullDiskAccess;
  const schemaOptions = options.schemaOptions ?? { requirePropertiesTable: true };
  const contactsAdapter: ContactsLookupPort =
    options.contactsAdapter ?? new MacOsContactsAdapter();
  const now = options.now ?? (() => Date.now());

  const electronActive = isElectronRuntime();
  if (electronActive && !options.adapters) {
    await whenElectronReady();
  }

  const resolvedTrayIconPath = options.trayIconPath ?? resolveDefaultTrayIconPath();
  const resolvedUpdateFeedUrl = resolveUpdateFeedUrl(options.updateFeedUrl);

  const adapters: PlatformAdapters = options.adapters ?? {
    ...createElectronPlatformAdapters({
      appSubdir: "texting-connector",
      userDataDir: options.userDataDir,
      clientVersion,
      trayIconPath: resolvedTrayIconPath,
      trayTooltip: appName,
    }),
    updater: createTextingAutoUpdaterAdapter({
      currentVersion: clientVersion,
      feedUrl: resolvedUpdateFeedUrl,
      expectedPublishers: options.expectedUpdatePublishers,
      expectedTeamIds: options.expectedUpdateTeamIds,
    }),
  };
  const secretStore = options.secretStore ?? adapters.secretStore;
  const fdaSettingsUrl =
    adapters.permissions.getSettingsUrl("full_disk_access") ??
    "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles";
  const contactsSettingsUrl =
    contactsAdapter.getSettingsUrl() ??
    adapters.permissions.getSettingsUrl("contacts") ??
    "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts";

  let store: EncryptedConnectorStore | null = null;
  let spoolStore: TextingSpoolStore | null = null;
  let prefsStore: TextingPrefsStore | null = null;
  let runtime: ConnectorLifecycleRuntime | null = null;
  let mapper: TextingToIngestMapper | null = null;
  let tokenProvider: TokenProvider | null = null;
  let reader: ChatDbReader | null = null;

  let deviceKey = options.deviceKey ?? crypto.randomUUID();
  let localCapturePaused = false;
  let serverCapturePaused = false;
  let schemaUnsupported = false;
  let schemaFamily: string | null = null;
  let schemaErrorReason: string | null = null;
  let fdaStatus: FdaStatus = "unknown";
  let contactsStatus: ContactsPermissionStatus = "not_determined";
  let contactsSkipped = false;
  let contactsCount = 0;
  let accountLabel: string | null = null;
  let accountProfileEmitted = false;
  let runtimeStarted = false;
  let stopped = false;
  let wiped = false;
  let takeoverDisplaced = false;
  let lastError: string | null = null;
  let lastPolicySyncAtIso: string | null = null;
  let updaterStatus: UpdaterStatusEvent = { state: "idle" };
  let windowOpener = options.onOpenControlWindow;
  let sessionEpoch = 0;
  let ingestChain: Promise<void> = Promise.resolve();

  let fdaReprobeTimer: ReturnType<typeof setInterval> | null = null;
  let pollTimer: ReturnType<typeof setInterval> | null = null;
  let resyncTimer: ReturnType<typeof setInterval> | null = null;
  let watchDebounceTimer: ReturnType<typeof setTimeout> | null = null;
  let dbWatcher: fs.FSWatcher | null = null;

  const uiListeners = new Set<(state: TextingControlUiState) => void>();
  const emittedChats = new Set<string>();
  const emittedProfileSourceIds = new Set<string>();
  const emittedConversationSourceIds = new Map<string, string>();
  let metadataTransitionCounter = 0;
  const emittedMutationKeys = new Map<number, string>();
  const pendingJoinRowIds = new Set<number>();
  let effectiveAttachmentsEnabledIds = new Set<string>();

  const isStoreUnavailable = (): boolean =>
    stopped || wiped || !store || store.isClosed() || !prefsStore;

  const persistEmittedMetadataCache = (): void => {
    if (!prefsStore || isStoreUnavailable()) {
      return;
    }
    prefsStore.setEmittedMetadataCache({
      transitionCounter: metadataTransitionCounter,
      profileSourceEventIds: emittedProfileSourceIds,
      conversationSourceEventIds: emittedConversationSourceIds,
    });
  };

  const isDatabaseClosedError = (err: unknown): boolean =>
    err instanceof EncryptedDatabaseError && err.code === "database_closed";

  const isEffectiveCapturePaused = (): boolean =>
    localCapturePaused || serverCapturePaused || schemaUnsupported;

  const shouldEmitConversations = (): boolean =>
    Boolean(
      runtimeStarted &&
        !stopped &&
        !wiped &&
        !isEffectiveCapturePaused() &&
        runtime &&
        !runtime.isWiped() &&
        !runtime.isAuthPaused() &&
        !runtime.updateGate.isIngestionPaused() &&
        store &&
        !store.isClosed(),
    );

  const recordEmittedMutationKey = (rowId: number, mutKey: string): void => {
    emittedMutationKeys.delete(rowId);
    emittedMutationKeys.set(rowId, mutKey);
  };

  const writeDiagnosticsFile = (snapshot: SanitizedDiagnosticsSnapshot): string => {
    fs.mkdirSync(adapters.paths.diagnosticsDir, { recursive: true, mode: 0o700 });
    const stamp = snapshot.generatedAt.replace(/[:.]/g, "-");
    const filePath = path.join(adapters.paths.diagnosticsDir, `diagnostics-${stamp}.json`);
    fs.writeFileSync(filePath, JSON.stringify(snapshot, null, 2), { mode: 0o600 });
    return filePath;
  };

  const stopWatchersAndTimers = (): void => {
    if (fdaReprobeTimer) {
      clearInterval(fdaReprobeTimer);
      fdaReprobeTimer = null;
    }
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
    if (resyncTimer) {
      clearInterval(resyncTimer);
      resyncTimer = null;
    }
    if (watchDebounceTimer) {
      clearTimeout(watchDebounceTimer);
      watchDebounceTimer = null;
    }
    if (dbWatcher) {
      try {
        dbWatcher.close();
      } catch {
        // ignore watcher close errors
      }
      dbWatcher = null;
    }
  };

  const closeReader = (): void => {
    if (reader) {
      try {
        reader.close();
      } catch {
        // ignore close errors
      }
      reader = null;
    }
  };

  const readSyncCursor = (): TextingSyncCursor => {
    if (!store || store.isClosed()) {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(now()).toISOString(),
        initialSyncDone: false,
      };
    }
    const existing = store.getSyncCursor(TEXTING_SYNC_CURSOR_SCOPE);
    if (!existing) {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(now()).toISOString(),
        initialSyncDone: false,
      };
    }
    try {
      const parsed = JSON.parse(existing.cursorJson) as Partial<TextingSyncCursor>;
      return {
        lastRowId: typeof parsed.lastRowId === "number" ? parsed.lastRowId : 0,
        lastMutationCocoaRaw:
          typeof parsed.lastMutationCocoaRaw === "number" ? parsed.lastMutationCocoaRaw : null,
        connectedAtIso:
          typeof parsed.connectedAtIso === "string"
            ? parsed.connectedAtIso
            : new Date(now()).toISOString(),
        initialSyncDone: Boolean(parsed.initialSyncDone),
      };
    } catch {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(now()).toISOString(),
        initialSyncDone: false,
      };
    }
  };

  const writeSyncCursor = (cursor: TextingSyncCursor): void => {
    if (!store || store.isClosed() || wiped) return;
    store.setSyncCursor(TEXTING_SYNC_CURSOR_SCOPE, JSON.stringify(cursor), now());
  };

  const evaluateOfflineNudge = (): {
    lastSeenAtIso: string | null;
    offlineSinceIso: string | null;
    offlineDurationSec: number;
    offlineNudgeActive: boolean;
  } => {
    if (!prefsStore || !store || store.isClosed()) {
      return {
        lastSeenAtIso: null,
        offlineSinceIso: null,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const activity = prefsStore.getRuntimeActivity();
    const isConnectedLocally =
      fdaStatus === "granted" && !schemaUnsupported && runtimeStarted && !isEffectiveCapturePaused();
    const effectiveOfflineSince =
      !isConnectedLocally && (activity.offlineSinceIso || activity.lastSeenAtIso)
        ? (activity.offlineSinceIso ?? activity.lastSeenAtIso)
        : null;
    if (!effectiveOfflineSince) {
      return {
        lastSeenAtIso: activity.lastSeenAtIso,
        offlineSinceIso: null,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const sinceMs = Date.parse(effectiveOfflineSince);
    const offlineMs = Number.isFinite(sinceMs) ? Math.max(0, now() - sinceMs) : 0;
    const offlineDurationSec = Math.floor(offlineMs / 1000);
    const offlineNudgeActive = offlineMs >= OFFLINE_NUDGE_THRESHOLD_MS;
    if (
      offlineNudgeActive &&
      activity.offlineNudgeNotifiedForSinceIso !== effectiveOfflineSince
    ) {
      prefsStore.markOfflineNudgeNotified(effectiveOfflineSince);
      if (adapters.notifications.isSupported()) {
        adapters.notifications.show({
          title: `${appName} Offline`,
          body: "Messages capture has been inactive for over 24 hours. Open Mnevie Texting Connector to check status.",
          onClick: () => {
            void windowOpener?.("overview");
          },
        });
      }
    }
    return {
      lastSeenAtIso: activity.lastSeenAtIso,
      offlineSinceIso: effectiveOfflineSince,
      offlineDurationSec,
      offlineNudgeActive,
    };
  };

  const buildUiState = (): TextingControlUiState => {
    const shellState = shell.getState();
    const storeOpen = Boolean(store && !store.isClosed() && !wiped);
    const isWiped = wiped || Boolean(runtime?.isWiped()) || !storeOpen;
    const meta = storeOpen ? store!.getInstallationMetadata() : null;
    const cachedPolicyRecord = storeOpen ? store!.getPolicyCache() : null;
    const serverPolicy = cachedPolicyRecord?.policy ?? null;
    const syncSettings =
      storeOpen && prefsStore
        ? prefsStore.getSyncSettings()
        : { mode: "live" as const, backfillDays: 7, localCapturePaused };
    const localPolicy =
      storeOpen && prefsStore
        ? prefsStore.getLocalFilterPolicy()
        : {
            filterMode: "opt_out" as const,
            excludedIds: [],
            includedIds: [],
            attachmentsEnabledIds: [],
            attachmentsDisabledIds: [],
          };

    const serverExcludedSet = new Set(
      (serverPolicy?.excludedConversationIds ?? []).map((id) =>
        normalizeTextingConversationId(id),
      ),
    );
    const localExcludedSet = new Set(localPolicy.excludedIds);
    const localIncludedSet = new Set(localPolicy.includedIds);
    const serverAttachSet = new Set(
      (serverPolicy?.attachmentsEnabledConversationIds ?? []).map((id) =>
        normalizeTextingConversationId(id),
      ),
    );
    const localAttachOnSet = new Set(localPolicy.attachmentsEnabledIds);
    const localAttachOffSet = new Set(localPolicy.attachmentsDisabledIds);

    const catalog: ChatCatalogEntry[] =
      storeOpen && prefsStore ? prefsStore.listChatCatalog() : [];
    const chats: ChatListItemView[] = catalog.map((entry) => {
      const serverExcluded = serverExcludedSet.has(entry.externalId);
      const localExcluded =
        localExcludedSet.has(entry.externalId) ||
        (localPolicy.filterMode === "opt_in" && !localIncludedSet.has(entry.externalId));
      const effectiveExcluded = serverExcluded || localExcluded;
      const serverAttachmentsEnabled = serverAttachSet.has(entry.externalId);
      const localAttachmentsEnabled = localAttachOnSet.has(entry.externalId);
      const localAttachmentsDisabled = localAttachOffSet.has(entry.externalId);
      const effectiveAttachmentsEnabled =
        !effectiveExcluded &&
        !localAttachmentsDisabled &&
        (localAttachmentsEnabled || serverAttachmentsEnabled);

      return {
        externalId: entry.externalId,
        type: entry.type,
        title: entry.title,
        lastActivityIso: entry.lastActivityIso,
        localExcluded,
        serverExcluded,
        effectiveExcluded,
        localAttachmentsEnabled,
        localAttachmentsDisabled,
        serverAttachmentsEnabled,
        effectiveAttachmentsEnabled,
      };
    });

    const offline = evaluateOfflineNudge();
    const updateGateState = runtime?.updateGate.getState();

    return {
      clientVersion,
      shellStatus: shellState.status,
      statusDetail: shellState.statusDetail ?? null,
      accountLabel: accountLabel ?? shellState.accountLabel ?? null,
      authState: takeoverDisplaced
        ? "takeover_displaced"
        : (meta?.authState ?? "signed_out"),
      installationId: meta?.installationId ?? serverPolicy?.installationId ?? null,
      deviceKey: meta?.deviceKey ?? deviceKey,
      generation: meta?.generation ?? serverPolicy?.generation ?? 1,
      queuedEvents: shellState.queuedEvents,
      queueAgeSec: shellState.queueAgeSec,
      fdaStatus,
      fdaSettingsUrl,
      schemaSupported: !schemaUnsupported,
      schemaFamily,
      schemaErrorReason,
      contactsStatus,
      contactsSkipped,
      contactsCount,
      contactsSettingsUrl,
      syncSettings: {
        ...syncSettings,
        localCapturePaused: localCapturePaused || syncSettings.localCapturePaused,
      },
      localFilterMode: localPolicy.filterMode,
      serverFilterMode: serverPolicy?.filterMode ?? null,
      lastSeenAtIso: offline.lastSeenAtIso,
      offlineSinceIso: offline.offlineSinceIso,
      offlineDurationSec: offline.offlineDurationSec,
      offlineNudgeActive: offline.offlineNudgeActive,
      wiped: isWiped,
      takeoverDisplaced,
      updateRequiredMinVersion:
        updateGateState?.requiredMinClientVersion ?? shellState.requiredMinClientVersion ?? null,
      updaterStatus,
      lastPolicySyncAtIso,
      chats,
      lastError,
      webChannelSettingsUrl,
    };
  };

  const emitUiState = (): void => {
    if (stopped || uiListeners.size === 0) return;
    const snapshot = buildUiState();
    for (const listener of uiListeners) {
      try {
        listener(snapshot);
      } catch {
        // Ignore listener errors.
      }
    }
  };

  const syncPolicyContext = (policy: InstallationPolicyResponse | null): void => {
    if (!mapper || wiped || !store || store.isClosed()) return;
    const localPolicy = prefsStore?.getLocalFilterPolicy();
    const excluded = new Set<string>();
    for (const id of policy?.excludedConversationIds ?? []) {
      const norm = normalizeTextingConversationId(id);
      if (norm) excluded.add(norm);
    }
    for (const id of localPolicy?.excludedIds ?? []) {
      const norm = normalizeTextingConversationId(id);
      if (norm) excluded.add(norm);
    }

    const attachmentsEnabled = new Set<string>();
    const localDisabled = new Set(localPolicy?.attachmentsDisabledIds ?? []);
    for (const id of policy?.attachmentsEnabledConversationIds ?? []) {
      const normalized = normalizeTextingConversationId(id);
      if (normalized && !excluded.has(normalized) && !localDisabled.has(normalized)) {
        attachmentsEnabled.add(normalized);
      }
    }
    for (const id of localPolicy?.attachmentsEnabledIds ?? []) {
      const normalized = normalizeTextingConversationId(id);
      if (normalized && !excluded.has(normalized) && !localDisabled.has(normalized)) {
        attachmentsEnabled.add(normalized);
      }
    }
    effectiveAttachmentsEnabledIds = attachmentsEnabled;

    const effectiveLocalMode = localPolicy?.filterMode ?? "opt_out";
    mapper.setPolicy({
      excludedConversationIds: excluded,
      filterMode: effectiveLocalMode,
      ...(effectiveLocalMode === "opt_in"
        ? { includedConversationIds: localPolicy?.includedIds ?? [] }
        : {}),
      attachmentsEnabledConversationIds: attachmentsEnabled,
      syncFrom: policy?.syncFrom ?? null,
      lateArrivalThresholdSec: policy?.lateArrivalThresholdSec,
    });

    if (!wiped && spoolStore && !spoolStore.isClosed() && !runtime?.isWiped()) {
      if (excluded.size > 0) {
        spoolStore.purgeExcludedConversationsFromSpool(excluded);
      }
      if (effectiveLocalMode === "opt_in") {
        spoolStore.purgeNonIncludedConversationsFromSpool(localPolicy?.includedIds ?? []);
      }
    }
  };

  const enqueueEventsInOrder = async (events: readonly IngestEvent[]): Promise<boolean> => {
    if (
      !runtime ||
      !runtimeStarted ||
      isEffectiveCapturePaused() ||
      stopped ||
      wiped ||
      runtime.isWiped() ||
      runtime.isAuthPaused() ||
      runtime.updateGate.isIngestionPaused() ||
      !store ||
      store.isClosed()
    ) {
      return false;
    }
    for (const evt of events) {
      runtime.enqueueEvent(evt);
    }
    emitUiState();
    return true;
  };

  const enqueueOrderedTask = (
    task: (targetEpoch: number) => Promise<void> | void,
  ): Promise<void> => {
    const targetEpoch = sessionEpoch;
    const run = async (): Promise<void> => {
      if (
        stopped ||
        wiped ||
        targetEpoch !== sessionEpoch ||
        !runtime ||
        runtime.isWiped() ||
        store?.isClosed()
      ) {
        return;
      }
      await task(targetEpoch);
    };
    const next = ingestChain.then(run, run).catch((err) => {
      if (stopped || wiped || targetEpoch !== sessionEpoch || isDatabaseClosedError(err)) {
        return;
      }
      lastError = sanitizeErrorCode(err);
      options.onError?.(err);
      emitUiState();
    });
    ingestChain = next;
    return next;
  };

  const resolveAndEnqueueBatch = async (
    events: readonly IngestEvent[],
    descriptors: readonly TextingAttachmentDescriptor[],
    targetEpoch: number,
  ): Promise<boolean> => {
    if (
      stopped ||
      wiped ||
      targetEpoch !== sessionEpoch ||
      !runtime ||
      runtime.isWiped() ||
      store?.isClosed() ||
      events.length === 0
    ) {
      return false;
    }
    if (descriptors.length === 0) {
      return await enqueueEventsInOrder(events);
    }
    const activeRuntime = runtime;
    const activeMapper = mapper;
    if (!activeMapper) {
      return await enqueueEventsInOrder(events);
    }

    const result = await resolveTextingEventAttachments(events, descriptors, {
      attachmentsRootDir: options.attachmentsRootDir,
      isMapperAttachmentsEnabled: (convId) =>
        activeMapper.isConversationAttachmentsEnabled(convId),
      getCachedPolicy: () => activeRuntime.policySync.getCachedPolicy(),
      shouldAllowUploads: () =>
        !stopped &&
        !wiped &&
        targetEpoch === sessionEpoch &&
        !isEffectiveCapturePaused() &&
        !activeRuntime.isWiped() &&
        !activeRuntime.isAuthPaused() &&
        !activeRuntime.updateGate.isIngestionPaused() &&
        !store?.isClosed(),
      isRuntimeHalted: () =>
        stopped ||
        wiped ||
        targetEpoch !== sessionEpoch ||
        activeRuntime.isWiped() ||
        Boolean(store?.isClosed()),
      client: activeRuntime.client,
      handleApiError: (err) => activeRuntime.errorHandler.handleError(err),
      onAttachmentError: (code) => {
        if (stopped || wiped || targetEpoch !== sessionEpoch) return;
        lastError = code;
        options.onError?.(Object.assign(new Error(code), { code }));
        emitUiState();
      },
      fetchImpl: options.fetchImpl,
      now,
    });

    if (result.aborted || targetEpoch !== sessionEpoch) {
      return false;
    }
    return await enqueueEventsInOrder(result.events);
  };

  const handleSchemaUnsupported = async (err: ChatDbSchemaUnsupportedError): Promise<void> => {
    closeReader();
    schemaUnsupported = true;
    schemaFamily = null;
    schemaErrorReason = err.message;
    lastError = "schema_unsupported";
    if (!isStoreUnavailable()) {
      prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
    }
    await shell.setState({
      status: "requires_reconnect",
      statusDetail: "schema_unsupported",
    });
    if (isStoreUnavailable()) {
      return;
    }
    if (runtime && runtimeStarted && !wiped && !runtime.isWiped()) {
      await runtime.heartbeatLoop
        .sendHeartbeatNow("requires_reconnect", "schema_unsupported")
        .catch(() => {});
    }
    if (isStoreUnavailable()) {
      return;
    }
    options.onRequiresReconnect?.("schema_unsupported");
    emitUiState();
  };

  const handleChatDbAccessFailure = async (probeFailure: {
    status: FdaStatus;
    errorCode: string;
  }): Promise<void> => {
    closeReader();
    fdaStatus = probeFailure.status;
    lastError = probeFailure.errorCode;
    if (!isStoreUnavailable()) {
      prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
    }
    if (runtimeStarted && !wiped && !stopped && !runtime?.isWiped()) {
      await shell.setState({
        status: "requires_reconnect",
        statusDetail: probeFailure.errorCode,
      });
    }
    if (isStoreUnavailable()) {
      return;
    }
    scheduleFdaReprobe();
    emitUiState();
  };

  const syncContactsInternal = async (opts: { forceEmit?: boolean } = {}): Promise<void> => {
    if (!mapper || isStoreUnavailable()) {
      return;
    }
    try {
      const onboarding = prefsStore!.getContactsOnboarding();
      contactsSkipped = onboarding.skipped;
      if (onboarding.skipped) {
        contactsStatus = "skipped";
        contactsCount = 0;
        mapper.setAddressBookContacts([]);
        emitUiState();
        return;
      }

      const status = await contactsAdapter.getAuthorizationStatus();
      if (!mapper || isStoreUnavailable()) {
        return;
      }
      if (status !== "authorized") {
        contactsStatus = status;
        contactsCount = 0;
        mapper.setAddressBookContacts([]);
        prefsStore!.setContactsOnboarding({ lastStatus: status });
        emitUiState();
        return;
      }

      const loaded = await contactsAdapter.loadContacts();
      if (!mapper || isStoreUnavailable()) {
        return;
      }
      if (loaded.status !== "authorized") {
        contactsStatus = loaded.status;
        contactsCount = 0;
        mapper.setAddressBookContacts([]);
        prefsStore!.setContactsOnboarding({ lastStatus: loaded.status });
        emitUiState();
        return;
      }

      contactsStatus = "authorized";
      contactsCount = loaded.contacts.length;
      prefsStore!.setContactsOnboarding({ lastStatus: "authorized", skipped: false });
      mapper.setAddressBookContacts(loaded.contacts);

      if (runtimeStarted && !isEffectiveCapturePaused() && !runtime?.isWiped() && !isStoreUnavailable()) {
        const snapshotHash = crypto
          .createHash("sha256")
          .update(JSON.stringify(loaded.contacts))
          .digest("hex");
        const previousHash = prefsStore!.getContactsSnapshotHash();
        if (opts.forceEmit || snapshotHash !== previousHash) {
          const nextCounter = metadataTransitionCounter + 1;
          const events = mapper.mapAddressBookContacts(loaded.contacts, {
            sourceEventNonce: `t${nextCounter}`,
          });
          const enqueued = await enqueueEventsInOrder(events);
          if (isStoreUnavailable()) {
            return;
          }
          if (enqueued) {
            if (events.length > 0) {
              metadataTransitionCounter = nextCounter;
              persistEmittedMetadataCache();
            }
            prefsStore!.setContactsSnapshotHash(snapshotHash);
          }
        }
      }
      emitUiState();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      throw err;
    }
  };

  const refreshChatCatalogFromDb = async (emitConversations: boolean): Promise<void> => {
    if (!reader || !mapper || isStoreUnavailable()) {
      return;
    }
    const chats = listAllChats(reader);
    const participantsByChatId = reader.getParticipantsForChatIds(chats.map((c) => c.rowId));

    // Resolve self account from chat metadata if available.
    const selfChat = chats.find(
      (c) => sanitizeLabelFromSelf(c.accountLogin) || sanitizeLabelFromSelf(c.lastAddressedHandle),
    );
    if (selfChat) {
      mapper.setSelfAccount({
        accountLogin: selfChat.accountLogin,
        lastAddressedHandle: selfChat.lastAddressedHandle,
      });
      const label =
        sanitizeLabelFromSelf(selfChat.lastAddressedHandle) ??
        sanitizeLabelFromSelf(selfChat.accountLogin);
      if (label) {
        accountLabel = label;
      }
      if (emitConversations && !accountProfileEmitted && runtimeStarted) {
        const baseProfileEvt = mapper.mapAccountProfile({
          accountLogin: selfChat.accountLogin,
          lastAddressedHandle: selfChat.lastAddressedHandle,
          serviceName: selfChat.serviceName,
        });
        if (baseProfileEvt) {
          if (emittedProfileSourceIds.has(baseProfileEvt.sourceEventId)) {
            accountProfileEmitted = true;
          } else {
            const nextCounter = metadataTransitionCounter + 1;
            const profileEvt = mapper.mapAccountProfile({
              accountLogin: selfChat.accountLogin,
              lastAddressedHandle: selfChat.lastAddressedHandle,
              serviceName: selfChat.serviceName,
              sourceEventNonce: `t${nextCounter}`,
            });
            if (profileEvt) {
              const enqueued = await enqueueEventsInOrder([profileEvt]);
              if (isStoreUnavailable() || !reader || !mapper) {
                return;
              }
              if (enqueued) {
                metadataTransitionCounter = nextCounter;
                accountProfileEmitted = true;
                emittedProfileSourceIds.clear();
                emittedProfileSourceIds.add(baseProfileEvt.sourceEventId);
                persistEmittedMetadataCache();
              }
            }
          }
        }
      }
    }

    const catalogIncoming: Array<{
      externalId: string;
      type: "direct" | "group";
      title?: string | null;
    }> = [];
    const convItems: Array<{
      baseSourceEventId: string;
      event: ConversationUpsertedEvent;
    }> = [];
    let stagedCounter = metadataTransitionCounter;

    for (const chat of chats) {
      const participants = participantsByChatId.get(chat.rowId) ?? [];
      const baseMapped = mapper.mapConversation({
        chat,
        participants,
        participantsComplete: true,
      });
      catalogIncoming.push({
        externalId: baseMapped.conversation.externalId,
        type: resolveChatType(chat),
        title: baseMapped.conversation.title ?? null,
      });
      if (
        emitConversations &&
        runtimeStarted &&
        emittedConversationSourceIds.get(baseMapped.conversation.externalId) !==
          baseMapped.sourceEventId
      ) {
        stagedCounter += 1;
        const noncedMapped = mapper.mapConversation({
          chat,
          participants,
          participantsComplete: true,
          sourceEventNonce: `t${stagedCounter}`,
        });
        convItems.push({
          baseSourceEventId: baseMapped.sourceEventId,
          event: noncedMapped,
        });
      }
    }

    if (isStoreUnavailable()) {
      return;
    }
    prefsStore!.upsertChatCatalogEntries(catalogIncoming, { overwriteTitle: true });
    if (convItems.length > 0) {
      const enqueued = await enqueueEventsInOrder(convItems.map((item) => item.event));
      if (isStoreUnavailable()) {
        return;
      }
      if (enqueued) {
        metadataTransitionCounter = stagedCounter;
        for (const item of convItems) {
          emittedChats.add(item.event.conversation.externalId);
          emittedConversationSourceIds.set(
            item.event.conversation.externalId,
            item.baseSourceEventId,
          );
        }
        persistEmittedMetadataCache();
      }
    }
    emitUiState();
  };

  const ensureChatUpsertedForMessageRow = async (
    rowChatGuid: string | null,
    rowChatId: number | null,
  ): Promise<void> => {
    if (!reader || !mapper || isStoreUnavailable() || !shouldEmitConversations()) return;
    const externalId = rowChatGuid?.trim();
    if (!externalId || emittedChats.has(externalId)) return;
    const chats = listAllChats(reader);
    const match = chats.find(
      (c) => (rowChatId !== null && c.rowId === rowChatId) || c.guid === externalId,
    );
    if (!match) return;
    const participants = reader.getChatParticipants(match.rowId);
    const baseEvent = mapper.mapConversation({
      chat: match,
      participants,
      participantsComplete: true,
    });
    if (isStoreUnavailable()) return;
    prefsStore!.upsertChatCatalogEntries([
      {
        externalId: baseEvent.conversation.externalId,
        type: resolveChatType(match),
        title: baseEvent.conversation.title ?? null,
      },
    ]);
    if (
      emittedConversationSourceIds.get(baseEvent.conversation.externalId) ===
      baseEvent.sourceEventId
    ) {
      emittedChats.add(baseEvent.conversation.externalId);
      return;
    }
    const nextCounter = metadataTransitionCounter + 1;
    const convEvent = mapper.mapConversation({
      chat: match,
      participants,
      participantsComplete: true,
      sourceEventNonce: `t${nextCounter}`,
    });
    const enqueued = await enqueueEventsInOrder([convEvent]);
    if (isStoreUnavailable()) return;
    if (enqueued) {
      metadataTransitionCounter = nextCounter;
      emittedChats.add(convEvent.conversation.externalId);
      emittedConversationSourceIds.set(
        convEvent.conversation.externalId,
        baseEvent.sourceEventId,
      );
      persistEmittedMetadataCache();
    }
  };

  const runBackfillWindow = async (
    days: number,
    anchorDate: Date,
    targetEpoch: number,
  ): Promise<number> => {
    if (!reader || !mapper || isStoreUnavailable() || !shouldEmitConversations()) {
      return readSyncCursor().lastRowId;
    }
    const backfillWindow =
      options.syncWindow?.mode === "backfill"
        ? options.syncWindow
        : createBackfillSyncWindow(days, { now: anchorDate });
    mapper.setSyncWindow(backfillWindow);

    const fromAt =
      backfillWindow.mode === "backfill"
        ? backfillWindow.fromAt
        : new Date(anchorDate.getTime() - days * 86_400_000);
    const minDateCocoaRaw = unixMsToCocoaNanoseconds(fromAt.getTime());
    const collectedRows = [];
    let afterRowId = 0;
    while (true) {
      if (!reader || isStoreUnavailable()) {
        return readSyncCursor().lastRowId;
      }
      const batch = reader.readMessagesAfterRowId({
        afterRowId,
        minDateCocoaRaw,
        limit: 500,
      });
      if (batch.length === 0) break;
      collectedRows.push(...batch);
      const lastBatchRowId = batch[batch.length - 1]!.rowId;
      if (lastBatchRowId <= afterRowId || batch.length < 500) {
        afterRowId = Math.max(afterRowId, lastBatchRowId);
        break;
      }
      afterRowId = lastBatchRowId;
    }

    const historyEvents = mapper.mapHistoryBatch({ rows: collectedRows });
    const descriptors = extractTextingAttachmentDescriptors(collectedRows, historyEvents);
    const enqueued = await resolveAndEnqueueBatch(historyEvents, descriptors, targetEpoch);
    if (isStoreUnavailable() || !reader || !mapper) {
      return readSyncCursor().lastRowId;
    }
    if (!enqueued && historyEvents.length > 0) {
      mapper.setSyncWindow(createLiveSyncWindow(anchorDate));
      return readSyncCursor().lastRowId;
    }

    const maxRowId = Math.max(afterRowId, reader.getMaxMessageRowId());
    mapper.setSyncWindow(createLiveSyncWindow(anchorDate));
    return maxRowId;
  };

  const runSyncTickInternal = async (targetEpoch: number): Promise<void> => {
    if (!reader || !mapper || isStoreUnavailable()) {
      return;
    }

    try {
      await refreshChatCatalogFromDb(shouldEmitConversations());
      if (!reader || !mapper || isStoreUnavailable()) {
        return;
      }

      if (
        !runtimeStarted ||
        isEffectiveCapturePaused() ||
        runtime?.isWiped() ||
        runtime?.isAuthPaused() ||
        runtime?.updateGate.isIngestionPaused()
      ) {
        return;
      }

      const cursor = readSyncCursor();
      if (!cursor.initialSyncDone) {
        const anchorDate =
          options.syncWindow?.mode === "live" ? options.syncWindow.connectedAt : new Date(now());
        const syncPrefs = prefsStore!.getSyncSettings();
        let nextLastRowId: number;
        if (options.syncWindow?.mode === "backfill" || syncPrefs.mode === "backfill") {
          nextLastRowId = await runBackfillWindow(syncPrefs.backfillDays, anchorDate, targetEpoch);
          if (isStoreUnavailable()) {
            return;
          }
        } else {
          mapper.setSyncWindow(options.syncWindow ?? createLiveSyncWindow(anchorDate));
          nextLastRowId = reader.getMaxMessageRowId();
        }
        const anchorCocoa = unixMsToCocoaNanoseconds(anchorDate.getTime());
        writeSyncCursor({
          lastRowId: nextLastRowId,
          lastMutationCocoaRaw: anchorCocoa,
          connectedAtIso: anchorDate.toISOString(),
          initialSyncDone: true,
        });
        prefsStore!.markConnected(anchorDate.toISOString());
        if (runtime?.updateGate.isIngestionPaused()) {
          await shell.setState({
            status: "update_required",
            statusDetail: "connector_too_old",
            accountLabel: accountLabel ?? undefined,
          });
        } else if (runtime?.isAuthPaused()) {
          await shell.setState({
            status: "requires_reconnect",
            accountLabel: accountLabel ?? undefined,
          });
        } else {
          await shell.setState({
            status: isEffectiveCapturePaused() ? "paused" : "connected",
            accountLabel: accountLabel ?? undefined,
          });
        }
        if (isStoreUnavailable()) {
          return;
        }
        emitUiState();
        return;
      }

      if (!options.syncWindow) {
        const anchor = new Date(cursor.connectedAtIso);
        if (Number.isFinite(anchor.getTime())) {
          mapper.setSyncWindow(createLiveSyncWindow(anchor));
        }
      }

      let currentAfterRowId = cursor.lastRowId;
      let processedAny = false;
      let pendingJoinDirty = false;
      let tailMutationDirty = false;
      let pausedMidBatch = false;
      while (true) {
        if (!reader || !mapper || isStoreUnavailable()) {
          return;
        }
        const rows = reader.readMessagesAfterRowId({
          afterRowId: currentAfterRowId,
          limit: 200,
        });
        if (rows.length === 0) break;

        for (const row of rows) {
          const hasResolvableConversation = Boolean(
            row.chatGuid?.trim() || row.chatIdentifier?.trim(),
          );
          if (!hasResolvableConversation) {
            if (!pendingJoinRowIds.has(row.rowId)) {
              pendingJoinRowIds.add(row.rowId);
              pendingJoinDirty = true;
            }
            currentAfterRowId = Math.max(currentAfterRowId, row.rowId);
            processedAny = true;
            continue;
          }

          await ensureChatUpsertedForMessageRow(row.chatGuid, row.chatRowId);
          if (!reader || !mapper || isStoreUnavailable()) {
            return;
          }

          const events = mapper.mapMessageRow(row);
          if (events.length > 0) {
            const descriptors = extractTextingAttachmentDescriptors([row], events);
            const enqueued = await resolveAndEnqueueBatch(events, descriptors, targetEpoch);
            if (isStoreUnavailable()) {
              return;
            }
            if (!enqueued) {
              pausedMidBatch = true;
              break;
            }
            const mutKey = `${String(row.dateEditedCocoa ?? 0)}:${String(row.dateRetractedCocoa ?? 0)}`;
            recordEmittedMutationKey(row.rowId, mutKey);
            tailMutationDirty = true;
          }
          currentAfterRowId = Math.max(currentAfterRowId, row.rowId);
          processedAny = true;
        }
        if (pausedMidBatch || rows.length < 200) break;
      }

      if (isStoreUnavailable()) {
        return;
      }
      if (pendingJoinDirty) {
        prefsStore!.setPendingJoinRowIds(pendingJoinRowIds);
      }
      if (tailMutationDirty) {
        prefsStore!.setTailMutationKeys(emittedMutationKeys);
      }
      if (processedAny && currentAfterRowId !== cursor.lastRowId) {
        writeSyncCursor({
          ...cursor,
          lastRowId: currentAfterRowId,
        });
      }
      prefsStore!.recordLastSeen(new Date(now()).toISOString());
      emitUiState();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      if (err instanceof ChatDbSchemaUnsupportedError) {
        await handleSchemaUnsupported(err);
        return;
      }
      if (err instanceof ChatDbAccessError) {
        await handleChatDbAccessFailure(err.probe);
        return;
      }
      throw err;
    }
  };

  const runConsistencyResyncInternal = async (targetEpoch: number): Promise<void> => {
    if (
      !reader ||
      !mapper ||
      isStoreUnavailable() ||
      !shouldEmitConversations()
    ) {
      return;
    }

    const cursor = readSyncCursor();
    if (!cursor.initialSyncDone) {
      return;
    }

    try {
      const cachedPolicy = store!.getPolicyCache()?.policy ?? null;
      const effectiveMinDateMs = resolveEffectiveMinDateMs({
        nowMs: now(),
        lookbackDays: 7,
        policySyncFrom: cachedPolicy?.syncFrom ?? null,
      });

      const mutatedRows = reader.readMutatedMessagesInWindow({
        maxRowId: cursor.lastRowId,
        minDateCocoaRaw: unixMsToCocoaNanoseconds(effectiveMinDateMs),
        minMutationCocoaRaw: cursor.lastMutationCocoaRaw,
        tailRowLookback: 64,
        limit: 500,
      });

      let maxMutationSeen = cursor.lastMutationCocoaRaw ?? 0;
      let pendingJoinDirty = false;
      let tailMutationDirty = false;
      for (const row of mutatedRows) {
        if (!reader || !mapper || isStoreUnavailable()) {
          return;
        }
        const mutKey = `${String(row.dateEditedCocoa ?? 0)}:${String(row.dateRetractedCocoa ?? 0)}`;
        const prevKey = emittedMutationKeys.get(row.rowId);
        const hasMutation =
          Boolean(row.dateEditedCocoa && Number(row.dateEditedCocoa) !== 0) ||
          Boolean(row.dateRetractedCocoa && Number(row.dateRetractedCocoa) !== 0);

        if (!hasMutation) {
          const isPendingJoin = pendingJoinRowIds.has(row.rowId);
          if (row.rowId <= cursor.lastRowId && !isPendingJoin) {
            continue;
          }
          if (prevKey !== undefined) {
            continue;
          }
        } else if (prevKey === mutKey) {
          continue;
        }

        const hasResolvableConversation = Boolean(
          row.chatGuid?.trim() || row.chatIdentifier?.trim(),
        );
        if (!hasResolvableConversation) {
          if (!pendingJoinRowIds.has(row.rowId)) {
            pendingJoinRowIds.add(row.rowId);
            pendingJoinDirty = true;
          }
          continue;
        }

        await ensureChatUpsertedForMessageRow(row.chatGuid, row.chatRowId);
        if (!reader || !mapper || isStoreUnavailable()) {
          return;
        }
        const events = mapper.mapMessageRow(row);
        if (events.length > 0) {
          const descriptors = extractTextingAttachmentDescriptors([row], events);
          const enqueued = await resolveAndEnqueueBatch(events, descriptors, targetEpoch);
          if (isStoreUnavailable()) {
            return;
          }
          if (!enqueued) {
            break;
          }
          recordEmittedMutationKey(row.rowId, mutKey);
          tailMutationDirty = true;
        }
        if (pendingJoinRowIds.delete(row.rowId)) {
          pendingJoinDirty = true;
        }

        if (typeof row.dateEditedCocoa === "number" && row.dateEditedCocoa > maxMutationSeen) {
          maxMutationSeen = row.dateEditedCocoa;
        }
        if (
          typeof row.dateRetractedCocoa === "number" &&
          row.dateRetractedCocoa > maxMutationSeen
        ) {
          maxMutationSeen = row.dateRetractedCocoa;
        }
      }

      if (isStoreUnavailable()) {
        return;
      }
      if (pendingJoinDirty) {
        prefsStore!.setPendingJoinRowIds(pendingJoinRowIds);
      }
      if (tailMutationDirty) {
        prefsStore!.setTailMutationKeys(emittedMutationKeys);
      }
      if (maxMutationSeen > (cursor.lastMutationCocoaRaw ?? 0)) {
        writeSyncCursor({
          ...cursor,
          lastMutationCocoaRaw: maxMutationSeen,
        });
      }
      prefsStore!.recordLastSeen(new Date(now()).toISOString());
      emitUiState();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      if (err instanceof ChatDbSchemaUnsupportedError) {
        await handleSchemaUnsupported(err);
        return;
      }
      if (err instanceof ChatDbAccessError) {
        await handleChatDbAccessFailure(err.probe);
        return;
      }
      throw err;
    }
  };

  function startWatchersAndPollers(): void {
    if (stopped || wiped || !reader) return;

    if (!pollTimer && (options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS) > 0) {
      pollTimer = setInterval(() => {
        void enqueueOrderedTask(runSyncTickInternal);
      }, options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS);
    }

    if (!resyncTimer && (options.resyncIntervalMs ?? DEFAULT_RESYNC_INTERVAL_MS) > 0) {
      resyncTimer = setInterval(() => {
        void enqueueOrderedTask(runConsistencyResyncInternal);
      }, options.resyncIntervalMs ?? DEFAULT_RESYNC_INTERVAL_MS);
    }

    if (options.watchChatDb !== false && !dbWatcher) {
      const dir = path.dirname(chatDbPath);
      const base = path.basename(chatDbPath);
      const allowedNames = new Set([base, `${base}-wal`, `${base}-shm`]);
      if (fs.existsSync(dir)) {
        try {
          dbWatcher = fs.watch(dir, (_eventType, filename) => {
            if (filename && !allowedNames.has(String(filename))) {
              return;
            }
            if (watchDebounceTimer) {
              clearTimeout(watchDebounceTimer);
            }
            watchDebounceTimer = setTimeout(() => {
              watchDebounceTimer = null;
              void enqueueOrderedTask(runSyncTickInternal);
            }, options.watchDebounceMs ?? DEFAULT_WATCH_DEBOUNCE_MS);
          });
          dbWatcher.on("error", () => {
            // Polling remains active as fallback if fs.watch fails.
          });
        } catch {
          // Polling remains active as fallback.
        }
      }
    }
  }

  function scheduleFdaReprobe(): void {
    if (stopped || wiped || fdaReprobeTimer) return;
    const intervalMs = options.fdaReprobeIntervalMs ?? DEFAULT_FDA_REPROBE_MS;
    if (intervalMs <= 0) return;
    fdaReprobeTimer = setInterval(() => {
      void probeFullDiskAccessInternal().catch((err) => {
        if (isDatabaseClosedError(err) || stopped || wiped) {
          return;
        }
        lastError = sanitizeErrorCode(err);
        options.onError?.(err);
        emitUiState();
      });
    }, intervalMs);
  }

  async function probeFullDiskAccessInternal(): Promise<TextingControlUiState> {
    if (isStoreUnavailable()) {
      return buildUiState();
    }

    try {
      const probe = fdaProbeFn(chatDbPath);
      if (!probe.ok) {
        fdaStatus = probe.status;
        closeReader();
        lastError = probe.errorCode;
        scheduleFdaReprobe();
        emitUiState();
        return buildUiState();
      }

      fdaStatus = "granted";
      if (fdaReprobeTimer) {
        clearInterval(fdaReprobeTimer);
        fdaReprobeTimer = null;
      }

      if (!reader) {
        try {
          reader = ChatDbReader.open({
            dbPath: chatDbPath,
            schemaOptions,
          });
          schemaUnsupported = false;
          schemaFamily = reader.schemaFamily;
          schemaErrorReason = null;
          if (
            lastError === "full_disk_access_denied" ||
            lastError === "chat_db_not_found" ||
            lastError === "schema_unsupported"
          ) {
            lastError = null;
          }
        } catch (err) {
          if (err instanceof ChatDbSchemaUnsupportedError) {
            await handleSchemaUnsupported(err);
            return buildUiState();
          }
          if (err instanceof ChatDbAccessError) {
            await handleChatDbAccessFailure(err.probe);
            return buildUiState();
          }
          throw err;
        }
      }

      await syncContactsInternal();
      if (isStoreUnavailable()) {
        return buildUiState();
      }
      await enqueueOrderedTask(runSyncTickInternal);
      if (isStoreUnavailable()) {
        return buildUiState();
      }
      startWatchersAndPollers();
      if (
        runtimeStarted &&
        !isEffectiveCapturePaused() &&
        !runtime?.isAuthPaused() &&
        !runtime?.updateGate.isIngestionPaused() &&
        !isStoreUnavailable()
      ) {
        await shell.setState({
          status: "connected",
          statusDetail: undefined,
          accountLabel: accountLabel ?? undefined,
        });
        if (isStoreUnavailable()) {
          return buildUiState();
        }
      }
      emitUiState();
      return buildUiState();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return buildUiState();
      }
      throw err;
    }
  }

  const getCustomMenuItems = (): readonly TrayMenuItem[] => {
    const items: TrayMenuItem[] = [
      {
        id: "toggle-pause",
        label: localCapturePaused ? "Resume Sync" : "Pause Sync",
        enabled: Boolean(runtime && !runtime.isWiped()),
        click: async () => {
          if (localCapturePaused) {
            await resumeCapture();
          } else {
            await pauseCapture();
          }
        },
      },
      {
        id: "manage-filters",
        label: "Manage Chat Filters...",
        click: async () => {
          await windowOpener?.("chats");
        },
      },
      {
        id: "permissions-onboarding",
        label: "Permissions & Catch-Up...",
        click: async () => {
          await windowOpener?.("onboarding");
        },
      },
    ];
    return items;
  };

  const disconnectAndUnlinkInternal = async (): Promise<TextingControlUiState> => {
    if (runtime && !runtime.isWiped() && !store?.isClosed()) {
      try {
        await runtime.heartbeatLoop.sendHeartbeatNow("disconnected", "user_unlink");
      } catch {
        // Best-effort disconnected heartbeat prior to local wipe.
      }
      await runtime.executeWipe({ reason: "user_unlink", takeover: false });
    }
    emitUiState();
    return buildUiState();
  };

  const shell: ConnectorShell = createConnectorShell({
    appName,
    clientVersion,
    platformInfo: adapters.info ?? getPlatformInfo(),
    tray: adapters.tray,
    loginItem: adapters.loginItem,
    permissions: adapters.permissions,
    updater: adapters.updater,
    quitOnDuplicateInstance: electronActive && !options.adapters,
    acquireSingleInstanceLock: adapters.acquireSingleInstanceLock,
    hooks: {
      getCustomMenuItems,
      onOpenSetup: async () => {
        await windowOpener?.("overview");
      },
      getDiagnosticsSnapshot: () => {
        if (!runtime) {
          throw new Error("Runtime not initialized.");
        }
        return runtime.getDiagnosticsSnapshot(deviceKey);
      },
      onExportDiagnostics: async (snapshot) => {
        writeDiagnosticsFile(snapshot);
        await windowOpener?.("diagnostics");
      },
      onUnlink: async () => {
        await disconnectAndUnlinkInternal();
      },
    },
  });

  adapters.updater.onStatus((evt) => {
    updaterStatus = evt;
    emitUiState();
  });

  const lockResult = await shell.start();
  if (!lockResult.singleInstanceAcquired) {
    shell.dispose();
    const emptyUiState = buildUiState();
    return {
      acquired: false,
      store: null,
      spoolStore: null,
      prefsStore: null,
      runtime: null,
      mapper: null,
      shell: null,
      tokenProvider: null,
      adapters: null,
      contactsAdapter: null,
      probeFullDiskAccess: async () => emptyUiState,
      openFullDiskAccessSettings: async () => {},
      requestContactsAccess: async () => emptyUiState,
      openContactsSettings: async () => {},
      skipContacts: async () => emptyUiState,
      refreshContacts: async () => emptyUiState,
      signInMnevie: async () => emptyUiState,
      setSyncSettings: async () => emptyUiState,
      setLocalFilterMode: async () => emptyUiState,
      toggleChatExcluded: async () => emptyUiState,
      toggleChatAttachments: async () => emptyUiState,
      isConversationAttachmentsEnabled: () => false,
      refreshChats: async () => emptyUiState,
      syncNow: async () => emptyUiState,
      resyncNow: async () => emptyUiState,
      pauseCapture: async () => emptyUiState,
      resumeCapture: async () => emptyUiState,
      disconnectAndUnlink: async () => emptyUiState,
      takeOverHere: async () => emptyUiState,
      refreshPolicy: async () => emptyUiState,
      checkForUpdates: async () => emptyUiState,
      downloadAndInstallUpdate: async () => emptyUiState,
      quitAndInstallUpdate: () => {},
      exportDiagnostics: async () => {
        throw new Error("Duplicate instance");
      },
      openWebChannelSettings: async () => {},
      getUiState: () => emptyUiState,
      onStateChanged: () => () => {},
      setWindowOpener: () => {},
      stop: async () => {},
    };
  }

  const initializeSessionStoresAndRuntime = async (): Promise<void> => {
    sessionEpoch += 1;
    ingestChain = Promise.resolve();
    wiped = false;
    stopWatchersAndTimers();
    closeReader();
    emittedChats.clear();
    emittedProfileSourceIds.clear();
    emittedConversationSourceIds.clear();
    metadataTransitionCounter = 0;
    emittedMutationKeys.clear();
    pendingJoinRowIds.clear();
    accountProfileEmitted = false;
    accountLabel = null;
    schemaUnsupported = false;
    schemaFamily = null;
    schemaErrorReason = null;
    fdaStatus = "unknown";
    runtimeStarted = false;

    fs.mkdirSync(path.dirname(adapters.paths.dbPath), { recursive: true, mode: 0o700 });
    store = await EncryptedConnectorStore.open({
      dbPath: adapters.paths.dbPath,
      secretStore,
      now,
    });
    const openedStore = store;
    const originalSetPolicyCache = openedStore.setPolicyCache.bind(openedStore);
    openedStore.setPolicyCache = (etag, policy) => {
      originalSetPolicyCache(etag, policy);
      if (!wiped && !stopped && !openedStore.isClosed()) {
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(policy);
        emitUiState();
      }
    };

    const existingMeta = store.getInstallationMetadata();
    deviceKey = options.deviceKey ?? existingMeta?.deviceKey ?? crypto.randomUUID();
    if (!existingMeta) {
      store.upsertInstallationMetadata({
        installationId: null,
        generation: 1,
        deviceKey,
        clientId,
        authState: options.personalToken ? "authenticated" : "signed_out",
      });
    }

    spoolStore = await TextingSpoolStore.open({
      store,
      secretStore,
    });

    prefsStore = new TextingPrefsStore({ store, now });
    for (const rowId of prefsStore.getPendingJoinRowIds()) {
      pendingJoinRowIds.add(rowId);
    }
    for (const [rowId, mutKey] of prefsStore.getTailMutationKeys()) {
      recordEmittedMutationKey(rowId, mutKey);
    }
    const metadataCache = prefsStore.getEmittedMetadataCache();
    metadataTransitionCounter = metadataCache.transitionCounter;
    for (const profileSourceId of metadataCache.profileSourceEventIds) {
      emittedProfileSourceIds.add(profileSourceId);
    }
    for (const [convExternalId, sourceEventId] of metadataCache.conversationSourceEventIds) {
      emittedConversationSourceIds.set(convExternalId, sourceEventId);
      emittedChats.add(convExternalId);
    }
    const syncPrefs = prefsStore.getSyncSettings();
    const contactsOnboarding = prefsStore.getContactsOnboarding();
    contactsSkipped = contactsOnboarding.skipped;
    contactsStatus = contactsOnboarding.skipped ? "skipped" : contactsOnboarding.lastStatus;
    localCapturePaused = syncPrefs.localCapturePaused;
    serverCapturePaused = false;
    lastError = null;

    tokenProvider = options.personalToken
      ? new PersonalTokenProvider({
          token: options.personalToken,
          secretStore,
          requireMneviePrefix: false,
        })
      : new OAuthPkceTokenProvider({
          clientId,
          clientVersion,
          deviceKey,
          deviceName: adapters.info.deviceName,
          authBaseUrl,
          resourceUrl: baseUrl,
          secretStore,
          fetchImpl: options.fetchImpl,
          openBrowser: async (authorizeUrl) => {
            await adapters.openExternalUrl(authorizeUrl);
          },
        });

    const initialWindow =
      options.syncWindow ??
      (syncPrefs.mode === "backfill"
        ? createBackfillSyncWindow(syncPrefs.backfillDays, { now: new Date(now()) })
        : createLiveSyncWindow(new Date(now())));

    mapper = new TextingToIngestMapper({
      now,
      syncWindow: initialWindow,
    });
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);

    const runtimeShell: ConnectorShell = {
      start: () => shell.start(),
      getState: () => shell.getState(),
      showStatusPopover: () => shell.showStatusPopover(),
      hideStatusPopover: () => shell.hideStatusPopover(),
      refreshMenu: () => shell.refreshMenu(),
      dispose: () => shell.dispose(),
      setState: async (partial) => {
        if (schemaUnsupported && partial.status === "connected") {
          return await shell.setState({
            ...partial,
            status: "requires_reconnect",
            statusDetail: "schema_unsupported",
          });
        }
        if (isEffectiveCapturePaused() && partial.status === "connected") {
          return await shell.setState({
            ...partial,
            status: "paused",
            statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
          });
        }
        return await shell.setState(partial);
      },
    };

    runtime = new ConnectorLifecycleRuntime({
      appId,
      clientVersion,
      baseUrl,
      store,
      tokenProvider,
      updater: adapters.updater,
      shell: runtimeShell,
      fetchImpl: options.fetchImpl,
      now,
      policyPollIntervalMs: options.policyPollIntervalMs,
      drainIntervalMs: options.drainIntervalMs,
      heartbeatIntervalMs: options.heartbeatIntervalMs,
      commandPollIntervalMs: options.commandPollIntervalMs,
      onPauseCapture: async () => {
        serverCapturePaused = true;
        emitUiState();
      },
      onResumeCapture: async () => {
        serverCapturePaused = false;
        if (schemaUnsupported) {
          await shell.setState({
            status: "requires_reconnect",
            statusDetail: "schema_unsupported",
          });
        } else if (localCapturePaused) {
          await shell.setState({ status: "paused", statusDetail: "user_paused" });
        } else if (
          !wiped &&
          !runtime?.isWiped() &&
          !runtime?.isAuthPaused() &&
          !runtime?.updateGate.isIngestionPaused()
        ) {
          const nextStatus: ConnectorShellStatus =
            fdaStatus === "granted"
              ? "connected"
              : store?.getInstallationMetadata()?.authState === "requires_reconnect"
                ? "requires_reconnect"
                : "reconnecting";
          await shell.setState({ status: nextStatus, statusDetail: undefined });
          if (runtimeStarted && !isStoreUnavailable()) {
            await syncContactsInternal();
            if (fdaStatus === "granted" && !isStoreUnavailable()) {
              void enqueueOrderedTask(runSyncTickInternal);
            }
          }
        }
        emitUiState();
      },
      onConfigChanged: async (policy) => {
        if (wiped || !store || store.isClosed()) return;
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(policy);
        emitUiState();
      },
      onRequiresReconnect: async ({ errorCode, reason }) => {
        lastError = errorCode;
        prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
        options.onRequiresReconnect?.(reason);
        emitUiState();
      },
      onProviderUnlink: async () => {
        sessionEpoch += 1;
        ingestChain = Promise.resolve();
        runtimeStarted = false;
        stopWatchersAndTimers();
        closeReader();
        if (spoolStore && !spoolStore.isClosed()) {
          spoolStore.close();
        }
      },
      onWiped: async (params) => {
        wiped = true;
        runtimeStarted = false;
        localCapturePaused = false;
        serverCapturePaused = false;
        emittedChats.clear();
        emittedProfileSourceIds.clear();
        emittedConversationSourceIds.clear();
        metadataTransitionCounter = 0;
        emittedMutationKeys.clear();
        pendingJoinRowIds.clear();
        takeoverDisplaced = params.takeover;
        lastError = params.takeover
          ? "Active on another computer"
          : params.reason === "user_unlink"
            ? null
            : params.reason;
        options.onWiped?.(params);
        emitUiState();
      },
      onError: (err) => {
        lastError = sanitizeErrorCode(err);
        options.onError?.(err);
        emitUiState();
      },
    });

    if (options.personalToken || (await tokenProvider.getStatus()) === "authenticated") {
      await runtime.start();
      runtimeStarted = true;
      if (!wiped && !runtime.isWiped() && !store.isClosed()) {
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(store.getPolicyCache()?.policy ?? null);
        if (isEffectiveCapturePaused()) {
          await shell.setState({
            status: schemaUnsupported ? "requires_reconnect" : "paused",
            statusDetail: schemaUnsupported
              ? "schema_unsupported"
              : serverCapturePaused
                ? "capture_disabled"
                : "user_paused",
          });
        }
      }
    }
    await syncContactsInternal();
  };

  await initializeSessionStoresAndRuntime();

  const startAuthenticatedRuntime = async (): Promise<void> => {
    if (!runtime || !store || store.isClosed() || wiped) return;
    if (runtime.isAuthPaused()) {
      await runtime.resumeAfterReconnect();
    } else if (!runtimeStarted) {
      await runtime.start();
    }
    runtimeStarted = true;
    if (!wiped && !runtime.isWiped() && !store.isClosed()) {
      lastPolicySyncAtIso = new Date(now()).toISOString();
      syncPolicyContext(store.getPolicyCache()?.policy ?? null);
      if (isEffectiveCapturePaused()) {
        await shell.setState({
          status: schemaUnsupported ? "requires_reconnect" : "paused",
          statusDetail: schemaUnsupported
            ? "schema_unsupported"
            : serverCapturePaused
              ? "capture_disabled"
              : "user_paused",
        });
      }
    }
    await probeFullDiskAccessInternal();
  };

  const signInMnevie = async (): Promise<TextingControlUiState> => {
    if (wiped || !runtime || runtime.isWiped() || !store || store.isClosed()) {
      return await takeOverHere();
    }
    if (tokenProvider instanceof OAuthPkceTokenProvider) {
      await tokenProvider.signIn();
    }
    const meta = store.getInstallationMetadata();
    if (meta) {
      store.upsertInstallationMetadata({
        ...meta,
        authState: "authenticated",
      });
    }
    await startAuthenticatedRuntime();
    emitUiState();
    return buildUiState();
  };

  const takeOverHere = async (): Promise<TextingControlUiState> => {
    if (!wiped && runtime && !runtime.isWiped() && !store?.isClosed()) {
      return await signInMnevie();
    }
    wiped = false;
    takeoverDisplaced = false;
    await initializeSessionStoresAndRuntime();
    if (tokenProvider instanceof OAuthPkceTokenProvider) {
      await tokenProvider.signIn();
    }
    if (!wiped && store && !store.isClosed()) {
      const meta = store.getInstallationMetadata();
      if (meta) {
        store.upsertInstallationMetadata({
          ...meta,
          authState: "authenticated",
        });
      }
    }
    if (!wiped && runtime && !runtime.isWiped()) {
      await startAuthenticatedRuntime();
    }
    emitUiState();
    return buildUiState();
  };

  const requestContactsAccess = async (): Promise<TextingControlUiState> => {
    if (isStoreUnavailable()) {
      return buildUiState();
    }
    try {
      const nextStatus = await contactsAdapter.requestAccess();
      if (isStoreUnavailable()) {
        return buildUiState();
      }
      prefsStore!.setContactsOnboarding({
        skipped: false,
        lastStatus: nextStatus,
        promptedAtIso: new Date(now()).toISOString(),
      });
      contactsSkipped = false;
      await syncContactsInternal();
      if (isStoreUnavailable()) {
        return buildUiState();
      }
      if (reader) {
        await refreshChatCatalogFromDb(shouldEmitConversations());
        if (isStoreUnavailable()) {
          return buildUiState();
        }
      }
      emitUiState();
      return buildUiState();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return buildUiState();
      }
      throw err;
    }
  };

  const skipContacts = async (): Promise<TextingControlUiState> => {
    if (isStoreUnavailable()) {
      return buildUiState();
    }
    prefsStore!.setContactsOnboarding({
      skipped: true,
      lastStatus: "skipped",
      promptedAtIso: new Date(now()).toISOString(),
    });
    contactsSkipped = true;
    contactsStatus = "skipped";
    contactsCount = 0;
    mapper?.setAddressBookContacts([]);
    if (reader) {
      await refreshChatCatalogFromDb(false);
      if (isStoreUnavailable()) {
        return buildUiState();
      }
    }
    emitUiState();
    return buildUiState();
  };

  const setSyncSettings = async (input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<TextingControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Preferences store is unavailable.");
    }
    const next = prefsStore.setSyncSettings({
      mode: input.mode,
      ...(input.backfillDays !== undefined ? { backfillDays: input.backfillDays } : {}),
    });

    if (next.mode === "backfill" && runtimeStarted && reader && !isEffectiveCapturePaused()) {
      await enqueueOrderedTask(async (targetEpoch) => {
        if (isStoreUnavailable()) {
          return;
        }
        const cursor = readSyncCursor();
        const anchor = new Date(now());
        const nextRowId = await runBackfillWindow(next.backfillDays, anchor, targetEpoch);
        if (isStoreUnavailable()) {
          return;
        }
        writeSyncCursor({
          lastRowId: Math.max(cursor.lastRowId, nextRowId),
          lastMutationCocoaRaw: cursor.lastMutationCocoaRaw,
          connectedAtIso: cursor.connectedAtIso,
          initialSyncDone: true,
        });
      });
    } else if (mapper && !options.syncWindow) {
      const anchor = new Date(now());
      mapper.setSyncWindow(
        next.mode === "backfill"
          ? createBackfillSyncWindow(next.backfillDays, { now: anchor })
          : createLiveSyncWindow(anchor),
      );
    }
    emitUiState();
    return buildUiState();
  };

  const setLocalFilterMode = async (
    filterMode: "opt_out" | "opt_in",
  ): Promise<TextingControlUiState> => {
    if (
      wiped ||
      !prefsStore ||
      !store ||
      store.isClosed() ||
      !spoolStore ||
      spoolStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("Preferences store is unavailable.");
    }
    prefsStore.setLocalFilterMode(filterMode);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const toggleChatExcluded = async (
    externalId: string,
    excluded: boolean,
  ): Promise<TextingControlUiState> => {
    if (
      wiped ||
      !prefsStore ||
      !store ||
      store.isClosed() ||
      !spoolStore ||
      spoolStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = normalizeTextingConversationId(externalId);
    prefsStore.setChatExcluded(normalizedId, excluded);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);

    if (excluded) {
      spoolStore.purgeExcludedConversationFromSpool(normalizedId);
      const catalogEntry = prefsStore
        .listChatCatalog()
        .find((entry) => entry.externalId === normalizedId);
      const convType = catalogEntry?.type ?? "direct";
      const title = catalogEntry?.title ?? undefined;
      if (runtime && runtimeStarted && !stopped && !wiped && !runtime.isWiped() && !store.isClosed()) {
        const baseDigest = shortHash(
          JSON.stringify({ externalId: normalizedId, type: convType, title: title ?? null }),
        );
        const canonicalExclBaseId = formatMetadataSourceEventId({
          prefix: "txt_conv_excl",
          externalId: normalizedId,
          digest: baseDigest,
        });
        const nextCounter = metadataTransitionCounter + 1;
        const excludedEvent: ConversationUpsertedEvent = {
          sourceEventId: formatMetadataSourceEventId({
            prefix: "txt_conv_excl",
            externalId: normalizedId,
            digest: baseDigest,
            sourceEventNonce: `t${nextCounter}`,
          }),
          kind: "conversation.upserted",
          occurredAt: new Date(now()).toISOString(),
          mode: "live",
          conversation: {
            externalId: normalizedId,
            type: convType,
            ...(title ? { title } : {}),
          },
          excluded: true,
        };
        runtime.enqueueEvent(excludedEvent);
        metadataTransitionCounter = nextCounter;
        emittedConversationSourceIds.set(normalizedId, canonicalExclBaseId);
        persistEmittedMetadataCache();
      }
    } else if (reader && mapper && runtimeStarted) {
      const chats = listAllChats(reader);
      const match = chats.find((c) => resolveChatExternalId(c) === normalizedId);
      if (match) {
        const participants = reader.getChatParticipants(match.rowId);
        const baseIncludeEvent = mapper.mapConversation({
          chat: match,
          participants,
          participantsComplete: true,
        });
        if (emittedConversationSourceIds.get(normalizedId) !== baseIncludeEvent.sourceEventId) {
          const nextCounter = metadataTransitionCounter + 1;
          const includeEvent = mapper.mapConversation({
            chat: match,
            participants,
            participantsComplete: true,
            sourceEventNonce: `t${nextCounter}`,
          });
          if (await enqueueEventsInOrder([includeEvent])) {
            metadataTransitionCounter = nextCounter;
            emittedChats.add(normalizedId);
            emittedConversationSourceIds.set(normalizedId, baseIncludeEvent.sourceEventId);
            persistEmittedMetadataCache();
          }
        }
      }
    }

    emitUiState();
    return buildUiState();
  };

  const toggleChatAttachments = async (
    externalId: string,
    enabled: boolean,
  ): Promise<TextingControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = normalizeTextingConversationId(externalId);
    if (enabled && mapper?.isConversationExcluded(normalizedId)) {
      throw new Error("Cannot enable attachments for an excluded chat.");
    }
    prefsStore.setChatAttachmentsEnabled(normalizedId, enabled);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const pauseCapture = async (): Promise<TextingControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    localCapturePaused = true;
    prefsStore.setSyncSettings({ localCapturePaused: true });
    await shell.setState({
      status: "paused",
      statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
    });
    if (runtime && runtimeStarted && !wiped && !runtime.isWiped()) {
      await runtime.heartbeatLoop.sendHeartbeatNow("paused", "user_paused").catch(() => {});
    }
    emitUiState();
    return buildUiState();
  };

  const resumeCapture = async (): Promise<TextingControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    localCapturePaused = false;
    prefsStore.setSyncSettings({ localCapturePaused: false });
    const updateBlocked = Boolean(runtime?.updateGate.isIngestionPaused());
    const nextStatus: ConnectorShellStatus = updateBlocked
      ? "update_required"
      : schemaUnsupported
        ? "requires_reconnect"
        : isEffectiveCapturePaused()
          ? "paused"
          : fdaStatus === "granted"
            ? "connected"
            : "requires_reconnect";
    const nextStatusDetail =
      nextStatus === "update_required"
        ? "connector_too_old"
        : schemaUnsupported
          ? "schema_unsupported"
          : nextStatus === "paused" && serverCapturePaused
            ? "capture_disabled"
            : fdaStatus !== "granted"
              ? "full_disk_access_denied"
              : undefined;
    await shell.setState({ status: nextStatus, statusDetail: nextStatusDetail });
    if (runtime && runtimeStarted && !wiped && !runtime.isWiped() && !store.isClosed()) {
      if (!isEffectiveCapturePaused() && !updateBlocked) {
        await syncContactsInternal();
        if (!wiped && !runtime.isWiped() && !store.isClosed() && fdaStatus === "granted") {
          await runtime.drainNow().catch(() => {});
          await enqueueOrderedTask(runSyncTickInternal);
        }
      }
      if (!wiped && !runtime.isWiped() && !store.isClosed()) {
        await runtime.heartbeatLoop
          .sendHeartbeatNow(
            nextStatus === "update_required" || nextStatus === "paused"
              ? "paused"
              : nextStatus === "requires_reconnect"
                ? "requires_reconnect"
                : "connected",
            nextStatusDetail,
          )
          .catch(() => {});
      }
    }
    emitUiState();
    return buildUiState();
  };

  const refreshPolicy = async (): Promise<TextingControlUiState> => {
    if (wiped || !runtime || !runtimeStarted || runtime.isWiped() || !store || store.isClosed()) {
      return buildUiState();
    }
    const res = await runtime.syncPolicyNow();
    if (res.halted || wiped || runtime.isWiped() || !store || store.isClosed()) {
      return buildUiState();
    }
    lastPolicySyncAtIso = new Date(now()).toISOString();
    syncPolicyContext(res.policy ?? store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const checkForUpdates = async (): Promise<TextingControlUiState> => {
    await adapters.updater.checkForUpdates();
    emitUiState();
    return buildUiState();
  };

  const downloadAndInstallUpdate = async (): Promise<TextingControlUiState> => {
    if (adapters.updater.downloadAndInstall) {
      await adapters.updater.downloadAndInstall();
    }
    emitUiState();
    return buildUiState();
  };

  const quitAndInstallUpdate = (): void => {
    adapters.updater.quitAndInstall();
  };

  const exportDiagnostics = async (): Promise<ExportDiagnosticsResult> => {
    if (!runtime) {
      throw new Error("Runtime not initialized.");
    }
    const snapshot = runtime.getDiagnosticsSnapshot(deviceKey);
    const filePath = writeDiagnosticsFile(snapshot);
    return { snapshot, filePath };
  };

  if (options.autoStartSync !== false) {
    await probeFullDiskAccessInternal();
  }

  return {
    acquired: true,
    get store() {
      return store;
    },
    get spoolStore() {
      return spoolStore;
    },
    get prefsStore() {
      return prefsStore;
    },
    get runtime() {
      return runtime;
    },
    get mapper() {
      return mapper;
    },
    get shell() {
      return shell;
    },
    get tokenProvider() {
      return tokenProvider;
    },
    get adapters() {
      return adapters;
    },
    contactsAdapter,
    probeFullDiskAccess: probeFullDiskAccessInternal,
    openFullDiskAccessSettings: async () => {
      await adapters.permissions.openSettings("full_disk_access");
    },
    requestContactsAccess,
    openContactsSettings: async () => {
      await adapters.permissions.openSettings("contacts");
    },
    skipContacts,
    refreshContacts: async (refreshOpts) => {
      await syncContactsInternal(refreshOpts);
      return buildUiState();
    },
    signInMnevie,
    setSyncSettings,
    setLocalFilterMode,
    toggleChatExcluded,
    toggleChatAttachments,
    isConversationAttachmentsEnabled: (conversationExternalId: string) =>
      effectiveAttachmentsEnabledIds.has(
        normalizeTextingConversationId(conversationExternalId),
      ),
    refreshChats: async () => {
      await enqueueOrderedTask(async () => {
        await refreshChatCatalogFromDb(shouldEmitConversations());
      });
      return buildUiState();
    },
    syncNow: async () => {
      await enqueueOrderedTask(runSyncTickInternal);
      return buildUiState();
    },
    resyncNow: async () => {
      await enqueueOrderedTask(runConsistencyResyncInternal);
      return buildUiState();
    },
    pauseCapture,
    resumeCapture,
    disconnectAndUnlink: disconnectAndUnlinkInternal,
    takeOverHere,
    refreshPolicy,
    checkForUpdates,
    downloadAndInstallUpdate,
    quitAndInstallUpdate,
    exportDiagnostics,
    openWebChannelSettings: async () => {
      await adapters.openExternalUrl(webChannelSettingsUrl);
    },
    getUiState: buildUiState,
    onStateChanged: (listener) => {
      uiListeners.add(listener);
      return () => {
        uiListeners.delete(listener);
      };
    },
    setWindowOpener: (opener) => {
      windowOpener = opener;
    },
    stop: async () => {
      if (stopped) return;
      stopped = true;
      sessionEpoch += 1;
      ingestChain = Promise.resolve();
      runtimeStarted = false;
      emittedChats.clear();
      emittedProfileSourceIds.clear();
      emittedConversationSourceIds.clear();
      emittedMutationKeys.clear();
      pendingJoinRowIds.clear();
      stopWatchersAndTimers();
      closeReader();
      uiListeners.clear();
      runtime?.stop();
      if (spoolStore && !spoolStore.isClosed()) {
        spoolStore.close();
      }
      if (store && !store.isClosed()) {
        store.close();
      }
      shell.dispose();
    },
  };
}
