import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type {
  ConnectorActionResult,
  ConnectorPluginContext,
  ConnectorSnapshot,
  ConnectorStatus,
  IncomingChatFilterApi,
  IncomingConnectorInstance,
  IncomingFilterState,
  LocalAttachmentHandle,
  NormalizedIncomingEvent,
} from "@mnevie/connector-core";
import {
  buildSanitizedDiagnosticsSnapshot,
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import {
  EncryptedConnectorStore,
  EncryptedDatabaseError,
} from "@mnevie/connector-kit/storage";
import type {
  ConversationUpsertedEvent,
  IngestEvent,
} from "@mnevie/ingestion-protocol";
import {
  MacOsContactsAdapter,
  type ContactsLookupPort,
} from "../contacts/contacts-adapter.js";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  TextingToIngestMapper,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  extractTextingAttachmentDescriptors,
  formatMetadataSourceEventId,
  type TextingAttachmentDescriptor,
} from "../mapper/texting-to-ingest.js";
import {
  buildLocalAttachmentHandlesByEvent,
  getDefaultAttachmentsRootDir,
} from "../media/local-attachments.js";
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
import type { ChatDbSchemaFamily, VerifySchemaOptions } from "../reader/schema-guard.js";
import {
  MAX_CHAT_CATALOG_ENTRIES,
  OFFLINE_NUDGE_THRESHOLD_MS,
  TextingPrefsStore,
  normalizeTextingConversationId,
} from "../store/texting-prefs.js";
import type {
  AppleMessagesConfig,
  ContactsPermissionStatus,
  FdaStatus,
} from "../types.js";
import { buildAppleMessagesConnectorSnapshot } from "../ui-view.js";

export const APPLE_MESSAGES_SOURCE_ID = "apple-messages" as const;
export const APPLE_MESSAGES_SYNC_CURSOR_SCOPE = "apple_messages_chat_db_v1" as const;
export const LEGACY_TEXTING_SYNC_CURSOR_SCOPE = "texting_chat_db_v1" as const;

const DEFAULT_FDA_REPROBE_MS = 2_000;
const DEFAULT_POLL_INTERVAL_MS = 5_000;
const DEFAULT_RESYNC_INTERVAL_MS = 30_000;
const DEFAULT_WATCH_DEBOUNCE_MS = 200;
const CHAT_LIST_PAGE_SIZE = 500;
const MAX_RECENT_ERRORS = 20;

interface AppleMessagesSyncCursor {
  lastRowId: number;
  lastMutationCocoaRaw: number | null;
  connectedAtIso: string;
  initialSyncDone: boolean;
}

interface RecentErrorRecord {
  timestamp: string;
  error: unknown;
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

function isDatabaseClosedError(err: unknown): boolean {
  return err instanceof EncryptedDatabaseError && err.code === "database_closed";
}

function parseBooleanishError(err: unknown): string {
  return sanitizeErrorCode(err);
}

export class AppleMessagesIncomingInstance implements IncomingConnectorInstance {
  readonly filters: IncomingChatFilterApi;

  private readonly ctx: ConnectorPluginContext<AppleMessagesConfig>;
  private readonly config: AppleMessagesConfig;
  private readonly sourceId: string;
  private readonly now: () => number;
  private readonly chatDbPath: string;
  private readonly attachmentsRootDir: string;
  private readonly schemaOptions: VerifySchemaOptions;
  private readonly contactsAdapter: ContactsLookupPort;
  private readonly fdaProbeFn: (dbPath: string) => FullDiskAccessProbeResult;
  private readonly store: EncryptedConnectorStore;
  private readonly prefsStore: TextingPrefsStore;
  private readonly mapper: TextingToIngestMapper;

  private reader: ChatDbReader | null = null;
  private started = false;
  private stopped = false;
  private unavailableReason: string | null = null;

  private localCapturePaused = false;
  private schemaUnsupported = false;
  private schemaFamily: ChatDbSchemaFamily | null = null;
  private schemaErrorReason: string | null = null;
  private fdaStatus: FdaStatus = "unknown";
  private contactsStatus: ContactsPermissionStatus = "not_determined";
  private contactsSkipped = false;
  private contactsCount = 0;
  private accountLabel: string | null = null;
  private accountProfileEmitted = false;
  private lastError: string | null = null;
  private emittedEventsCount = 0;
  private readonly recentErrors: RecentErrorRecord[] = [];

  private sessionEpoch = 0;
  private ingestChain: Promise<void> = Promise.resolve();

  private fdaReprobeTimer: ReturnType<typeof setInterval> | null = null;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private resyncTimer: ReturnType<typeof setInterval> | null = null;
  private watchDebounceTimer: ReturnType<typeof setTimeout> | null = null;
  private dbWatcher: fs.FSWatcher | null = null;

  private readonly stateListeners = new Set<(snapshot: ConnectorSnapshot) => void>();
  private readonly eventListeners = new Set<
    (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>
  >();

  private readonly emittedChats = new Set<string>();
  private readonly emittedProfileSourceIds = new Set<string>();
  private readonly emittedConversationSourceIds = new Map<string, string>();
  private metadataTransitionCounter = 0;
  private readonly emittedMutationKeys = new Map<number, string>();
  private readonly pendingJoinRowIds = new Set<number>();

  private constructor(params: {
    ctx: ConnectorPluginContext<AppleMessagesConfig>;
    store: EncryptedConnectorStore;
    prefsStore: TextingPrefsStore;
    mapper: TextingToIngestMapper;
  }) {
    this.ctx = params.ctx;
    this.config = params.ctx.config ?? {};
    this.sourceId = params.ctx.connectorId || APPLE_MESSAGES_SOURCE_ID;
    this.now = this.config.now ?? (() => Date.now());
    this.chatDbPath = this.config.chatDbPath ?? getDefaultChatDbPath();
    this.attachmentsRootDir =
      this.config.attachmentsRootDir ?? getDefaultAttachmentsRootDir();
    this.schemaOptions = this.config.schemaOptions ?? { requirePropertiesTable: true };
    this.contactsAdapter = this.config.contactsAdapter ?? new MacOsContactsAdapter();
    this.fdaProbeFn = this.config.checkFullDiskAccessImpl ?? checkFullDiskAccess;
    this.store = params.store;
    this.prefsStore = params.prefsStore;
    this.mapper = params.mapper;

    this.restorePersistedState();

    this.filters = {
      getFilterState: () => this.buildFilterState(),
      setFilterMode: async (mode) => {
        await this.setLocalFilterModeInternal(mode);
      },
      toggleChatExcluded: async (externalId, excluded) => {
        await this.toggleChatExcludedInternal(externalId, excluded);
      },
      toggleChatAttachments: async (externalId, enabled) => {
        await this.toggleChatAttachmentsInternal(externalId, enabled);
      },
      refreshChats: async () => {
        await this.refreshChatsInternal();
      },
    };
  }

  static async create(
    ctx: ConnectorPluginContext<AppleMessagesConfig>,
  ): Promise<AppleMessagesIncomingInstance> {
    const config = ctx.config ?? {};
    const now = config.now ?? (() => Date.now());

    fs.mkdirSync(path.dirname(ctx.paths.dbPath), { recursive: true, mode: 0o700 });
    const store = await EncryptedConnectorStore.open({
      dbPath: ctx.paths.dbPath,
      secretStore: ctx.secretStore,
      now,
    });

    const prefsStore = new TextingPrefsStore({ store, now });
    const syncPrefs = prefsStore.getSyncSettings();
    const initialWindow =
      config.syncWindow ??
      (syncPrefs.mode === "backfill"
        ? createBackfillSyncWindow(syncPrefs.backfillDays, { now: new Date(now()) })
        : createLiveSyncWindow(new Date(now())));

    const mapper = new TextingToIngestMapper({
      now,
      syncWindow: initialWindow,
    });

    const instance = new AppleMessagesIncomingInstance({
      ctx,
      store,
      prefsStore,
      mapper,
    });
    instance.syncLocalPolicyToMapper();
    return instance;
  }

  private restorePersistedState(): void {
    for (const rowId of this.prefsStore.getPendingJoinRowIds()) {
      this.pendingJoinRowIds.add(rowId);
    }
    for (const [rowId, mutKey] of this.prefsStore.getTailMutationKeys()) {
      this.recordEmittedMutationKey(rowId, mutKey);
    }
    const metadataCache = this.prefsStore.getEmittedMetadataCache();
    this.metadataTransitionCounter = metadataCache.transitionCounter;
    for (const profileSourceId of metadataCache.profileSourceEventIds) {
      this.emittedProfileSourceIds.add(profileSourceId);
    }
    for (const [convExternalId, sourceEventId] of metadataCache.conversationSourceEventIds) {
      this.emittedConversationSourceIds.set(convExternalId, sourceEventId);
      this.emittedChats.add(convExternalId);
    }

    const syncPrefs = this.prefsStore.getSyncSettings();
    const contactsOnboarding = this.prefsStore.getContactsOnboarding();
    this.contactsSkipped = contactsOnboarding.skipped;
    this.contactsStatus = contactsOnboarding.skipped
      ? "skipped"
      : contactsOnboarding.lastStatus;
    this.localCapturePaused = syncPrefs.localCapturePaused;
  }

  private isStoreUnavailable(): boolean {
    return this.stopped || this.store.isClosed();
  }

  private isPlatformUnsupported(): boolean {
    return (
      this.ctx.platform !== "macos" &&
      !this.config.chatDbPath &&
      !this.config.checkFullDiskAccessImpl
    );
  }

  private isEffectiveCapturePaused(): boolean {
    return this.localCapturePaused || this.schemaUnsupported;
  }

  private isConversationAttachmentsEnabled(conversationExternalId: string): boolean {
    if (this.isStoreUnavailable()) {
      return false;
    }
    return this.mapper.isConversationAttachmentsEnabled(
      normalizeTextingConversationId(conversationExternalId),
    );
  }

  private shouldEmitEvents(): boolean {
    return (
      this.started &&
      !this.stopped &&
      !this.unavailableReason &&
      !this.isEffectiveCapturePaused() &&
      !this.store.isClosed()
    );
  }

  private recordError(err: unknown): void {
    const code = parseBooleanishError(err);
    this.lastError = code;
    this.recentErrors.push({
      timestamp: new Date(this.now()).toISOString(),
      error: err,
    });
    if (this.recentErrors.length > MAX_RECENT_ERRORS) {
      this.recentErrors.splice(0, this.recentErrors.length - MAX_RECENT_ERRORS);
    }
    this.ctx.logger.error(code, err);
    this.ctx.onError(err);
  }

  private recordEmittedMutationKey(rowId: number, mutKey: string): void {
    this.emittedMutationKeys.delete(rowId);
    this.emittedMutationKeys.set(rowId, mutKey);
  }

  private persistEmittedMetadataCache(): void {
    if (this.isStoreUnavailable()) {
      return;
    }
    this.prefsStore.setEmittedMetadataCache({
      transitionCounter: this.metadataTransitionCounter,
      profileSourceEventIds: this.emittedProfileSourceIds,
      conversationSourceEventIds: this.emittedConversationSourceIds,
    });
  }

  private syncLocalPolicyToMapper(): void {
    if (this.isStoreUnavailable()) return;
    const localPolicy = this.prefsStore.getLocalFilterPolicy();
    const excluded = new Set<string>();
    for (const id of localPolicy.excludedIds) {
      const norm = normalizeTextingConversationId(id);
      if (norm) excluded.add(norm);
    }

    const attachmentsEnabled = new Set<string>();
    const localDisabled = new Set(localPolicy.attachmentsDisabledIds);
    for (const id of localPolicy.attachmentsEnabledIds) {
      const normalized = normalizeTextingConversationId(id);
      if (normalized && !excluded.has(normalized) && !localDisabled.has(normalized)) {
        attachmentsEnabled.add(normalized);
      }
    }

    this.mapper.setPolicy({
      excludedConversationIds: excluded,
      filterMode: localPolicy.filterMode,
      ...(localPolicy.filterMode === "opt_in"
        ? { includedConversationIds: localPolicy.includedIds }
        : {}),
      attachmentsEnabledConversationIds: attachmentsEnabled,
    });
  }

  private buildFilterState(): IncomingFilterState {
    if (this.isStoreUnavailable()) {
      return {
        filterMode: "opt_out",
        includedCount: 0,
        excludedCount: 0,
        chats: [],
      };
    }

    const localPolicy = this.prefsStore.getLocalFilterPolicy();
    const excludedSet = new Set(localPolicy.excludedIds);
    const includedSet = new Set(localPolicy.includedIds);
    const attachOnSet = new Set(localPolicy.attachmentsEnabledIds);
    const attachOffSet = new Set(localPolicy.attachmentsDisabledIds);

    const catalog = this.prefsStore.listChatCatalog();
    let includedCount = 0;
    let excludedCount = 0;

    const chats = catalog.map((entry) => {
      const excluded =
        excludedSet.has(entry.externalId) ||
        (localPolicy.filterMode === "opt_in" && !includedSet.has(entry.externalId));
      if (excluded) {
        excludedCount += 1;
      } else {
        includedCount += 1;
      }
      const attachmentsEnabled =
        !excluded &&
        !attachOffSet.has(entry.externalId) &&
        attachOnSet.has(entry.externalId);
      const displayName =
        entry.title && entry.title.trim().length > 0 ? entry.title.trim() : entry.externalId;

      return {
        externalId: entry.externalId,
        displayName,
        isGroup: entry.type === "group",
        excluded,
        attachmentsEnabled,
        lastMessageAtIso: entry.lastActivityIso,
      };
    });

    return {
      filterMode: localPolicy.filterMode,
      includedCount,
      excludedCount,
      chats,
    };
  }

  private evaluateOfflineNudge(): {
    lastSeenAtIso: string | null;
    offlineSinceIso: string | null;
    offlineNudgeActive: boolean;
  } {
    if (this.isStoreUnavailable()) {
      return {
        lastSeenAtIso: null,
        offlineSinceIso: null,
        offlineNudgeActive: false,
      };
    }

    const activity = this.prefsStore.getRuntimeActivity();
    const isConnectedLocally =
      this.fdaStatus === "granted" &&
      !this.schemaUnsupported &&
      this.started &&
      !this.unavailableReason &&
      !this.isEffectiveCapturePaused();

    const effectiveOfflineSince =
      !isConnectedLocally && (activity.offlineSinceIso || activity.lastSeenAtIso)
        ? (activity.offlineSinceIso ?? activity.lastSeenAtIso)
        : null;

    if (!effectiveOfflineSince) {
      return {
        lastSeenAtIso: activity.lastSeenAtIso,
        offlineSinceIso: null,
        offlineNudgeActive: false,
      };
    }

    const sinceMs = Date.parse(effectiveOfflineSince);
    const offlineMs = Number.isFinite(sinceMs) ? Math.max(0, this.now() - sinceMs) : 0;
    const offlineNudgeActive = offlineMs >= OFFLINE_NUDGE_THRESHOLD_MS;

    if (
      offlineNudgeActive &&
      activity.offlineNudgeNotifiedForSinceIso !== effectiveOfflineSince
    ) {
      this.prefsStore.markOfflineNudgeNotified(effectiveOfflineSince);
      if (this.ctx.notifications.isSupported()) {
        this.ctx.notifications.show({
          title: `${this.ctx.appName}: Apple Messages Offline`,
          body: "Messages capture has been inactive for over 24 hours. Open Messaging Connector to check status.",
        });
      }
    }

    return {
      lastSeenAtIso: activity.lastSeenAtIso,
      offlineSinceIso: effectiveOfflineSince,
      offlineNudgeActive,
    };
  }

  private deriveStatus(): ConnectorStatus {
    if (this.unavailableReason) {
      return "unavailable";
    }
    if (this.localCapturePaused) {
      return "paused";
    }
    if (this.schemaUnsupported) {
      return "requires_reconnect";
    }
    if (
      this.fdaStatus === "full_disk_access_denied" ||
      this.fdaStatus === "chat_db_not_found" ||
      this.fdaStatus === "chat_db_invalid" ||
      this.fdaStatus === "database_busy" ||
      this.fdaStatus === "database_corrupt"
    ) {
      return "requires_reconnect";
    }
    if (this.started && this.fdaStatus === "granted") {
      return "connected";
    }
    return "disconnected";
  }

  getSnapshot(): ConnectorSnapshot {
    const syncSettings = !this.isStoreUnavailable()
      ? this.prefsStore.getSyncSettings()
      : { mode: "live" as const, backfillDays: 7, localCapturePaused: this.localCapturePaused };
    const localPolicy = !this.isStoreUnavailable()
      ? this.prefsStore.getLocalFilterPolicy()
      : { filterMode: "opt_out" as const };
    const chatsCount = !this.isStoreUnavailable()
      ? this.prefsStore.listChatCatalog().length
      : 0;
    const offline = this.evaluateOfflineNudge();

    return buildAppleMessagesConnectorSnapshot({
      status: this.deriveStatus(),
      unavailableReason: this.unavailableReason,
      started: this.started,
      fdaStatus: this.fdaStatus,
      schemaSupported: !this.schemaUnsupported,
      schemaFamily: this.schemaFamily,
      schemaErrorReason: this.schemaErrorReason,
      contactsStatus: this.contactsStatus,
      contactsSkipped: this.contactsSkipped,
      contactsCount: this.contactsCount,
      syncSettings: {
        ...syncSettings,
        localCapturePaused: this.localCapturePaused || syncSettings.localCapturePaused,
      },
      filterMode: localPolicy.filterMode,
      chatsCount,
      emittedEventsCount: this.emittedEventsCount,
      accountLabel: this.accountLabel,
      lastSeenAtIso: offline.lastSeenAtIso,
      offlineSinceIso: offline.offlineSinceIso,
      offlineNudgeActive: offline.offlineNudgeActive,
      lastError: this.lastError,
    });
  }

  onStateChanged(listener: (snapshot: ConnectorSnapshot) => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  onEvents(
    listener: (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>,
  ): () => void {
    this.eventListeners.add(listener);
    return () => {
      this.eventListeners.delete(listener);
    };
  }

  private emitStateChanged(): void {
    if (this.stopped || this.stateListeners.size === 0) return;
    const snapshot = this.getSnapshot();
    for (const listener of this.stateListeners) {
      try {
        listener(snapshot);
      } catch {
        // Ignore listener errors.
      }
    }
  }

  private async emitEvents(
    events: readonly IngestEvent[],
    descriptors: readonly TextingAttachmentDescriptor[] = [],
  ): Promise<boolean> {
    if (!this.shouldEmitEvents() || events.length === 0) {
      return false;
    }

    const receivedAtIso = new Date(this.now()).toISOString();
    const attachmentHandleMap =
      descriptors.length > 0
        ? buildLocalAttachmentHandlesByEvent(events, descriptors, {
            attachmentsRootDir: this.attachmentsRootDir,
            isHalted: () => this.stopped || !this.started || this.store.isClosed(),
            isPaused: () => this.isEffectiveCapturePaused(),
            isConversationAttachmentsEnabled: (conversationExternalId) =>
              this.isConversationAttachmentsEnabled(conversationExternalId),
          })
        : new Map<number, LocalAttachmentHandle[]>();

    const normalized: NormalizedIncomingEvent[] = events.map((event, idx) => {
      let handles: LocalAttachmentHandle[] | undefined;
      if (
        (event.kind === "message.created" || event.kind === "message.edited") &&
        event.message.attachments &&
        event.message.attachments.length > 0 &&
        this.mapper.isConversationAttachmentsEnabled(event.conversation.externalId)
      ) {
        handles = attachmentHandleMap.get(idx);
      }
      return {
        sourceId: this.sourceId,
        event,
        receivedAtIso,
        ...(handles && handles.length > 0 ? { attachments: handles } : {}),
      };
    });

    this.emittedEventsCount += normalized.length;

    for (const listener of this.eventListeners) {
      try {
        await listener(normalized);
      } catch (err) {
        this.recordError(err);
      }
    }
    return true;
  }

  private async emitExclusionTombstone(externalId: string): Promise<void> {
    if (!this.started || this.stopped || this.store.isClosed()) {
      return;
    }
    const catalogEntry = this.prefsStore
      .listChatCatalog()
      .find((entry) => entry.externalId === externalId);
    const convType = catalogEntry?.type ?? "direct";
    const title = catalogEntry?.title ?? undefined;

    const baseDigest = shortHash(
      JSON.stringify({ externalId, type: convType, title: title ?? null }),
    );
    const canonicalExclBaseId = formatMetadataSourceEventId({
      prefix: "txt_conv_excl",
      externalId,
      digest: baseDigest,
    });
    const nextCounter = this.metadataTransitionCounter + 1;
    const excludedEvent: ConversationUpsertedEvent = {
      sourceEventId: formatMetadataSourceEventId({
        prefix: "txt_conv_excl",
        externalId,
        digest: baseDigest,
        sourceEventNonce: `t${nextCounter}`,
      }),
      kind: "conversation.upserted",
      occurredAt: new Date(this.now()).toISOString(),
      mode: "live",
      conversation: {
        externalId,
        type: convType,
        ...(title ? { title } : {}),
      },
      excluded: true,
    };

    const normalized: NormalizedIncomingEvent = {
      sourceId: this.sourceId,
      event: excludedEvent,
      receivedAtIso: new Date(this.now()).toISOString(),
    };
    this.emittedEventsCount += 1;
    for (const listener of this.eventListeners) {
      try {
        await listener([normalized]);
      } catch (err) {
        this.recordError(err);
      }
    }

    this.metadataTransitionCounter = nextCounter;
    this.emittedConversationSourceIds.set(externalId, canonicalExclBaseId);
    this.persistEmittedMetadataCache();
  }

  private enqueueOrderedTask(
    task: (targetEpoch: number) => Promise<void> | void,
  ): Promise<void> {
    const targetEpoch = this.sessionEpoch;
    const run = async (): Promise<void> => {
      if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
        return;
      }
      await task(targetEpoch);
    };
    const next = this.ingestChain.then(run, run).catch((err) => {
      if (
        this.stopped ||
        targetEpoch !== this.sessionEpoch ||
        isDatabaseClosedError(err)
      ) {
        return;
      }
      this.recordError(err);
      this.emitStateChanged();
    });
    this.ingestChain = next;
    return next;
  }

  private readSyncCursor(): AppleMessagesSyncCursor {
    if (this.store.isClosed()) {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(this.now()).toISOString(),
        initialSyncDone: false,
      };
    }
    const existing =
      this.store.getSyncCursor(APPLE_MESSAGES_SYNC_CURSOR_SCOPE) ??
      this.store.getSyncCursor(LEGACY_TEXTING_SYNC_CURSOR_SCOPE);
    if (!existing) {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(this.now()).toISOString(),
        initialSyncDone: false,
      };
    }
    try {
      const parsed = JSON.parse(existing.cursorJson) as Partial<AppleMessagesSyncCursor>;
      return {
        lastRowId: typeof parsed.lastRowId === "number" ? parsed.lastRowId : 0,
        lastMutationCocoaRaw:
          typeof parsed.lastMutationCocoaRaw === "number" ? parsed.lastMutationCocoaRaw : null,
        connectedAtIso:
          typeof parsed.connectedAtIso === "string"
            ? parsed.connectedAtIso
            : new Date(this.now()).toISOString(),
        initialSyncDone: Boolean(parsed.initialSyncDone),
      };
    } catch {
      return {
        lastRowId: 0,
        lastMutationCocoaRaw: null,
        connectedAtIso: new Date(this.now()).toISOString(),
        initialSyncDone: false,
      };
    }
  }

  private writeSyncCursor(cursor: AppleMessagesSyncCursor): void {
    if (this.isStoreUnavailable()) return;
    this.store.setSyncCursor(
      APPLE_MESSAGES_SYNC_CURSOR_SCOPE,
      JSON.stringify(cursor),
      this.now(),
    );
  }

  private stopWatchersAndTimers(): void {
    if (this.fdaReprobeTimer) {
      clearInterval(this.fdaReprobeTimer);
      this.fdaReprobeTimer = null;
    }
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.resyncTimer) {
      clearInterval(this.resyncTimer);
      this.resyncTimer = null;
    }
    if (this.watchDebounceTimer) {
      clearTimeout(this.watchDebounceTimer);
      this.watchDebounceTimer = null;
    }
    if (this.dbWatcher) {
      try {
        this.dbWatcher.close();
      } catch {
        // ignore watcher close errors
      }
      this.dbWatcher = null;
    }
  }

  private closeReader(): void {
    if (this.reader) {
      try {
        this.reader.close();
      } catch {
        // ignore close errors
      }
      this.reader = null;
    }
  }

  private scheduleFdaReprobe(): void {
    if (this.stopped || !this.started || this.fdaReprobeTimer) return;
    const intervalMs = this.config.fdaReprobeIntervalMs ?? DEFAULT_FDA_REPROBE_MS;
    if (intervalMs <= 0) return;
    this.fdaReprobeTimer = setInterval(() => {
      void this.probeFullDiskAccessInternal().catch((err) => {
        if (isDatabaseClosedError(err) || this.stopped) {
          return;
        }
        this.recordError(err);
        this.emitStateChanged();
      });
    }, intervalMs);
  }

  private startWatchersAndPollers(): void {
    if (this.stopped || !this.started || !this.reader) return;

    const pollIntervalMs = this.config.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    if (!this.pollTimer && pollIntervalMs > 0) {
      this.pollTimer = setInterval(() => {
        void this.enqueueOrderedTask((epoch) => this.runSyncTickInternal(epoch));
      }, pollIntervalMs);
    }

    const resyncIntervalMs = this.config.resyncIntervalMs ?? DEFAULT_RESYNC_INTERVAL_MS;
    if (!this.resyncTimer && resyncIntervalMs > 0) {
      this.resyncTimer = setInterval(() => {
        void this.enqueueOrderedTask((epoch) => this.runConsistencyResyncInternal(epoch));
      }, resyncIntervalMs);
    }

    if (this.config.watchChatDb !== false && !this.dbWatcher) {
      const dir = path.dirname(this.chatDbPath);
      const base = path.basename(this.chatDbPath);
      const allowedNames = new Set([base, `${base}-wal`, `${base}-shm`]);
      if (fs.existsSync(dir)) {
        try {
          this.dbWatcher = fs.watch(dir, (_eventType, filename) => {
            if (filename && !allowedNames.has(String(filename))) {
              return;
            }
            if (this.watchDebounceTimer) {
              clearTimeout(this.watchDebounceTimer);
            }
            this.watchDebounceTimer = setTimeout(() => {
              this.watchDebounceTimer = null;
              void this.enqueueOrderedTask((epoch) => this.runSyncTickInternal(epoch));
            }, this.config.watchDebounceMs ?? DEFAULT_WATCH_DEBOUNCE_MS);
          });
          this.dbWatcher.on("error", () => {
            // Polling remains active as fallback if fs.watch fails.
          });
        } catch {
          // Polling remains active as fallback.
        }
      }
    }
  }

  private handleSchemaUnsupported(err: ChatDbSchemaUnsupportedError): void {
    this.closeReader();
    this.schemaUnsupported = true;
    this.schemaFamily = null;
    this.schemaErrorReason = err.message;
    this.lastError = "schema_unsupported";
    this.ctx.logger.warn("chat_db_schema_unsupported", {
      errorCode: err.errorCode,
    });
    if (!this.isStoreUnavailable()) {
      this.prefsStore.markOfflineIfUnset(new Date(this.now()).toISOString());
    }
    this.emitStateChanged();
  }

  private handleChatDbAccessFailure(probeFailure: {
    status: FdaStatus;
    errorCode: string;
  }): void {
    this.closeReader();
    this.fdaStatus = probeFailure.status;
    this.lastError = probeFailure.errorCode;
    if (!this.isStoreUnavailable()) {
      this.prefsStore.markOfflineIfUnset(new Date(this.now()).toISOString());
    }
    this.scheduleFdaReprobe();
    this.emitStateChanged();
  }

  private async syncContactsInternal(opts: { forceEmit?: boolean } = {}): Promise<void> {
    if (this.isStoreUnavailable()) {
      return;
    }
    try {
      const onboarding = this.prefsStore.getContactsOnboarding();
      this.contactsSkipped = onboarding.skipped;
      if (onboarding.skipped) {
        this.contactsStatus = "skipped";
        this.contactsCount = 0;
        this.mapper.setAddressBookContacts([]);
        this.emitStateChanged();
        return;
      }

      const status = await this.contactsAdapter.getAuthorizationStatus();
      if (this.isStoreUnavailable()) return;
      if (status !== "authorized") {
        this.contactsStatus = status;
        this.contactsCount = 0;
        this.mapper.setAddressBookContacts([]);
        this.prefsStore.setContactsOnboarding({ lastStatus: status });
        this.emitStateChanged();
        return;
      }

      const loaded = await this.contactsAdapter.loadContacts();
      if (this.isStoreUnavailable()) return;
      if (loaded.status !== "authorized") {
        this.contactsStatus = loaded.status;
        this.contactsCount = 0;
        this.mapper.setAddressBookContacts([]);
        this.prefsStore.setContactsOnboarding({ lastStatus: loaded.status });
        this.emitStateChanged();
        return;
      }

      this.contactsStatus = "authorized";
      this.contactsCount = loaded.contacts.length;
      this.prefsStore.setContactsOnboarding({ lastStatus: "authorized", skipped: false });
      this.mapper.setAddressBookContacts(loaded.contacts);

      if (this.shouldEmitEvents()) {
        const snapshotHash = crypto
          .createHash("sha256")
          .update(JSON.stringify(loaded.contacts))
          .digest("hex");
        const previousHash = this.prefsStore.getContactsSnapshotHash();
        if (opts.forceEmit || snapshotHash !== previousHash) {
          const nextCounter = this.metadataTransitionCounter + 1;
          const events = this.mapper.mapAddressBookContacts(loaded.contacts, {
            sourceEventNonce: `t${nextCounter}`,
          });
          const emitted = await this.emitEvents(events);
          if (this.isStoreUnavailable()) return;
          if (emitted) {
            this.metadataTransitionCounter = nextCounter;
            this.persistEmittedMetadataCache();
            this.prefsStore.setContactsSnapshotHash(snapshotHash);
          } else if (events.length === 0) {
            this.prefsStore.setContactsSnapshotHash(snapshotHash);
          }
        }
      }
      this.emitStateChanged();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      throw err;
    }
  }

  private async refreshChatCatalogFromDb(shouldEmitConversations: boolean): Promise<void> {
    if (!this.reader || this.isStoreUnavailable()) {
      return;
    }
    const chats = listAllChats(this.reader);
    const participantsByChatId = this.reader.getParticipantsForChatIds(
      chats.map((c) => c.rowId),
    );

    const selfChat = chats.find(
      (c) => sanitizeLabelFromSelf(c.accountLogin) || sanitizeLabelFromSelf(c.lastAddressedHandle),
    );
    if (selfChat) {
      this.mapper.setSelfAccount({
        accountLogin: selfChat.accountLogin,
        lastAddressedHandle: selfChat.lastAddressedHandle,
      });
      const label =
        sanitizeLabelFromSelf(selfChat.lastAddressedHandle) ??
        sanitizeLabelFromSelf(selfChat.accountLogin);
      if (label) {
        this.accountLabel = label;
      }
      if (shouldEmitConversations && !this.accountProfileEmitted && this.shouldEmitEvents()) {
        const baseProfileEvt = this.mapper.mapAccountProfile({
          accountLogin: selfChat.accountLogin,
          lastAddressedHandle: selfChat.lastAddressedHandle,
          serviceName: selfChat.serviceName,
        });
        if (baseProfileEvt) {
          if (this.emittedProfileSourceIds.has(baseProfileEvt.sourceEventId)) {
            this.accountProfileEmitted = true;
          } else {
            const nextCounter = this.metadataTransitionCounter + 1;
            const profileEvt = this.mapper.mapAccountProfile({
              accountLogin: selfChat.accountLogin,
              lastAddressedHandle: selfChat.lastAddressedHandle,
              serviceName: selfChat.serviceName,
              sourceEventNonce: `t${nextCounter}`,
            });
            if (profileEvt) {
              const emitted = await this.emitEvents([profileEvt]);
              if (this.isStoreUnavailable() || !this.reader) {
                return;
              }
              if (emitted) {
                this.metadataTransitionCounter = nextCounter;
                this.accountProfileEmitted = true;
                this.emittedProfileSourceIds.clear();
                this.emittedProfileSourceIds.add(baseProfileEvt.sourceEventId);
                this.persistEmittedMetadataCache();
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
    let stagedCounter = this.metadataTransitionCounter;

    for (const chat of chats) {
      const participants = participantsByChatId.get(chat.rowId) ?? [];
      const baseMapped = this.mapper.mapConversation({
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
        shouldEmitConversations &&
        this.shouldEmitEvents() &&
        this.emittedConversationSourceIds.get(baseMapped.conversation.externalId) !==
          baseMapped.sourceEventId
      ) {
        stagedCounter += 1;
        const noncedMapped = this.mapper.mapConversation({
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

    if (this.isStoreUnavailable()) {
      return;
    }
    this.prefsStore.upsertChatCatalogEntries(catalogIncoming, { overwriteTitle: true });
    if (convItems.length > 0) {
      const emitted = await this.emitEvents(convItems.map((item) => item.event));
      if (this.isStoreUnavailable()) {
        return;
      }
      if (emitted) {
        this.metadataTransitionCounter = stagedCounter;
        for (const item of convItems) {
          this.emittedChats.add(item.event.conversation.externalId);
          this.emittedConversationSourceIds.set(
            item.event.conversation.externalId,
            item.baseSourceEventId,
          );
        }
        this.persistEmittedMetadataCache();
      }
    }
    this.emitStateChanged();
  }

  private async ensureChatUpsertedForMessageRow(
    rowChatGuid: string | null,
    rowChatId: number | null,
  ): Promise<void> {
    if (!this.reader || this.isStoreUnavailable() || !this.shouldEmitEvents()) {
      return;
    }
    const externalId = rowChatGuid?.trim();
    if (!externalId || this.emittedChats.has(externalId)) {
      return;
    }
    const chats = listAllChats(this.reader);
    const match = chats.find(
      (c) => (rowChatId !== null && c.rowId === rowChatId) || c.guid === externalId,
    );
    if (!match) return;
    const participants = this.reader.getChatParticipants(match.rowId);
    const baseEvent = this.mapper.mapConversation({
      chat: match,
      participants,
      participantsComplete: true,
    });
    if (this.isStoreUnavailable()) return;
    this.prefsStore.upsertChatCatalogEntries([
      {
        externalId: baseEvent.conversation.externalId,
        type: resolveChatType(match),
        title: baseEvent.conversation.title ?? null,
      },
    ]);
    if (
      this.emittedConversationSourceIds.get(baseEvent.conversation.externalId) ===
      baseEvent.sourceEventId
    ) {
      this.emittedChats.add(baseEvent.conversation.externalId);
      return;
    }
    const nextCounter = this.metadataTransitionCounter + 1;
    const convEvent = this.mapper.mapConversation({
      chat: match,
      participants,
      participantsComplete: true,
      sourceEventNonce: `t${nextCounter}`,
    });
    const emitted = await this.emitEvents([convEvent]);
    if (this.isStoreUnavailable()) return;
    if (emitted) {
      this.metadataTransitionCounter = nextCounter;
      this.emittedChats.add(convEvent.conversation.externalId);
      this.emittedConversationSourceIds.set(
        convEvent.conversation.externalId,
        baseEvent.sourceEventId,
      );
      this.persistEmittedMetadataCache();
    }
  }

  private async runBackfillWindow(
    days: number,
    anchorDate: Date,
    targetEpoch: number,
  ): Promise<number> {
    if (
      !this.reader ||
      this.isStoreUnavailable() ||
      !this.shouldEmitEvents() ||
      targetEpoch !== this.sessionEpoch
    ) {
      return this.readSyncCursor().lastRowId;
    }
    const backfillWindow =
      this.config.syncWindow?.mode === "backfill"
        ? this.config.syncWindow
        : createBackfillSyncWindow(days, { now: anchorDate });
    this.mapper.setSyncWindow(backfillWindow);

    const fromAt =
      backfillWindow.mode === "backfill"
        ? backfillWindow.fromAt
        : new Date(anchorDate.getTime() - days * 86_400_000);
    const minDateCocoaRaw = unixMsToCocoaNanoseconds(fromAt.getTime());
    const collectedRows = [];
    let afterRowId = 0;
    while (true) {
      if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
        return this.readSyncCursor().lastRowId;
      }
      const batch = this.reader.readMessagesAfterRowId({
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

    const historyEvents = this.mapper.mapHistoryBatch({ rows: collectedRows });
    const descriptors = extractTextingAttachmentDescriptors(collectedRows, historyEvents);
    const emitted = await this.emitEvents(historyEvents, descriptors);
    if (this.isStoreUnavailable() || !this.reader) {
      return this.readSyncCursor().lastRowId;
    }
    if (!emitted && historyEvents.length > 0) {
      this.mapper.setSyncWindow(createLiveSyncWindow(anchorDate));
      return this.readSyncCursor().lastRowId;
    }

    const maxRowId = Math.max(afterRowId, this.reader.getMaxMessageRowId());
    this.mapper.setSyncWindow(createLiveSyncWindow(anchorDate));
    return maxRowId;
  }

  private async runSyncTickInternal(targetEpoch: number): Promise<void> {
    if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
      return;
    }

    try {
      await this.refreshChatCatalogFromDb(this.shouldEmitEvents());
      if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
        return;
      }

      if (!this.shouldEmitEvents()) {
        return;
      }

      const cursor = this.readSyncCursor();
      if (!cursor.initialSyncDone) {
        const anchorDate =
          this.config.syncWindow?.mode === "live"
            ? this.config.syncWindow.connectedAt
            : new Date(this.now());
        const syncPrefs = this.prefsStore.getSyncSettings();
        let nextLastRowId: number;
        if (this.config.syncWindow?.mode === "backfill" || syncPrefs.mode === "backfill") {
          nextLastRowId = await this.runBackfillWindow(
            syncPrefs.backfillDays,
            anchorDate,
            targetEpoch,
          );
          if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
            return;
          }
        } else {
          this.mapper.setSyncWindow(
            this.config.syncWindow ?? createLiveSyncWindow(anchorDate),
          );
          nextLastRowId = this.reader.getMaxMessageRowId();
        }
        const anchorCocoa = unixMsToCocoaNanoseconds(anchorDate.getTime());
        this.writeSyncCursor({
          lastRowId: nextLastRowId,
          lastMutationCocoaRaw: anchorCocoa,
          connectedAtIso: anchorDate.toISOString(),
          initialSyncDone: true,
        });
        this.prefsStore.markConnected(anchorDate.toISOString());
        this.emitStateChanged();
        return;
      }

      if (!this.config.syncWindow) {
        const anchor = new Date(cursor.connectedAtIso);
        if (Number.isFinite(anchor.getTime())) {
          this.mapper.setSyncWindow(createLiveSyncWindow(anchor));
        }
      }

      let currentAfterRowId = cursor.lastRowId;
      let processedAny = false;
      let pendingJoinDirty = false;
      let tailMutationDirty = false;
      let pausedMidBatch = false;

      while (true) {
        if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
          return;
        }
        const rows = this.reader.readMessagesAfterRowId({
          afterRowId: currentAfterRowId,
          limit: 200,
        });
        if (rows.length === 0) break;

        for (const row of rows) {
          const hasResolvableConversation = Boolean(
            row.chatGuid?.trim() || row.chatIdentifier?.trim(),
          );
          if (!hasResolvableConversation) {
            if (!this.pendingJoinRowIds.has(row.rowId)) {
              this.pendingJoinRowIds.add(row.rowId);
              pendingJoinDirty = true;
            }
            currentAfterRowId = Math.max(currentAfterRowId, row.rowId);
            processedAny = true;
            continue;
          }

          await this.ensureChatUpsertedForMessageRow(row.chatGuid, row.chatRowId);
          if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
            return;
          }

          const events = this.mapper.mapMessageRow(row);
          if (events.length > 0) {
            const descriptors = extractTextingAttachmentDescriptors([row], events);
            const emitted = await this.emitEvents(events, descriptors);
            if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
              return;
            }
            if (!emitted) {
              pausedMidBatch = true;
              break;
            }
            const mutKey = `${String(row.dateEditedCocoa ?? 0)}:${String(row.dateRetractedCocoa ?? 0)}`;
            this.recordEmittedMutationKey(row.rowId, mutKey);
            tailMutationDirty = true;
          }
          currentAfterRowId = Math.max(currentAfterRowId, row.rowId);
          processedAny = true;
        }
        if (pausedMidBatch || rows.length < 200) break;
      }

      if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
        return;
      }
      if (pendingJoinDirty) {
        this.prefsStore.setPendingJoinRowIds(this.pendingJoinRowIds);
      }
      if (tailMutationDirty) {
        this.prefsStore.setTailMutationKeys(this.emittedMutationKeys);
      }
      if (processedAny && currentAfterRowId !== cursor.lastRowId) {
        this.writeSyncCursor({
          ...cursor,
          lastRowId: currentAfterRowId,
        });
      }
      this.prefsStore.recordLastSeen(new Date(this.now()).toISOString());
      this.emitStateChanged();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      if (err instanceof ChatDbSchemaUnsupportedError) {
        this.handleSchemaUnsupported(err);
        return;
      }
      if (err instanceof ChatDbAccessError) {
        this.handleChatDbAccessFailure(err.probe);
        return;
      }
      throw err;
    }
  }

  private async runConsistencyResyncInternal(targetEpoch: number): Promise<void> {
    if (
      !this.reader ||
      this.isStoreUnavailable() ||
      !this.shouldEmitEvents() ||
      targetEpoch !== this.sessionEpoch
    ) {
      return;
    }

    const cursor = this.readSyncCursor();
    if (!cursor.initialSyncDone) {
      return;
    }

    try {
      const lookbackMs = 7 * 86_400_000;
      const effectiveMinDateMs = this.now() - lookbackMs;

      const mutatedRows = this.reader.readMutatedMessagesInWindow({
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
        if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
          return;
        }
        const mutKey = `${String(row.dateEditedCocoa ?? 0)}:${String(row.dateRetractedCocoa ?? 0)}`;
        const prevKey = this.emittedMutationKeys.get(row.rowId);
        const hasMutation =
          Boolean(row.dateEditedCocoa && Number(row.dateEditedCocoa) !== 0) ||
          Boolean(row.dateRetractedCocoa && Number(row.dateRetractedCocoa) !== 0);

        if (!hasMutation) {
          const isPendingJoin = this.pendingJoinRowIds.has(row.rowId);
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
          if (!this.pendingJoinRowIds.has(row.rowId)) {
            this.pendingJoinRowIds.add(row.rowId);
            pendingJoinDirty = true;
          }
          continue;
        }

        await this.ensureChatUpsertedForMessageRow(row.chatGuid, row.chatRowId);
        if (!this.reader || this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
          return;
        }
        const events = this.mapper.mapMessageRow(row);
        if (events.length > 0) {
          const descriptors = extractTextingAttachmentDescriptors([row], events);
          const emitted = await this.emitEvents(events, descriptors);
          if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
            return;
          }
          if (!emitted) {
            break;
          }
          this.recordEmittedMutationKey(row.rowId, mutKey);
          tailMutationDirty = true;
        }
        if (this.pendingJoinRowIds.delete(row.rowId)) {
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

      if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
        return;
      }
      if (pendingJoinDirty) {
        this.prefsStore.setPendingJoinRowIds(this.pendingJoinRowIds);
      }
      if (tailMutationDirty) {
        this.prefsStore.setTailMutationKeys(this.emittedMutationKeys);
      }
      if (maxMutationSeen > (cursor.lastMutationCocoaRaw ?? 0)) {
        this.writeSyncCursor({
          ...cursor,
          lastMutationCocoaRaw: maxMutationSeen,
        });
      }
      this.prefsStore.recordLastSeen(new Date(this.now()).toISOString());
      this.emitStateChanged();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      if (err instanceof ChatDbSchemaUnsupportedError) {
        this.handleSchemaUnsupported(err);
        return;
      }
      if (err instanceof ChatDbAccessError) {
        this.handleChatDbAccessFailure(err.probe);
        return;
      }
      throw err;
    }
  }

  private async probeFullDiskAccessInternal(): Promise<void> {
    if (this.isStoreUnavailable() || this.unavailableReason) {
      return;
    }

    try {
      const probe = this.fdaProbeFn(this.chatDbPath);
      if (!probe.ok) {
        this.fdaStatus = probe.status;
        this.closeReader();
        this.lastError = probe.errorCode;
        this.scheduleFdaReprobe();
        this.emitStateChanged();
        return;
      }

      this.fdaStatus = "granted";
      if (this.fdaReprobeTimer) {
        clearInterval(this.fdaReprobeTimer);
        this.fdaReprobeTimer = null;
      }

      if (!this.reader) {
        try {
          this.reader = ChatDbReader.open({
            dbPath: this.chatDbPath,
            schemaOptions: this.schemaOptions,
          });
          this.schemaUnsupported = false;
          this.schemaFamily = this.reader.schemaFamily;
          this.schemaErrorReason = null;
          if (
            this.lastError === "full_disk_access_denied" ||
            this.lastError === "chat_db_not_found" ||
            this.lastError === "chat_db_invalid" ||
            this.lastError === "chat_db_busy" ||
            this.lastError === "chat_db_corrupt" ||
            this.lastError === "schema_unsupported"
          ) {
            this.lastError = null;
          }
        } catch (err) {
          if (err instanceof ChatDbSchemaUnsupportedError) {
            this.handleSchemaUnsupported(err);
            return;
          }
          if (err instanceof ChatDbAccessError) {
            this.handleChatDbAccessFailure(err.probe);
            return;
          }
          throw err;
        }
      }

      await this.syncContactsInternal();
      if (this.isStoreUnavailable()) {
        return;
      }
      await this.enqueueOrderedTask((epoch) => this.runSyncTickInternal(epoch));
      if (this.isStoreUnavailable()) {
        return;
      }
      this.startWatchersAndPollers();
      this.emitStateChanged();
    } catch (err) {
      if (isDatabaseClosedError(err)) {
        return;
      }
      throw err;
    }
  }

  private async requestContactsAccessInternal(): Promise<void> {
    if (this.isStoreUnavailable()) return;
    try {
      const nextStatus = await this.contactsAdapter.requestAccess();
      if (this.isStoreUnavailable()) return;
      this.prefsStore.setContactsOnboarding({
        skipped: false,
        lastStatus: nextStatus,
        promptedAtIso: new Date(this.now()).toISOString(),
      });
      this.contactsSkipped = false;
      await this.syncContactsInternal();
      if (this.isStoreUnavailable()) return;
      if (this.reader) {
        await this.refreshChatCatalogFromDb(this.shouldEmitEvents());
      }
      this.emitStateChanged();
    } catch (err) {
      if (isDatabaseClosedError(err)) return;
      throw err;
    }
  }

  private async skipContactsInternal(): Promise<void> {
    if (this.isStoreUnavailable()) return;
    this.prefsStore.setContactsOnboarding({
      skipped: true,
      lastStatus: "skipped",
      promptedAtIso: new Date(this.now()).toISOString(),
    });
    this.contactsSkipped = true;
    this.contactsStatus = "skipped";
    this.contactsCount = 0;
    this.mapper.setAddressBookContacts([]);
    if (this.reader) {
      await this.refreshChatCatalogFromDb(false);
    }
    this.emitStateChanged();
  }

  private async setLocalFilterModeInternal(mode: "opt_out" | "opt_in"): Promise<void> {
    if (this.isStoreUnavailable()) {
      throw new Error("Apple Messages store is unavailable.");
    }
    this.prefsStore.setLocalFilterMode(mode);
    this.syncLocalPolicyToMapper();
    this.emitStateChanged();
  }

  private async toggleChatExcludedInternal(
    externalId: string,
    excluded: boolean,
  ): Promise<void> {
    if (this.isStoreUnavailable()) {
      throw new Error("Apple Messages store is unavailable.");
    }
    const normalizedId = normalizeTextingConversationId(externalId);
    this.prefsStore.setChatExcluded(normalizedId, excluded);
    this.syncLocalPolicyToMapper();

    if (excluded) {
      await this.emitExclusionTombstone(normalizedId);
    } else if (this.reader && this.shouldEmitEvents()) {
      const chats = listAllChats(this.reader);
      const match = chats.find((c) => resolveChatExternalId(c) === normalizedId);
      if (match) {
        const participants = this.reader.getChatParticipants(match.rowId);
        const baseIncludeEvent = this.mapper.mapConversation({
          chat: match,
          participants,
          participantsComplete: true,
        });
        if (
          this.emittedConversationSourceIds.get(normalizedId) !==
          baseIncludeEvent.sourceEventId
        ) {
          const nextCounter = this.metadataTransitionCounter + 1;
          const includeEvent = this.mapper.mapConversation({
            chat: match,
            participants,
            participantsComplete: true,
            sourceEventNonce: `t${nextCounter}`,
          });
          if (await this.emitEvents([includeEvent])) {
            this.metadataTransitionCounter = nextCounter;
            this.emittedChats.add(normalizedId);
            this.emittedConversationSourceIds.set(
              normalizedId,
              baseIncludeEvent.sourceEventId,
            );
            this.persistEmittedMetadataCache();
          }
        }
      }
    }

    this.emitStateChanged();
  }

  private async toggleChatAttachmentsInternal(
    externalId: string,
    enabled: boolean,
  ): Promise<void> {
    if (this.isStoreUnavailable()) {
      throw new Error("Apple Messages store is unavailable.");
    }
    const normalizedId = normalizeTextingConversationId(externalId);
    if (enabled && this.mapper.isConversationExcluded(normalizedId)) {
      throw new Error("Cannot enable attachments for an excluded chat.");
    }
    this.prefsStore.setChatAttachmentsEnabled(normalizedId, enabled);
    this.syncLocalPolicyToMapper();
    this.emitStateChanged();
  }

  private async refreshChatsInternal(): Promise<void> {
    if (this.isStoreUnavailable()) return;
    await this.enqueueOrderedTask(async () => {
      await this.refreshChatCatalogFromDb(this.shouldEmitEvents());
    });
  }

  private async setSyncSettingsInternal(payload?: Record<string, unknown>): Promise<ConnectorActionResult> {
    if (this.isStoreUnavailable()) {
      return {
        ok: false,
        errorCode: "store_unavailable",
        errorMessage: "Apple Messages store is unavailable.",
      };
    }

    const rawMode = payload?.["mode"];
    const mode = rawMode === "backfill" ? "backfill" : rawMode === "live" ? "live" : undefined;
    if (!mode) {
      return {
        ok: false,
        errorCode: "invalid_sync_settings",
        errorMessage: "Sync mode must be 'live' or 'backfill'.",
      };
    }

    let backfillDays: number | undefined;
    const rawDays = payload?.["backfillDays"];
    if (rawDays !== undefined && rawDays !== null && rawDays !== "") {
      const parsedDays =
        typeof rawDays === "number" ? rawDays : Number.parseInt(String(rawDays), 10);
      if (
        !Number.isInteger(parsedDays) ||
        parsedDays < MIN_BACKFILL_DAYS ||
        parsedDays > MAX_BACKFILL_DAYS
      ) {
        return {
          ok: false,
          errorCode: "invalid_sync_settings",
          errorMessage: `backfillDays must be an integer between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS}.`,
        };
      }
      backfillDays = parsedDays;
    }

    const next = this.prefsStore.setSyncSettings({
      mode,
      ...(backfillDays !== undefined ? { backfillDays } : {}),
    });

    if (next.mode === "backfill" && this.shouldEmitEvents() && this.reader) {
      await this.enqueueOrderedTask(async (targetEpoch) => {
        if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
          return;
        }
        const cursor = this.readSyncCursor();
        const anchor = new Date(this.now());
        const nextRowId = await this.runBackfillWindow(
          next.backfillDays,
          anchor,
          targetEpoch,
        );
        if (this.isStoreUnavailable() || targetEpoch !== this.sessionEpoch) {
          return;
        }
        this.writeSyncCursor({
          lastRowId: Math.max(cursor.lastRowId, nextRowId),
          lastMutationCocoaRaw: cursor.lastMutationCocoaRaw,
          connectedAtIso: cursor.connectedAtIso,
          initialSyncDone: true,
        });
      });
    } else if (!this.config.syncWindow) {
      const anchor = new Date(this.now());
      this.mapper.setSyncWindow(
        next.mode === "backfill"
          ? createBackfillSyncWindow(next.backfillDays, { now: anchor })
          : createLiveSyncWindow(anchor),
      );
    }

    this.emitStateChanged();
    return {
      ok: true,
      data: {
        mode: next.mode,
        backfillDays: next.backfillDays,
      },
    };
  }

  private async pauseCaptureInternal(): Promise<void> {
    if (this.isStoreUnavailable()) {
      throw new Error("Apple Messages store is unavailable.");
    }
    this.localCapturePaused = true;
    this.prefsStore.setSyncSettings({ localCapturePaused: true });
    this.emitStateChanged();
  }

  private async resumeCaptureInternal(): Promise<void> {
    if (this.isStoreUnavailable()) {
      throw new Error("Apple Messages store is unavailable.");
    }
    this.localCapturePaused = false;
    this.prefsStore.setSyncSettings({ localCapturePaused: false });
    this.emitStateChanged();

    if (this.started && !this.unavailableReason) {
      if (this.fdaStatus === "granted" && this.reader && !this.schemaUnsupported) {
        await this.syncContactsInternal();
        if (!this.isStoreUnavailable()) {
          await this.enqueueOrderedTask((epoch) => this.runSyncTickInternal(epoch));
        }
      } else if (this.config.autoStartSync !== false) {
        await this.probeFullDiskAccessInternal();
      }
    }
  }

  async start(): Promise<void> {
    if (this.stopped || this.started) {
      return;
    }
    this.started = true;

    if (this.isPlatformUnsupported()) {
      this.unavailableReason = "Apple Messages is only available on macOS.";
      this.emitStateChanged();
      return;
    }

    if (this.config.autoStartSync !== false) {
      await this.probeFullDiskAccessInternal();
    } else {
      this.emitStateChanged();
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.started = false;
    this.sessionEpoch += 1;
    this.stopWatchersAndTimers();
    this.stateListeners.clear();
    this.eventListeners.clear();

    try {
      await this.ingestChain;
    } catch {
      // ignore in-flight sync failures during shutdown
    }

    this.closeReader();
    this.emittedChats.clear();
    this.emittedProfileSourceIds.clear();
    this.emittedConversationSourceIds.clear();
    this.emittedMutationKeys.clear();
    this.pendingJoinRowIds.clear();

    if (!this.store.isClosed()) {
      this.store.close();
    }
  }

  async invokeAction(
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    if (this.stopped) {
      return {
        ok: false,
        errorCode: "connector_stopped",
        errorMessage: "Apple Messages connector is stopped.",
      };
    }

    try {
      switch (actionId) {
        case "probe_fda": {
          await this.probeFullDiskAccessInternal();
          return {
            ok: true,
            data: {
              fdaStatus: this.fdaStatus,
              schemaSupported: !this.schemaUnsupported,
            },
          };
        }
        case "open_fda_settings": {
          const opened = await this.ctx.permissions.openSettings("full_disk_access");
          return { ok: true, data: { opened } };
        }
        case "request_contacts": {
          await this.requestContactsAccessInternal();
          return {
            ok: true,
            data: {
              contactsStatus: this.contactsStatus,
              contactsCount: this.contactsCount,
            },
          };
        }
        case "open_contacts_settings": {
          const opened = await this.ctx.permissions.openSettings("contacts");
          return { ok: true, data: { opened } };
        }
        case "skip_contacts": {
          await this.skipContactsInternal();
          return { ok: true, data: { contactsStatus: this.contactsStatus } };
        }
        case "refresh_contacts": {
          await this.syncContactsInternal({ forceEmit: true });
          return {
            ok: true,
            data: {
              contactsStatus: this.contactsStatus,
              contactsCount: this.contactsCount,
            },
          };
        }
        case "set_sync_settings": {
          return await this.setSyncSettingsInternal(payload);
        }
        case "sync_now": {
          await this.enqueueOrderedTask((epoch) => this.runSyncTickInternal(epoch));
          return { ok: true };
        }
        case "resync_now": {
          await this.enqueueOrderedTask((epoch) => this.runConsistencyResyncInternal(epoch));
          return { ok: true };
        }
        case "pause": {
          await this.pauseCaptureInternal();
          return { ok: true };
        }
        case "resume": {
          await this.resumeCaptureInternal();
          return { ok: true };
        }
        case "refresh_chats": {
          await this.refreshChatsInternal();
          return { ok: true };
        }
        default: {
          return {
            ok: false,
            errorCode: "unknown_action",
            errorMessage: `Unknown Apple Messages action: ${actionId}`,
          };
        }
      }
    } catch (err) {
      const code = sanitizeErrorCode(err);
      this.recordError(err);
      this.emitStateChanged();
      return {
        ok: false,
        errorCode: code,
        errorMessage: err instanceof Error ? err.message : String(err),
      };
    }
  }

  async exportDiagnostics(): Promise<SanitizedDiagnosticsSnapshot> {
    const status = this.deriveStatus();
    const mappedStatus =
      status === "connected"
        ? "connected"
        : status === "paused"
          ? "paused"
          : status === "requires_reconnect"
            ? "requires_reconnect"
            : "disconnected";

    return buildSanitizedDiagnosticsSnapshot({
      appId: this.ctx.appName,
      clientVersion: this.ctx.appVersion,
      installationId: null,
      deviceId: null,
      generation: 1,
      status: mappedStatus,
      error: this.lastError ?? undefined,
      counters: {
        queuedEvents: 0,
        quarantinedEvents: 0,
        uploadedEvents: this.emittedEventsCount,
        failedBatches: 0,
        queueAgeSec: 0,
        queueOverflow: false,
        unrecoverableGap: false,
      },
      recentErrors: this.recentErrors,
      generatedAt: new Date(this.now()).toISOString(),
    });
  }
}
