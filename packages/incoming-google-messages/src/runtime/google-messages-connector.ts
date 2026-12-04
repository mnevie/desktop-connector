import fs from "node:fs";
import path from "node:path";
import QRCode from "qrcode";
import type {
  ChatFilterItem,
  ConnectorActionResult,
  ConnectorPluginContext,
  ConnectorSnapshot,
  ConnectorStatus,
  IncomingChatFilterApi,
  IncomingConnectorInstance,
  IncomingFilterState,
  NormalizedIncomingEvent,
} from "@mnevie/connector-core";
import {
  buildSanitizedDiagnosticsSnapshot,
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import { DEFAULT_MAX_ATTACHMENT_BYTES } from "@mnevie/connector-kit/media";
import { isElectronRuntime } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import type { ConversationUpsertedEvent, IngestEvent } from "@mnevie/ingestion-protocol";
import {
  GoogleMessagesToIngestMapper,
  boundSourceEventId,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  normalizeGoogleMessagesConversationId,
  type DownloadableMediaDescriptor,
} from "../mapper/gmessages-to-ingest.js";
import { buildNormalizedIncomingEvents } from "../media/local-attachments.js";
import {
  GMESSAGES_PREFS_NAMESPACE,
  GoogleMessagesPrefsStore,
  SYNC_SETTINGS_KEY,
  type ChatCatalogEntry,
} from "../store/gmessages-prefs.js";
import { EncryptedGoogleMessagesSessionStore } from "../store/gmessages-session-store.js";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  type GoogleMessagesConversationType,
  type GoogleMessagesIncomingConfig,
  type GoogleMessagesPairingState,
  type GoogleMessagesWorkerConnectionState,
  type SyncSettingsState,
} from "../types.js";
import {
  GoogleMessagesWorkerBridge,
  createElectronGoogleMessagesTransport,
} from "../worker/electron-worker-host.js";
import { createElectronWebSessionTransport } from "../worker/electron-web-transport.js";
import { buildGoogleMessagesConnectorSnapshot } from "./ui-view.js";

const DEFAULT_WORKER_SHUTDOWN_TIMEOUT_MS = 5_000;
const MAX_RECENT_ERRORS = 20;

function mapConnectorStatusToDiagnostics(
  status: ConnectorStatus,
): Parameters<typeof buildSanitizedDiagnosticsSnapshot>[0]["status"] {
  switch (status) {
    case "connected":
    case "paused":
    case "reconnecting":
    case "requires_reconnect":
    case "disconnected":
    case "update_required":
    case "takeover_displaced":
      return status;
    case "connecting":
      return "reconnecting";
    case "unavailable":
    default:
      return "disconnected";
  }
}

export class GoogleMessagesIncomingInstance implements IncomingConnectorInstance {
  private readonly ctx: ConnectorPluginContext<GoogleMessagesIncomingConfig>;
  private readonly now: () => number;

  private store: EncryptedConnectorStore | null = null;
  private sessionStore: EncryptedGoogleMessagesSessionStore | null = null;
  private prefsStore: GoogleMessagesPrefsStore | null = null;
  private mapper: GoogleMessagesToIngestMapper | null = null;
  private bridge: GoogleMessagesWorkerBridge | null = null;

  private started = false;
  private stopped = false;
  private disconnected = false;
  private localCapturePaused = false;
  private workerState: GoogleMessagesWorkerConnectionState = "idle";
  private pairingState: GoogleMessagesPairingState = "idle";
  private qrDataUrl: string | null = null;
  private qrExpiresAtIso: string | null = null;
  private ownAccountLabel: string | null = null;
  private lastError: string | null = null;
  private emittedEventsCount = 0;
  private failedBatchesCount = 0;
  private readonly recentErrors: Array<{ timestamp: string; error: string }> = [];

  private sessionEpoch = 0;
  private pairingGeneration = 0;
  private bridgeReadyPromise: Promise<GoogleMessagesWorkerBridge> | null = null;
  private emitChain: Promise<void> = Promise.resolve();

  private readonly stateListeners = new Set<(snapshot: ConnectorSnapshot) => void>();
  private readonly eventListeners = new Set<
    (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>
  >();

  readonly filters: IncomingChatFilterApi;

  private constructor(ctx: ConnectorPluginContext<GoogleMessagesIncomingConfig>) {
    this.ctx = ctx;
    this.now = ctx.config.now ?? (() => Date.now());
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
    ctx: ConnectorPluginContext<GoogleMessagesIncomingConfig>,
  ): Promise<GoogleMessagesIncomingInstance> {
    const instance = new GoogleMessagesIncomingInstance(ctx);
    await instance.initializeStores();
    return instance;
  }

  private recordError(err: unknown): string {
    const code = sanitizeErrorCode(err);
    this.lastError = code;
    this.recentErrors.push({
      timestamp: new Date(this.now()).toISOString(),
      error: code,
    });
    if (this.recentErrors.length > MAX_RECENT_ERRORS) {
      this.recentErrors.splice(0, this.recentErrors.length - MAX_RECENT_ERRORS);
    }
    return code;
  }

  private async initializeStores(): Promise<void> {
    this.sessionEpoch += 1;
    this.emitChain = Promise.resolve();
    this.disconnected = false;

    fs.mkdirSync(path.dirname(this.ctx.paths.dbPath), { recursive: true, mode: 0o700 });
    const store = await EncryptedConnectorStore.open({
      dbPath: this.ctx.paths.dbPath,
      secretStore: this.ctx.secretStore,
      now: this.now,
    });
    const sessionStore = await EncryptedGoogleMessagesSessionStore.open({
      store,
      secretStore: this.ctx.secretStore,
      now: this.now,
    });
    const prefsStore = new GoogleMessagesPrefsStore({ store, now: this.now });

    const existingSyncRaw = store.getProviderState(GMESSAGES_PREFS_NAMESPACE, SYNC_SETTINGS_KEY);
    if (!existingSyncRaw && (this.ctx.config.syncMode || this.ctx.config.backfillDays)) {
      prefsStore.setSyncSettings({
        ...(this.ctx.config.syncMode ? { mode: this.ctx.config.syncMode } : {}),
        ...(this.ctx.config.backfillDays !== undefined
          ? { backfillDays: this.ctx.config.backfillDays }
          : {}),
      });
    }

    const syncPrefs = prefsStore.getSyncSettings();
    const existingSession = sessionStore.loadSession();

    this.localCapturePaused = syncPrefs.localCapturePaused;
    this.workerState = "idle";
    this.pairingState = existingSession ? "paired" : "idle";
    this.qrDataUrl = null;
    this.qrExpiresAtIso = null;
    this.ownAccountLabel = existingSession
      ? (existingSession.accountDisplayName ??
        existingSession.accountPhoneE164 ??
        existingSession.deviceId)
      : null;
    this.lastError = null;

    const initialWindow =
      this.ctx.config.syncWindow ??
      (syncPrefs.mode === "backfill"
        ? createBackfillSyncWindow(syncPrefs.backfillDays, { now: new Date(this.now()) })
        : createLiveSyncWindow(new Date(this.now())));

    const mapper = new GoogleMessagesToIngestMapper({
      now: this.now,
      syncWindow: initialWindow,
    });
    if (existingSession) {
      mapper.setSelfSession(existingSession);
    }
    for (const entry of prefsStore.listChatCatalog()) {
      mapper.setConversationType(entry.externalId, entry.type);
    }

    this.store = store;
    this.sessionStore = sessionStore;
    this.prefsStore = prefsStore;
    this.mapper = mapper;

    this.syncMapperPolicyFromPrefs();
  }

  private async ensureStoresOpen(): Promise<void> {
    if (
      !this.store ||
      this.store.isClosed() ||
      !this.sessionStore ||
      this.sessionStore.isClosed() ||
      !this.prefsStore ||
      !this.mapper
    ) {
      await this.initializeStores();
    }
  }

  private syncMapperPolicyFromPrefs(): void {
    if (!this.mapper || !this.prefsStore || !this.store || this.store.isClosed()) {
      return;
    }
    const localPolicy = this.prefsStore.getLocalFilterPolicy();
    const excluded = new Set<string>(localPolicy.excludedIds);
    const localDisabled = new Set<string>(localPolicy.attachmentsDisabledIds);
    const attachmentsEnabled = new Set<string>();
    for (const id of localPolicy.attachmentsEnabledIds) {
      if (!excluded.has(id) && !localDisabled.has(id)) {
        attachmentsEnabled.add(id);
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

  private applySyncWindowFromPrefs(): void {
    if (!this.mapper || !this.prefsStore || this.ctx.config.syncWindow) {
      return;
    }
    const settings = this.prefsStore.getSyncSettings();
    const anchor = new Date(this.now());
    if (settings.mode === "backfill") {
      this.mapper.setSyncWindow(createBackfillSyncWindow(settings.backfillDays, { now: anchor }));
    } else {
      this.mapper.setSyncWindow(createLiveSyncWindow(anchor));
    }
  }

  private createBridge(): GoogleMessagesWorkerBridge {
    const useUtilityProcess =
      this.ctx.config.transportMode === "utility-process" ||
      process.env.MNEVIE_ELECTRON_SMOKE === "1" ||
      Boolean(this.ctx.config.endpointBaseUrl);
    const transportFactory =
      this.ctx.config.createWorkerTransport ??
      (() =>
        useUtilityProcess
          ? createElectronGoogleMessagesTransport()
          : createElectronWebSessionTransport());

    const activeBridge = new GoogleMessagesWorkerBridge({
      transport: transportFactory(),
      handlers: {
        onQrUpdated: async ({ qrPayload, expiresAtIso }) => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;
          const epoch = this.sessionEpoch;
          const pairingGen = this.pairingGeneration;
          this.pairingState = "qr_ready";
          this.workerState = "pairing";
          this.qrExpiresAtIso = expiresAtIso ?? null;
          this.lastError = null;
          this.ctx.config.onQr?.(qrPayload);

          try {
            const url = qrPayload.startsWith("data:image/")
              ? qrPayload
              : qrPayload.startsWith("https://messages.google.com/web")
                ? null
                : await QRCode.toDataURL(qrPayload, { width: 240, margin: 1 });
            if (
              this.stopped ||
              this.disconnected ||
              epoch !== this.sessionEpoch ||
              pairingGen !== this.pairingGeneration ||
              this.bridge !== activeBridge
            ) {
              return;
            }
            this.qrDataUrl = url;
          } catch {
            // Keep existing state if QR rendering fails.
          }
          if (
            this.stopped ||
            this.disconnected ||
            epoch !== this.sessionEpoch ||
            pairingGen !== this.pairingGeneration ||
            this.bridge !== activeBridge
          ) {
            return;
          }
          this.emitState();
        },
        onStateChanged: async (payload) => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;
          this.workerState = payload.state;

          if (payload.state === "connected") {
            this.pairingState = "paired";
            this.qrDataUrl = null;
            this.qrExpiresAtIso = null;
            this.lastError = null;
            const connectedAt = new Date(this.now());
            this.prefsStore?.markConnected(connectedAt.toISOString());

            if (payload.session && this.sessionStore && !this.sessionStore.isClosed()) {
              this.sessionStore.saveSession(payload.session);
              this.ownAccountLabel =
                payload.session.accountDisplayName ??
                payload.session.accountPhoneE164 ??
                payload.session.deviceId;
              const sess = payload.session;
              await this.enqueueOrderedTask(async () => {
                const profileEvents = this.mapper?.mapAccountProfile(sess, connectedAt) ?? [];
                await this.emitIngestBatch(profileEvents, [], activeBridge);
              });
            }

            if (payload.syncCursor && this.sessionStore && !this.sessionStore.isClosed()) {
              this.sessionStore.saveSyncCursor(payload.syncCursor);
            }

            this.ctx.logger.info("gmessages_connected", {
              hasSession: Boolean(payload.session),
            });
            this.emitState();
            return;
          }

          if (payload.state === "reconnecting") {
            if (payload.errorCode) {
              this.recordError(payload.errorCode);
            }
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            this.emitState();
            return;
          }

          if (payload.state === "requires_reconnect") {
            this.pairingState = "requires_reconnect";
            this.qrDataUrl = null;
            this.qrExpiresAtIso = null;
            this.lastError = payload.errorCode ?? "session_expired";
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            this.ctx.logger.warn("gmessages_requires_reconnect", {
              errorCode: this.lastError,
            });
            this.emitState();
            return;
          }

          if (payload.state === "disconnected") {
            if (this.pairingState !== "requires_reconnect") {
              this.pairingState = this.sessionStore?.hasSession() ? "paired" : "idle";
            }
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            this.emitState();
            return;
          }

          this.emitState();
        },
        onEventsReceived: async (payload) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          const discovered: Array<{
            externalId: string;
            type?: GoogleMessagesConversationType;
            title?: string | null;
            lastActivityIso?: string;
          }> = [];

          if (Array.isArray(payload.conversations)) {
            for (const conv of payload.conversations) {
              const id = normalizeGoogleMessagesConversationId(conv.threadId);
              if (!id) continue;
              const convType: GoogleMessagesConversationType = conv.isGroup ? "group" : "direct";
              this.mapper.setConversationType(id, convType);
              discovered.push({
                externalId: id,
                type: convType,
                title: conv.title ?? null,
                lastActivityIso:
                  conv.lastMessageAtMs && conv.lastMessageAtMs > 0
                    ? new Date(conv.lastMessageAtMs).toISOString()
                    : fallbackIso,
              });
            }
          }

          if (Array.isArray(payload.messages)) {
            for (const msg of payload.messages) {
              const id = normalizeGoogleMessagesConversationId(msg.threadId);
              if (!id) continue;
              this.mapper.recordMessageThread(msg.messageId, id);
              if (msg.conversationType) {
                this.mapper.setConversationType(id, msg.conversationType);
              }
              discovered.push({
                externalId: id,
                ...(msg.conversationType ? { type: msg.conversationType } : {}),
                lastActivityIso:
                  msg.timestampMs > 0 ? new Date(msg.timestampMs).toISOString() : fallbackIso,
              });
            }
          }

          this.recordDiscoveredChats(discovered);
          this.prefsStore?.recordLastSeen(fallbackIso);

          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            const events: IngestEvent[] = [];
            const descriptors: DownloadableMediaDescriptor[] = [];

            if (Array.isArray(payload.conversations) && payload.conversations.length > 0) {
              events.push(
                ...this.mapper.mapConversations(
                  payload.conversations,
                  payload.fromHistorySync ? "backfill" : "live",
                ),
              );
            }
            if (Array.isArray(payload.messages) && payload.messages.length > 0) {
              const mapped = this.mapper.mapMessages(payload.messages, {
                fromHistorySync: payload.fromHistorySync,
              });
              events.push(...mapped.events);
              descriptors.push(...mapped.descriptors);
            }
            if (Array.isArray(payload.edits)) {
              for (const edit of payload.edits) {
                const mapped = this.mapper.mapMessageEdit(edit);
                events.push(...mapped.events);
                descriptors.push(...mapped.descriptors);
              }
            }
            if (Array.isArray(payload.deletions)) {
              for (const deletion of payload.deletions) {
                events.push(...this.mapper.mapMessageDelete(deletion));
              }
            }
            if (Array.isArray(payload.reactions)) {
              for (const rx of payload.reactions) {
                const resolvedThread =
                  rx.threadId ?? this.mapper.getThreadIdForMessage(rx.targetMessageId);
                if (!resolvedThread) {
                  continue;
                }
                const convId = normalizeGoogleMessagesConversationId(resolvedThread);
                if (!convId || this.mapper.isConversationExcluded(convId)) {
                  continue;
                }
                events.push(this.mapper.mapReaction(rx, convId));
              }
            }

            if (
              Array.isArray(payload.messages) &&
              payload.messages.length > 0 &&
              this.sessionStore &&
              !this.sessionStore.isClosed()
            ) {
              const maxTs = payload.messages.reduce(
                (acc, m) => (m.timestampMs > acc ? m.timestampMs : acc),
                0,
              );
              const prevCursor = this.sessionStore.loadSyncCursor();
              const settings = this.prefsStore?.getSyncSettings();
              this.sessionStore.saveSyncCursor({
                lastSyncAtMs: Math.max(maxTs, prevCursor?.lastSyncAtMs ?? 0),
                syncWindow: settings?.mode ?? prevCursor?.syncWindow ?? "live",
                ...(settings?.mode === "backfill" ? { backfillDays: settings.backfillDays } : {}),
                ...(payload.nextCursor !== undefined
                  ? { lastMessageCursor: payload.nextCursor }
                  : {}),
              });
            }

            await this.emitIngestBatch(events, descriptors, activeBridge);
          });
        },
        onError: (errorCode) => {
          const sanitized = this.recordError(errorCode);
          this.ctx.logger.warn("gmessages_worker_error", { errorCode: sanitized });
          this.ctx.onError(new Error(sanitized));
          this.emitState();
        },
      },
    });

    return activeBridge;
  }

  private enqueueOrderedTask(task: () => Promise<void> | void): Promise<void> {
    const targetEpoch = this.sessionEpoch;
    const run = async (): Promise<void> => {
      if (
        this.stopped ||
        this.disconnected ||
        targetEpoch !== this.sessionEpoch ||
        !this.store ||
        this.store.isClosed()
      ) {
        return;
      }
      await task();
    };
    const next = this.emitChain.then(run, run).catch((err) => {
      if (this.stopped || this.disconnected || targetEpoch !== this.sessionEpoch) {
        return;
      }
      this.failedBatchesCount += 1;
      this.recordError(err);
      this.ctx.onError(err);
      this.emitState();
    });
    this.emitChain = next;
    return next;
  }

  private async emitIngestBatch(
    events: readonly IngestEvent[],
    descriptors: readonly DownloadableMediaDescriptor[],
    activeBridge: GoogleMessagesWorkerBridge | null,
  ): Promise<void> {
    if (
      events.length === 0 ||
      this.localCapturePaused ||
      this.stopped ||
      this.disconnected ||
      !this.mapper ||
      !this.store ||
      this.store.isClosed()
    ) {
      return;
    }

    const receivedAtIso = new Date(this.now()).toISOString();
    const normalized = buildNormalizedIncomingEvents(events, descriptors, {
      sourceId: this.ctx.connectorId,
      receivedAtIso,
      isConversationExcluded: (convId) =>
        this.mapper ? this.mapper.isConversationExcluded(convId) : false,
      isConversationAttachmentsEnabled: (convId) =>
        this.mapper ? this.mapper.isConversationAttachmentsEnabled(convId) : false,
      isPaused: () => this.localCapturePaused,
      isHalted: () =>
        this.stopped ||
        this.disconnected ||
        !activeBridge ||
        this.bridge !== activeBridge ||
        !this.store ||
        this.store.isClosed(),
      downloadMedia: async (mediaDescriptor, dlOpts) => {
        if (!activeBridge || this.bridge !== activeBridge) {
          throw Object.assign(new Error("Google Messages bridge unavailable."), {
            code: "gmessages_media_download_unavailable",
          });
        }
        return await activeBridge.downloadMedia(mediaDescriptor, dlOpts);
      },
      maxAttachmentBytes: this.ctx.config.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES,
      downloadTimeoutMs: this.ctx.config.mediaDownloadTimeoutMs ?? 30_000,
    });

    await this.dispatchNormalizedEvents(normalized);
  }

  private async dispatchNormalizedEvents(
    normalized: readonly NormalizedIncomingEvent[],
  ): Promise<void> {
    if (normalized.length === 0 || this.stopped || this.disconnected) {
      return;
    }
    this.emittedEventsCount += normalized.length;
    for (const listener of [...this.eventListeners]) {
      try {
        await listener(normalized);
      } catch (err) {
        this.failedBatchesCount += 1;
        this.recordError(err);
        this.ctx.onError(err);
      }
    }
    this.emitState();
  }

  private recordDiscoveredChats(
    entries: ReadonlyArray<{
      externalId: string;
      type?: GoogleMessagesConversationType;
      title?: string | null;
      lastActivityIso?: string;
    }>,
  ): void {
    if (!this.prefsStore || !this.store || this.store.isClosed()) {
      return;
    }
    this.prefsStore.upsertChatCatalogEntries(entries);
    this.emitState();
  }

  private async ensureBridgeReady(): Promise<GoogleMessagesWorkerBridge> {
    if (this.bridge && !this.bridgeReadyPromise) {
      return this.bridge;
    }
    if (this.bridgeReadyPromise) {
      return await this.bridgeReadyPromise;
    }
    const bridge = this.createBridge();
    this.bridge = bridge;
    const readyPromise = (async () => {
      await bridge.waitUntilReady();
      await bridge.init({
        ...(this.ctx.config.endpointBaseUrl
          ? { endpointBaseUrl: this.ctx.config.endpointBaseUrl }
          : {}),
        ...(this.ctx.config.maxAttachmentBytes !== undefined
          ? { maxAttachmentBytes: this.ctx.config.maxAttachmentBytes }
          : {}),
      });
      return bridge;
    })();
    this.bridgeReadyPromise = readyPromise;
    try {
      return await readyPromise;
    } catch (err) {
      if (this.bridge === bridge) {
        this.bridge = null;
      }
      bridge.dispose();
      throw err;
    } finally {
      if (this.bridgeReadyPromise === readyPromise) {
        this.bridgeReadyPromise = null;
      }
    }
  }

  private async shutdownBridgeBounded(revoke: boolean): Promise<void> {
    this.bridgeReadyPromise = null;
    const activeBridge = this.bridge;
    if (!activeBridge) {
      return;
    }
    this.bridge = null;
    this.workerState = "disconnected";

    const timeoutMs = Math.max(
      100,
      this.ctx.config.workerShutdownTimeoutMs ?? DEFAULT_WORKER_SHUTDOWN_TIMEOUT_MS,
    );
    await activeBridge.stop({ timeoutMs, revoke }).catch(() => {
      activeBridge.dispose();
    });
  }

  private async startPairingInternal(): Promise<void> {
    if (this.stopped) {
      throw new Error("Google Messages incoming plugin is stopped.");
    }
    const gen = ++this.pairingGeneration;
    const isStale = (): boolean =>
      gen !== this.pairingGeneration || this.stopped || this.disconnected;

    await this.ensureStoresOpen();
    if (isStale()) return;

    this.disconnected = false;
    this.qrDataUrl = null;
    this.qrExpiresAtIso = null;
    this.lastError = null;
    this.workerState = "pairing";
    this.pairingState = "idle";

    let bridge: GoogleMessagesWorkerBridge;
    try {
      bridge = await this.ensureBridgeReady();
    } catch (err) {
      if (isStale()) {
        this.qrDataUrl = null;
        this.qrExpiresAtIso = null;
        return;
      }
      throw err;
    }
    if (isStale()) {
      this.qrDataUrl = null;
      this.qrExpiresAtIso = null;
      if (this.bridge === bridge && (this.stopped || this.disconnected || this.workerState !== "pairing")) {
        await this.shutdownBridgeBounded(false);
      }
      return;
    }

    let res: { qrPayload: string; expiresAtIso?: string };
    try {
      res = await bridge.startPairing();
    } catch (err) {
      if (isStale()) {
        this.qrDataUrl = null;
        this.qrExpiresAtIso = null;
        return;
      }
      throw err;
    }
    if (isStale()) {
      this.qrDataUrl = null;
      this.qrExpiresAtIso = null;
      if (this.bridge === bridge && (this.stopped || this.disconnected || this.workerState !== "pairing")) {
        await this.shutdownBridgeBounded(false);
      }
      return;
    }

    this.ctx.config.onQr?.(res.qrPayload);
    let renderedQr: string | null = null;
    try {
      renderedQr = res.qrPayload.startsWith("data:image/")
        ? res.qrPayload
        : res.qrPayload.startsWith("https://messages.google.com/web")
          ? null
          : await QRCode.toDataURL(res.qrPayload, { width: 240, margin: 1 });
    } catch {
      renderedQr = null;
    }
    if (isStale()) {
      this.qrDataUrl = null;
      this.qrExpiresAtIso = null;
      if (this.bridge === bridge && (this.stopped || this.disconnected || this.workerState !== "pairing")) {
        await this.shutdownBridgeBounded(false);
      }
      return;
    }
    this.qrExpiresAtIso = res.expiresAtIso ?? null;
    this.pairingState = "qr_ready";
    if (renderedQr) {
      this.qrDataUrl = renderedQr;
    }
    this.emitState();
  }

  private async cancelPairingInternal(): Promise<void> {
    this.pairingGeneration += 1;
    const wasPairing = this.workerState === "pairing" || this.pairingState === "qr_ready";
    this.workerState = "idle";
    if (this.bridge && wasPairing) {
      await this.shutdownBridgeBounded(false);
    }
    this.qrDataUrl = null;
    this.qrExpiresAtIso = null;
    this.pairingState =
      this.sessionStore && !this.sessionStore.isClosed() && this.sessionStore.hasSession()
        ? "paired"
        : "idle";
    this.workerState = "idle";
    this.emitState();
  }

  private async connectExistingSessionInternal(): Promise<void> {
    if (this.stopped) {
      throw new Error("Google Messages incoming plugin is stopped.");
    }
    await this.ensureStoresOpen();
    if (!this.sessionStore || this.sessionStore.isClosed()) {
      return;
    }
    const session = this.sessionStore.loadSession();
    if (!session) {
      return;
    }
    const syncCursor = this.sessionStore.loadSyncCursor();
    const settings = this.prefsStore?.getSyncSettings();
    const bridge = await this.ensureBridgeReady();
    await bridge.connectSession(session, {
      syncCursor,
      syncWindow: settings?.mode ?? "live",
      backfillDays: settings?.backfillDays,
    });
  }

  private async relinkInternal(): Promise<void> {
    if (this.stopped) {
      throw new Error("Google Messages incoming plugin is stopped.");
    }
    this.pairingGeneration += 1;
    await this.ensureStoresOpen();
    await this.shutdownBridgeBounded(true);
    if (this.sessionStore && !this.sessionStore.isClosed()) {
      this.sessionStore.clearSession();
    }
    this.mapper?.setSelfSession(null);
    this.ownAccountLabel = null;
    this.applySyncWindowFromPrefs();
    await this.startPairingInternal();
  }

  private async disconnectAndUnlinkInternal(): Promise<void> {
    this.sessionEpoch += 1;
    this.pairingGeneration += 1;
    this.emitChain = Promise.resolve();
    this.disconnected = true;
    this.started = false;

    await this.shutdownBridgeBounded(true);

    if (this.sessionStore && !this.sessionStore.isClosed()) {
      try {
        this.sessionStore.clearSession();
      } catch {
        // Ignore clear error during disconnect teardown.
      }
      this.sessionStore.close();
    }
    this.sessionStore = null;

    if (this.store && !this.store.isClosed()) {
      await this.store.wipeLocalState();
    }
    this.store = null;
    this.prefsStore = null;
    this.mapper = null;

    this.localCapturePaused = false;
    this.workerState = "disconnected";
    this.pairingState = "idle";
    this.qrDataUrl = null;
    this.qrExpiresAtIso = null;
    this.ownAccountLabel = null;
    this.lastError = null;

    this.ctx.logger.info("gmessages_disconnected_and_unlinked");
    this.emitState();
  }

  private computeConnectorStatus(): ConnectorStatus {
    if (this.disconnected || !this.store || this.store.isClosed()) {
      return "disconnected";
    }
    if (this.pairingState === "requires_reconnect" || this.workerState === "requires_reconnect") {
      return "requires_reconnect";
    }
    if (this.localCapturePaused) {
      return "paused";
    }
    if (this.workerState === "connected") {
      return "connected";
    }
    if (this.workerState === "reconnecting") {
      return "reconnecting";
    }
    if (this.workerState === "pairing" || this.pairingState === "qr_ready") {
      return "connecting";
    }
    return "disconnected";
  }

  private buildFilterState(): IncomingFilterState {
    const storeOpen = Boolean(this.store && !this.store.isClosed() && !this.disconnected);
    const localPolicy =
      storeOpen && this.prefsStore
        ? this.prefsStore.getLocalFilterPolicy()
        : {
            filterMode: "opt_out" as const,
            excludedIds: [],
            includedIds: [],
            attachmentsEnabledIds: [],
            attachmentsDisabledIds: [],
          };

    const excludedSet = new Set(localPolicy.excludedIds);
    const includedSet = new Set(localPolicy.includedIds);
    const attachOnSet = new Set(localPolicy.attachmentsEnabledIds);
    const attachOffSet = new Set(localPolicy.attachmentsDisabledIds);

    const catalog: ChatCatalogEntry[] =
      storeOpen && this.prefsStore ? this.prefsStore.listChatCatalog() : [];

    let includedCount = 0;
    let excludedCount = 0;

    const chats: ChatFilterItem[] = catalog.map((entry) => {
      const excluded =
        excludedSet.has(entry.externalId) ||
        (localPolicy.filterMode === "opt_in" && !includedSet.has(entry.externalId));
      const attachmentsEnabled =
        !excluded && !attachOffSet.has(entry.externalId) && attachOnSet.has(entry.externalId);
      if (excluded) {
        excludedCount += 1;
      } else {
        includedCount += 1;
      }
      return {
        externalId: entry.externalId,
        displayName: entry.title ?? entry.externalId,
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

  private async setLocalFilterModeInternal(mode: "opt_out" | "opt_in"): Promise<void> {
    await this.ensureStoresOpen();
    if (!this.prefsStore) {
      throw new Error("Preferences store is unavailable.");
    }
    this.prefsStore.setLocalFilterMode(mode);
    this.syncMapperPolicyFromPrefs();
    this.emitState();
  }

  private async toggleChatExcludedInternal(
    externalId: string,
    excluded: boolean,
  ): Promise<void> {
    await this.ensureStoresOpen();
    if (!this.prefsStore || !this.mapper) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = normalizeGoogleMessagesConversationId(externalId);
    if (!normalizedId) {
      throw new Error("Invalid Google Messages conversation ID.");
    }
    this.prefsStore.setChatExcluded(normalizedId, excluded);
    this.syncMapperPolicyFromPrefs();

    const catalogEntry = this.prefsStore
      .listChatCatalog()
      .find((entry) => entry.externalId === normalizedId);
    const convType = catalogEntry?.type ?? "direct";
    const title = catalogEntry?.title ?? this.mapper.getChatTitle(normalizedId);

    if (excluded) {
      const excludedEvent: ConversationUpsertedEvent = {
        sourceEventId: boundSourceEventId(
          `gmsg_conv_excl:${normalizedId}:${title ?? ""}:${this.now()}`,
        ),
        kind: "conversation.upserted",
        occurredAt: new Date(this.now()).toISOString(),
        mode: "live",
        conversation: {
          externalId: normalizedId,
          type: convType,
          ...(title ? { title } : {}),
        },
        excluded: true,
      };
      await this.dispatchNormalizedEvents([
        {
          sourceId: this.ctx.connectorId,
          event: excludedEvent,
          receivedAtIso: new Date(this.now()).toISOString(),
        },
      ]);
    } else {
      const includeEvents = this.mapper.mapConversations([
        {
          threadId: normalizedId,
          isGroup: convType === "group",
          ...(title ? { title } : {}),
        },
      ]);
      const receivedAtIso = new Date(this.now()).toISOString();
      await this.dispatchNormalizedEvents(
        includeEvents.map((event) => ({
          sourceId: this.ctx.connectorId,
          event,
          receivedAtIso,
        })),
      );
    }

    this.emitState();
  }

  private async toggleChatAttachmentsInternal(
    externalId: string,
    enabled: boolean,
  ): Promise<void> {
    await this.ensureStoresOpen();
    if (!this.prefsStore || !this.mapper) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = normalizeGoogleMessagesConversationId(externalId);
    if (!normalizedId) {
      throw new Error("Invalid Google Messages conversation ID.");
    }
    if (enabled && this.mapper.isConversationExcluded(normalizedId)) {
      throw new Error("Cannot enable attachments for an excluded chat.");
    }
    this.prefsStore.setChatAttachmentsEnabled(normalizedId, enabled);
    this.syncMapperPolicyFromPrefs();
    this.emitState();
  }

  private async refreshChatsInternal(): Promise<void> {
    await this.ensureStoresOpen();
    if (this.bridge && this.workerState === "connected") {
      await this.bridge.fetchHistory().catch(() => {});
    }
    this.emitState();
  }

  private emitState(): void {
    if (this.stateListeners.size === 0) {
      return;
    }
    const snapshot = this.getSnapshot();
    for (const listener of [...this.stateListeners]) {
      try {
        listener(snapshot);
      } catch {
        // Ignore listener errors.
      }
    }
  }

  async start(): Promise<void> {
    if (this.started && !this.stopped) {
      return;
    }
    this.stopped = false;
    this.started = true;
    await this.ensureStoresOpen();

    // Never open unsolicited external network connections when unpaired or when
    // autoStartWorker === false or autoConnect === false.
    const hasPairedSession = Boolean(
      this.sessionStore && !this.sessionStore.isClosed() && this.sessionStore.hasSession(),
    );
    const shouldAutoConnect =
      this.ctx.config.autoStartWorker !== false &&
      this.ctx.config.autoConnect !== false &&
      hasPairedSession &&
      (Boolean(this.ctx.config.createWorkerTransport) || isElectronRuntime());

    if (shouldAutoConnect) {
      await this.connectExistingSessionInternal().catch((err) => {
        this.recordError(err);
      });
    }
    this.emitState();
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.started = false;
    this.sessionEpoch += 1;
    this.pairingGeneration += 1;
    this.emitChain = Promise.resolve();

    await this.shutdownBridgeBounded(false);

    if (this.sessionStore && !this.sessionStore.isClosed()) {
      this.sessionStore.close();
    }
    if (this.store && !this.store.isClosed()) {
      this.store.close();
    }

    this.emitState();
  }

  getSnapshot(): ConnectorSnapshot {
    const storeOpen = Boolean(this.store && !this.store.isClosed() && !this.disconnected);
    const syncSettings: SyncSettingsState =
      storeOpen && this.prefsStore
        ? this.prefsStore.getSyncSettings()
        : {
            mode: "live",
            backfillDays: MAX_BACKFILL_DAYS,
            localCapturePaused: this.localCapturePaused,
          };

    const activity =
      storeOpen && this.prefsStore
        ? this.prefsStore.getRuntimeActivity()
        : { lastSeenAtIso: null, offlineSinceIso: null };

    const status = this.computeConnectorStatus();
    const filterState = this.buildFilterState();

    return buildGoogleMessagesConnectorSnapshot({
      status,
      pairingState: this.pairingState,
      syncSettings: {
        ...syncSettings,
        localCapturePaused: this.localCapturePaused || syncSettings.localCapturePaused,
      },
      qrDataUrl: this.qrDataUrl,
      qrExpiresAtIso: this.qrExpiresAtIso,
      ownAccountLabel: this.ownAccountLabel,
      lastSeenAtIso: activity.lastSeenAtIso,
      emittedEventsCount: this.emittedEventsCount,
      chatsCount: filterState.chats.length,
      includedChatsCount: filterState.includedCount,
      lastError: this.lastError,
      disconnected: this.disconnected,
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

  async invokeAction(
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    try {
      switch (actionId) {
        case "start_pairing": {
          await this.startPairingInternal();
          return { ok: true };
        }

        case "open_web_window": {
          const bridge = await this.ensureBridgeReady();
          await bridge.showWindow();
          return { ok: true };
        }

        case "cancel_pairing": {
          await this.cancelPairingInternal();
          return { ok: true };
        }

        case "relink": {
          await this.relinkInternal();
          return { ok: true };
        }

        case "set_sync_settings": {
          await this.ensureStoresOpen();
          if (!this.prefsStore) {
            return {
              ok: false,
              errorCode: "store_unavailable",
              errorMessage: "Preferences store is unavailable.",
            };
          }
          const rawMode = payload?.mode;
          if (rawMode !== undefined && rawMode !== "live" && rawMode !== "backfill") {
            return {
              ok: false,
              errorCode: "invalid_sync_settings",
              errorMessage: "mode must be 'live' or 'backfill'.",
            };
          }
          let parsedDays: number | undefined;
          if (payload?.backfillDays !== undefined && payload.backfillDays !== "") {
            const num =
              typeof payload.backfillDays === "number"
                ? payload.backfillDays
                : Number(payload.backfillDays);
            if (!Number.isInteger(num) || num < MIN_BACKFILL_DAYS || num > MAX_BACKFILL_DAYS) {
              return {
                ok: false,
                errorCode: "invalid_sync_settings",
                errorMessage: `backfillDays must be an integer between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS}.`,
              };
            }
            parsedDays = num;
          }
          this.prefsStore.setSyncSettings({
            ...(rawMode ? { mode: rawMode } : {}),
            ...(parsedDays !== undefined ? { backfillDays: parsedDays } : {}),
          });
          this.applySyncWindowFromPrefs();
          this.emitState();
          return { ok: true };
        }

        case "pause": {
          await this.ensureStoresOpen();
          if (!this.prefsStore) {
            return {
              ok: false,
              errorCode: "store_unavailable",
              errorMessage: "Preferences store is unavailable.",
            };
          }
          this.localCapturePaused = true;
          this.prefsStore.setSyncSettings({ localCapturePaused: true });
          this.emitState();
          return { ok: true };
        }

        case "resume": {
          await this.ensureStoresOpen();
          if (!this.prefsStore) {
            return {
              ok: false,
              errorCode: "store_unavailable",
              errorMessage: "Preferences store is unavailable.",
            };
          }
          this.localCapturePaused = false;
          this.prefsStore.setSyncSettings({ localCapturePaused: false });
          this.emitState();
          return { ok: true };
        }

        case "disconnect": {
          await this.disconnectAndUnlinkInternal();
          return { ok: true };
        }

        case "refresh_chats": {
          await this.refreshChatsInternal();
          return { ok: true };
        }

        default:
          return {
            ok: false,
            errorCode: "unknown_action",
            errorMessage: `Unsupported Google Messages action: ${actionId}`,
          };
      }
    } catch (err) {
      const errorCode =
        err &&
        typeof err === "object" &&
        "code" in err &&
        typeof (err as { code?: unknown }).code === "string"
          ? (err as { code: string }).code
          : sanitizeErrorCode(err);
      const errorMessage = err instanceof Error ? err.message : String(err);
      this.recordError(errorCode);
      this.emitState();
      return {
        ok: false,
        errorCode,
        errorMessage,
      };
    }
  }

  async exportDiagnostics(): Promise<SanitizedDiagnosticsSnapshot> {
    const snapshot = this.getSnapshot();
    const session =
      this.sessionStore && !this.sessionStore.isClosed() ? this.sessionStore.loadSession() : null;
    return buildSanitizedDiagnosticsSnapshot({
      appId: `incoming:${this.ctx.connectorId}`,
      clientVersion: this.ctx.appVersion,
      installationId: null,
      deviceId: session?.deviceId ?? null,
      generation: 1,
      status: mapConnectorStatusToDiagnostics(snapshot.status),
      error: this.lastError,
      counters: {
        queuedEvents: 0,
        quarantinedEvents: 0,
        uploadedEvents: this.emittedEventsCount,
        failedBatches: this.failedBatchesCount,
        queueAgeSec: 0,
        queueOverflow: false,
        unrecoverableGap: false,
      },
      recentErrors: this.recentErrors,
      generatedAt: new Date(this.now()).toISOString(),
    });
  }

  // Test/smoke accessors
  isConversationAttachmentsEnabled(conversationExternalId: string): boolean {
    return this.mapper
      ? this.mapper.isConversationAttachmentsEnabled(conversationExternalId)
      : false;
  }

  getBridge(): GoogleMessagesWorkerBridge | null {
    return this.bridge;
  }

  getSessionStore(): EncryptedGoogleMessagesSessionStore | null {
    return this.sessionStore;
  }

  getPrefsStore(): GoogleMessagesPrefsStore | null {
    return this.prefsStore;
  }

  getConnectorStore(): EncryptedConnectorStore | null {
    return this.store;
  }
}
