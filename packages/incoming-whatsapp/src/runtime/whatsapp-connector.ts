import fs from "node:fs";
import path from "node:path";
import QRCode from "qrcode";
import type {
  ConnectorActionResult,
  ConnectorPluginContext,
  ConnectorSnapshot,
  ConnectorStatus,
  IncomingChatFilterApi,
  IncomingConnectorInstance,
  NormalizedIncomingEvent,
  ChatFilterItem,
  IncomingFilterState,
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
import { isJidStatusBroadcast, jidNormalizedUser } from "@whiskeysockets/baileys";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  WhatsAppToIngestMapper,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  extractDownloadableMediaFromWAMessage,
  extractDownloadableMediaFromWAMessageUpdate,
  resolveWhatsAppConversationType,
  type DownloadableMediaDescriptor,
} from "../mapper/wa-to-ingest.js";
import { buildNormalizedIncomingEvents } from "../media/local-attachments.js";
import {
  ConnectorPrefsStore,
  OFFLINE_NUDGE_THRESHOLD_MS,
  RISK_DISCLOSURE_VERSION,
  SYNC_SETTINGS_KEY,
  WA_APP_PREFS_NAMESPACE,
  type ChatCatalogEntry,
} from "../store/connector-prefs.js";
import {
  EncryptedSignalStore,
  type LidPnMappingRecord,
} from "../store/signal-store.js";
import type {
  RiskDisclosureState,
  SyncSettingsState,
  WhatsAppIncomingConfig,
  WhatsAppPairingState,
} from "../types.js";
import {
  BaileysWorkerBridge,
  createElectronUtilityProcessTransport,
} from "../worker/electron-worker-host.js";
import { buildWhatsAppConnectorSnapshot } from "./ui-view.js";

const DEFAULT_WORKER_SHUTDOWN_TIMEOUT_MS = 5_000;
const MAX_RECENT_ERRORS = 20;

function decodeNumericTimestampIso(rawTs: unknown, fallbackIso: string): string {
  let num: number | undefined;
  if (typeof rawTs === "number" && Number.isFinite(rawTs)) {
    num = rawTs;
  } else if (typeof rawTs === "bigint") {
    num = Number(rawTs);
  } else if (
    typeof rawTs === "object" &&
    rawTs !== null &&
    "toNumber" in rawTs &&
    typeof (rawTs as { toNumber?: unknown }).toNumber === "function"
  ) {
    num = (rawTs as { toNumber(): number }).toNumber();
  }
  if (num === undefined || !Number.isFinite(num) || num <= 0) {
    return fallbackIso;
  }
  const ms = num > 1_000_000_000_000 ? num : num * 1000;
  return new Date(ms).toISOString();
}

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

export class WhatsAppIncomingInstance implements IncomingConnectorInstance {
  private readonly ctx: ConnectorPluginContext<WhatsAppIncomingConfig>;
  private readonly now: () => number;

  private store: EncryptedConnectorStore | null = null;
  private signalStore: EncryptedSignalStore | null = null;
  private prefsStore: ConnectorPrefsStore | null = null;
  private mapper: WhatsAppToIngestMapper | null = null;
  private bridge: BaileysWorkerBridge | null = null;

  private started = false;
  private stopped = false;
  private disconnected = false;
  private localCapturePaused = false;
  private baileysRunning = false;
  private baileysConnected = false;
  private baileysReconnecting = false;
  private currentPairingCodeMode = false;
  private pairingState: WhatsAppPairingState = "idle";
  private qrDataUrl: string | null = null;
  private pairingCode: string | null = null;
  private ownAccountLabel: string | null = null;
  private lastError: string | null = null;
  private emittedEventsCount = 0;
  private failedBatchesCount = 0;
  private readonly recentErrors: Array<{ timestamp: string; error: string }> = [];

  private sessionEpoch = 0;
  private emitChain: Promise<void> = Promise.resolve();
  private readonly resolvedGroups = new Set<string>();
  private readonly resolvedNewsletters = new Set<string>();

  private readonly stateListeners = new Set<(snapshot: ConnectorSnapshot) => void>();
  private readonly eventListeners = new Set<
    (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>
  >();

  readonly filters: IncomingChatFilterApi;

  private constructor(ctx: ConnectorPluginContext<WhatsAppIncomingConfig>) {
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
    ctx: ConnectorPluginContext<WhatsAppIncomingConfig>,
  ): Promise<WhatsAppIncomingInstance> {
    const instance = new WhatsAppIncomingInstance(ctx);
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
    this.resolvedGroups.clear();
    this.resolvedNewsletters.clear();

    fs.mkdirSync(path.dirname(this.ctx.paths.dbPath), { recursive: true, mode: 0o700 });
    const store = await EncryptedConnectorStore.open({
      dbPath: this.ctx.paths.dbPath,
      secretStore: this.ctx.secretStore,
      now: this.now,
    });
    const signalStore = await EncryptedSignalStore.open({
      store,
      secretStore: this.ctx.secretStore,
      now: this.now,
    });
    const prefsStore = new ConnectorPrefsStore({ store, now: this.now });

    // Seed initial sync settings from config only when not previously persisted.
    const existingSyncRaw = store.getProviderState(WA_APP_PREFS_NAMESPACE, SYNC_SETTINGS_KEY);
    if (!existingSyncRaw && (this.ctx.config.syncMode || this.ctx.config.backfillDays)) {
      prefsStore.setSyncSettings({
        ...(this.ctx.config.syncMode ? { mode: this.ctx.config.syncMode } : {}),
        ...(this.ctx.config.backfillDays !== undefined
          ? { backfillDays: this.ctx.config.backfillDays }
          : {}),
      });
    }

    const syncPrefs = prefsStore.getSyncSettings();
    this.localCapturePaused = syncPrefs.localCapturePaused;
    this.baileysRunning = false;
    this.baileysConnected = false;
    this.baileysReconnecting = false;
    this.pairingState = "idle";
    this.qrDataUrl = null;
    this.pairingCode = null;
    this.ownAccountLabel = null;
    this.lastError = null;

    const initialWindow =
      this.ctx.config.syncWindow ??
      (syncPrefs.mode === "backfill"
        ? createBackfillSyncWindow(syncPrefs.backfillDays, { now: new Date(this.now()) })
        : createLiveSyncWindow(new Date(this.now())));

    const mapper = new WhatsAppToIngestMapper({
      now: this.now,
      syncWindow: initialWindow,
      initialLidPnMappings: signalStore.getAllLidPnMappings(),
      onLidPnLearned: (learned) => {
        if (this.signalStore && !this.signalStore.isClosed()) {
          this.signalStore.upsertLidPnMappings(learned);
        }
      },
    });

    this.store = store;
    this.signalStore = signalStore;
    this.prefsStore = prefsStore;
    this.mapper = mapper;

    this.syncMapperPolicyFromPrefs();
  }

  private async ensureStoresOpen(): Promise<void> {
    if (
      !this.store ||
      this.store.isClosed() ||
      !this.signalStore ||
      this.signalStore.isClosed() ||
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
    const excluded = new Set<string>(localPolicy.excludedIds.map((id) => jidNormalizedUser(id)));
    const localDisabled = new Set<string>(
      localPolicy.attachmentsDisabledIds.map((id) => jidNormalizedUser(id)),
    );
    const attachmentsEnabled = new Set<string>();
    for (const id of localPolicy.attachmentsEnabledIds) {
      const normalized = jidNormalizedUser(id);
      if (!excluded.has(normalized) && !localDisabled.has(normalized)) {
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

  private createBridge(): BaileysWorkerBridge {
    const transportFactory =
      this.ctx.config.createWorkerTransport ?? (() => createElectronUtilityProcessTransport());

    const activeBridge = new BaileysWorkerBridge({
      transport: transportFactory(),
      handlers: {
        onKeysGet: (category, ids) => {
          if (!this.signalStore || this.signalStore.isClosed()) return {};
          return this.signalStore.getKeysJson(category, ids);
        },
        onKeysSet: (entries) => {
          if (!this.signalStore || this.signalStore.isClosed()) return;
          this.signalStore.setKeysJsonBatched(entries);
        },
        onCredsUpdate: (credsJson) => {
          if (!this.signalStore || this.signalStore.isClosed()) return;
          this.signalStore.saveCredsJson(credsJson);
        },
        onQr: (qr) => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;
          const epoch = this.sessionEpoch;
          this.pairingState = "qr_ready";
          this.pairingCode = null;
          this.lastError = null;
          void QRCode.toDataURL(qr, { width: 240, margin: 1 })
            .then((url) => {
              if (
                this.stopped ||
                this.disconnected ||
                epoch !== this.sessionEpoch ||
                this.bridge !== activeBridge
              ) {
                return;
              }
              this.qrDataUrl = url;
              this.emitState();
            })
            .catch(() => {
              this.emitState();
            });
          this.ctx.config.onQr?.(qr);
          this.emitState();
        },
        onPairingReady: () => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;
          if (this.currentPairingCodeMode) {
            this.pairingState = "code_ready";
            this.qrDataUrl = null;
            this.lastError = null;
            this.emitState();
          }
        },
        onPairingApproved: () => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;
          this.qrDataUrl = null;
          this.pairingCode = null;
          this.pairingState = "paired";
          this.lastError = null;
          this.emitState();
        },
        onConnection: async (conn) => {
          if (this.stopped || this.disconnected || this.bridge !== activeBridge) return;

          if (conn.state === "open") {
            this.baileysConnected = true;
            this.baileysReconnecting = false;
            this.pairingState = "paired";
            this.qrDataUrl = null;
            this.pairingCode = null;
            this.lastError = null;

            const connectedAt = conn.connectedAtIso
              ? new Date(conn.connectedAtIso)
              : new Date(this.now());
            this.prefsStore?.markConnected(connectedAt.toISOString());

            if (!this.ctx.config.syncWindow) {
              this.applySyncWindowFromPrefs();
              if (this.prefsStore?.getSyncSettings().mode === "live") {
                this.mapper?.setSyncWindow(createLiveSyncWindow(connectedAt));
              }
            }

            if (this.signalStore && !this.signalStore.isClosed()) {
              const existingMeta = this.signalStore.getSyncMeta();
              if (!existingMeta) {
                const currentWindow = this.mapper?.getSyncWindow();
                this.signalStore.setSyncMeta({
                  connectedAtIso: connectedAt.toISOString(),
                  syncWindowMode: currentWindow?.mode ?? "live",
                  ...(currentWindow?.mode === "backfill"
                    ? { backfillDays: this.prefsStore?.getSyncSettings().backfillDays }
                    : {}),
                });
              }
            }

            if (conn.own) {
              this.ownAccountLabel = conn.own.name ?? conn.own.id;
              if (conn.own.lid && this.signalStore && !this.signalStore.isClosed()) {
                this.signalStore.upsertLidPnMappings([{ pn: conn.own.id, lid: conn.own.lid }]);
              }
              const ownIdentity = conn.own;
              await this.enqueueOrderedTask(async () => {
                const events = this.mapper?.mapAccountProfile(ownIdentity, connectedAt) ?? [];
                await this.emitIngestBatch(events, [], activeBridge);
              });
            }

            this.ctx.logger.info("wa_connected", {
              hasOwnIdentity: Boolean(conn.own),
            });
            this.emitState();
            return;
          }

          if (conn.state === "reconnecting") {
            this.baileysConnected = false;
            this.baileysReconnecting = true;
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            this.emitState();
            return;
          }

          if (conn.loggedOut) {
            this.baileysConnected = false;
            this.baileysRunning = false;
            this.baileysReconnecting = false;
            this.pairingState = "requires_reconnect";
            this.qrDataUrl = null;
            this.pairingCode = null;
            this.lastError = "whatsapp_logged_out";
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            if (this.signalStore && !this.signalStore.isClosed()) {
              this.signalStore.clearWhatsAppAuthState();
            }
            this.ctx.logger.warn("wa_logged_out");
            this.emitState();
            return;
          }

          if (conn.state === "closed") {
            this.baileysConnected = false;
            this.baileysReconnecting = Boolean(conn.restartRequired);
            if (!conn.restartRequired && typeof conn.statusCode === "number") {
              this.recordError(`wa_connection_closed_${conn.statusCode}`);
            }
            this.prefsStore?.markOfflineIfUnset(new Date(this.now()).toISOString());
            this.emitState();
          }
        },
        onHistorySet: async (hist) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          const discovered: Array<{
            externalId: string;
            type: "direct" | "group" | "broadcast";
            title?: string | null;
            lastActivityIso?: string;
          }> = [];
          for (const chat of hist.chats) {
            if (!chat.id || isJidStatusBroadcast(chat.id)) continue;
            const id = jidNormalizedUser(chat.id);
            const title =
              (chat as { name?: string | null; subject?: string | null }).name ??
              (chat as { subject?: string | null }).subject ??
              null;
            discovered.push({
              externalId: id,
              type: resolveWhatsAppConversationType(id),
              title,
              lastActivityIso: decodeNumericTimestampIso(chat.conversationTimestamp, fallbackIso),
            });
          }
          for (const contact of hist.contacts) {
            if (!contact.id || isJidStatusBroadcast(contact.id)) continue;
            const id = jidNormalizedUser(contact.id);
            if (resolveWhatsAppConversationType(id) !== "direct") continue;
            const title = contact.name ?? contact.notify ?? null;
            if (!title) continue;
            discovered.push({
              externalId: id,
              type: "direct",
              title,
              lastActivityIso: fallbackIso,
            });
          }
          for (const msg of hist.messages) {
            const remote = msg.key?.remoteJid;
            if (!remote || isJidStatusBroadcast(remote)) continue;
            const id = jidNormalizedUser(remote);
            discovered.push({
              externalId: id,
              type: resolveWhatsAppConversationType(id),
              lastActivityIso: decodeNumericTimestampIso(msg.messageTimestamp, fallbackIso),
            });
          }
          this.recordDiscoveredChats(discovered);

          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            const events = this.mapper.mapHistorySet(hist);
            const descriptors = hist.messages.flatMap((msg) =>
              extractDownloadableMediaFromWAMessage(msg),
            );
            await this.emitIngestBatch(events, descriptors, activeBridge);
          });
        },
        onMessagesUpsert: async (upsert) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          const discovered: Array<{
            externalId: string;
            type: "direct" | "group" | "broadcast";
            title?: string | null;
            lastActivityIso?: string;
          }> = [];
          for (const msg of upsert.messages) {
            const remoteJid = msg.key?.remoteJid;
            if (remoteJid && !isJidStatusBroadcast(remoteJid)) {
              const normalized = jidNormalizedUser(remoteJid);
              discovered.push({
                externalId: normalized,
                type: resolveWhatsAppConversationType(normalized),
                lastActivityIso: decodeNumericTimestampIso(msg.messageTimestamp, fallbackIso),
              });
              if (normalized.endsWith("@g.us") || normalized.endsWith("@newsletter")) {
                void this.ensureConversationMetadataEnriched(normalized, activeBridge);
              }
            }
          }
          this.recordDiscoveredChats(discovered);
          this.prefsStore?.recordLastSeen(fallbackIso);

          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            const events: IngestEvent[] = [];
            const descriptors: DownloadableMediaDescriptor[] = [];
            for (const msg of upsert.messages) {
              events.push(...this.mapper.mapWAMessage(msg));
              descriptors.push(...extractDownloadableMediaFromWAMessage(msg));
            }
            await this.emitIngestBatch(events, descriptors, activeBridge);
          });
        },
        onMessagesUpdate: async (updates) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            const events = this.mapper.mapMessagesUpdate(updates);
            const descriptors = updates.flatMap((u) =>
              extractDownloadableMediaFromWAMessageUpdate(u),
            );
            await this.emitIngestBatch(events, descriptors, activeBridge);
          });
        },
        onMessagesDelete: async (deletion) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapMessagesDelete(deletion), [], activeBridge);
          });
        },
        onMessagesReaction: async (reactions) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapMessagesReaction(reactions), [], activeBridge);
          });
        },
        onChatsUpsert: async (chats) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            chats
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                const title =
                  (c as { name?: string | null; subject?: string | null }).name ??
                  (c as { subject?: string | null }).subject ??
                  null;
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title,
                  lastActivityIso: decodeNumericTimestampIso(c.conversationTimestamp, fallbackIso),
                };
              }),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapChats(chats), [], activeBridge);
          });
        },
        onChatsUpdate: async (chats) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            chats
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                const title =
                  (c as { name?: string | null; subject?: string | null }).name ??
                  (c as { subject?: string | null }).subject ??
                  null;
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title,
                  lastActivityIso: decodeNumericTimestampIso(c.conversationTimestamp, fallbackIso),
                };
              }),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapChats(chats), [], activeBridge);
          });
        },
        onContactsUpsert: async (contacts) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            contacts
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title: c.name ?? c.notify ?? null,
                  lastActivityIso: fallbackIso,
                };
              }),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapContacts(contacts), [], activeBridge);
          });
        },
        onContactsUpdate: async (contacts) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            contacts
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title: c.name ?? c.notify ?? null,
                  lastActivityIso: fallbackIso,
                };
              }),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapContacts(contacts), [], activeBridge);
          });
        },
        onGroupsUpsert: async (groups) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            groups
              .filter((g) => Boolean(g.id) && !isJidStatusBroadcast(g.id))
              .map((g) => ({
                externalId: jidNormalizedUser(g.id),
                type: "group" as const,
                title: g.subject ?? null,
                lastActivityIso: fallbackIso,
              })),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapGroups(groups), [], activeBridge);
          });
        },
        onGroupsUpdate: async (groups) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          const fallbackIso = new Date(this.now()).toISOString();
          this.recordDiscoveredChats(
            groups
              .filter((g) => Boolean(g.id) && !isJidStatusBroadcast(g.id!))
              .map((g) => ({
                externalId: jidNormalizedUser(g.id!),
                type: "group" as const,
                title: g.subject ?? null,
                lastActivityIso: fallbackIso,
              })),
          );
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapGroups(groups), [], activeBridge);
          });
        },
        onGroupParticipantsUpdate: async (update) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            const evt = this.mapper.mapGroupParticipantsUpdate(update);
            if (evt) {
              await this.emitIngestBatch([evt], [], activeBridge);
            }
          });
        },
        onLidMappingUpdate: async (mapping: LidPnMappingRecord) => {
          if (!this.mapper || this.stopped || this.disconnected || this.bridge !== activeBridge) {
            return;
          }
          await this.enqueueOrderedTask(async () => {
            if (!this.mapper) return;
            await this.emitIngestBatch(this.mapper.mapLidMappings([mapping]), [], activeBridge);
          });
        },
        onError: (errorCode) => {
          const sanitized = this.recordError(errorCode);
          this.ctx.logger.warn("wa_worker_error", { errorCode: sanitized });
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
    activeBridge: BaileysWorkerBridge | null,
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
      isAttachmentsEnabledForChat: (convId) =>
        this.mapper ? this.mapper.isConversationAttachmentsEnabled(convId) : false,
      shouldAllowDownloads: () =>
        !this.stopped &&
        !this.disconnected &&
        !this.localCapturePaused &&
        Boolean(activeBridge) &&
        this.bridge === activeBridge &&
        Boolean(this.store && !this.store.isClosed()),
      downloadMedia: async (message, dlOpts) => {
        if (!activeBridge || this.bridge !== activeBridge) {
          throw Object.assign(new Error("WhatsApp bridge unavailable."), {
            code: "wa_media_download_unavailable",
          });
        }
        return await activeBridge.downloadMedia(message, dlOpts);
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
      type: "direct" | "group" | "broadcast";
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

  private async ensureConversationMetadataEnriched(
    jid: string,
    activeBridge: BaileysWorkerBridge,
  ): Promise<void> {
    if (
      this.bridge !== activeBridge ||
      !this.mapper ||
      this.localCapturePaused ||
      this.stopped ||
      this.disconnected
    ) {
      return;
    }
    const normalized = jidNormalizedUser(jid);
    if (normalized.endsWith("@g.us") && !this.resolvedGroups.has(normalized)) {
      this.resolvedGroups.add(normalized);
      try {
        const meta = await activeBridge.getGroupMetadata(normalized);
        if (meta && this.bridge === activeBridge && this.mapper) {
          this.recordDiscoveredChats([
            {
              externalId: meta.jid,
              type: "group",
              title: meta.subject ?? undefined,
            },
          ]);
          const events = this.mapper.mapGroups([
            {
              id: meta.jid,
              subject: meta.subject ?? undefined,
              participants: meta.participantJids.map((id) => ({ id, admin: null })),
            },
          ]);
          await this.enqueueOrderedTask(async () => {
            await this.emitIngestBatch(events, [], activeBridge);
          });
        }
      } catch {
        this.resolvedGroups.delete(normalized);
      }
    } else if (normalized.endsWith("@newsletter") && !this.resolvedNewsletters.has(normalized)) {
      this.resolvedNewsletters.add(normalized);
      try {
        const meta = await activeBridge.getNewsletterMetadata(normalized);
        if (meta?.name && this.bridge === activeBridge && this.mapper) {
          this.recordDiscoveredChats([
            {
              externalId: meta.jid,
              type: "broadcast",
              title: meta.name,
            },
          ]);
          const events = this.mapper.mapChats([{ id: meta.jid, name: meta.name }]);
          await this.enqueueOrderedTask(async () => {
            await this.emitIngestBatch(events, [], activeBridge);
          });
        }
      } catch {
        this.resolvedNewsletters.delete(normalized);
      }
    }
  }

  private async shutdownBridgeBounded(revoke: boolean): Promise<void> {
    const activeBridge = this.bridge;
    if (!activeBridge) {
      return;
    }
    this.bridge = null;
    this.baileysConnected = false;
    this.baileysRunning = false;
    this.baileysReconnecting = false;

    const timeoutMs = Math.max(
      100,
      this.ctx.config.workerShutdownTimeoutMs ?? DEFAULT_WORKER_SHUTDOWN_TIMEOUT_MS,
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        activeBridge.stop(revoke).catch(() => {}),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      activeBridge.dispose();
    }
  }

  private ensureRiskDisclosureAccepted(): void {
    if (!this.prefsStore || !this.prefsStore.isRiskDisclosureAccepted()) {
      throw Object.assign(
        new Error(
          "WhatsApp unofficial-protocol account risk disclosure must be accepted before pairing.",
        ),
        { code: "risk_disclosure_required" },
      );
    }
  }

  private async stopSessionOnBridge(): Promise<void> {
    if (!this.bridge) {
      return;
    }
    const activeBridge = this.bridge;
    this.baileysConnected = false;
    this.baileysRunning = false;
    this.baileysReconnecting = false;

    const timeoutMs = Math.max(
      100,
      this.ctx.config.workerShutdownTimeoutMs ?? DEFAULT_WORKER_SHUTDOWN_TIMEOUT_MS,
    );
    let timedOut = false;
    let failed = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        activeBridge.stop(false).catch(() => {
          failed = true;
        }),
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            timedOut = true;
            resolve();
          }, timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }
    if (timedOut || failed) {
      this.bridge = null;
      activeBridge.dispose();
    }
  }

  private async startBaileysInternal(opts?: { pairingCodeMode?: boolean }): Promise<void> {
    this.ensureRiskDisclosureAccepted();
    if (this.stopped) {
      throw new Error("WhatsApp incoming plugin is stopped.");
    }
    await this.ensureStoresOpen();
    if (!this.signalStore || this.signalStore.isClosed()) {
      throw new Error("Signal store is unavailable.");
    }

    if (this.bridge && this.baileysRunning) {
      await this.stopSessionOnBridge();
    }
    if (!this.bridge) {
      this.bridge = this.createBridge();
    }

    this.currentPairingCodeMode = opts?.pairingCodeMode ?? false;
    this.qrDataUrl = null;
    this.pairingCode = null;
    this.pairingState = "idle";
    this.lastError = null;

    await this.bridge.waitUntilReady();
    const credsJson = this.signalStore.loadCredsJson();
    await this.bridge.start(credsJson, { pairingCodeMode: this.currentPairingCodeMode });
    this.baileysRunning = true;
    this.emitState();
  }

  private async requestPairingCodeInternal(phoneNumber: string): Promise<string> {
    this.ensureRiskDisclosureAccepted();
    if (this.stopped) {
      throw new Error("WhatsApp incoming plugin is stopped.");
    }
    await this.ensureStoresOpen();

    const digits = phoneNumber.replace(/\D/g, "");
    if (digits.length < 7 || digits.length > 15) {
      throw Object.assign(
        new Error("Phone number must contain 7 to 15 digits (E.164 format)."),
        { code: "invalid_phone_number" },
      );
    }

    if (!this.baileysRunning || !this.currentPairingCodeMode || !this.bridge) {
      await this.startBaileysInternal({ pairingCodeMode: true });
    }

    if (!this.bridge) {
      throw new Error("Baileys worker bridge is unavailable.");
    }
    const code = await this.bridge.requestPairingCode(digits);
    this.pairingCode = code;
    this.pairingState = "code_ready";
    this.qrDataUrl = null;
    this.lastError = null;
    this.emitState();
    return code;
  }

  private async relinkInternal(opts?: { pairingCodeMode?: boolean }): Promise<void> {
    this.ensureRiskDisclosureAccepted();
    if (this.stopped) {
      throw new Error("WhatsApp incoming plugin is stopped.");
    }
    await this.ensureStoresOpen();
    if (!this.signalStore || this.signalStore.isClosed()) {
      throw new Error("Signal store is unavailable.");
    }

    if (this.bridge && this.baileysRunning) {
      await this.stopSessionOnBridge();
    }
    this.baileysConnected = false;
    this.baileysRunning = false;
    this.baileysReconnecting = false;
    this.signalStore.clearWhatsAppAuthState();
    this.applySyncWindowFromPrefs();
    await this.startBaileysInternal(opts);
  }

  private async disconnectAndUnlinkInternal(): Promise<void> {
    this.sessionEpoch += 1;
    this.emitChain = Promise.resolve();
    this.disconnected = true;

    await this.shutdownBridgeBounded(true);

    if (this.signalStore && !this.signalStore.isClosed()) {
      try {
        this.signalStore.clearWhatsAppAuthState();
      } catch {
        // Ignore clear error during disconnect teardown.
      }
      this.signalStore.close();
    }
    this.signalStore = null;

    if (this.store && !this.store.isClosed()) {
      await this.store.wipeLocalState();
    }
    this.store = null;
    this.prefsStore = null;
    this.mapper = null;

    this.localCapturePaused = false;
    this.pairingState = "idle";
    this.qrDataUrl = null;
    this.pairingCode = null;
    this.ownAccountLabel = null;
    this.lastError = null;
    this.resolvedGroups.clear();
    this.resolvedNewsletters.clear();

    this.ctx.logger.info("wa_disconnected_and_unlinked");
    this.emitState();
  }

  private evaluateOfflineNudge(): {
    lastSeenAtIso: string | null;
    offlineDurationSec: number;
    offlineNudgeActive: boolean;
  } {
    if (!this.prefsStore || !this.store || this.store.isClosed()) {
      return {
        lastSeenAtIso: null,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const activity = this.prefsStore.getRuntimeActivity();
    const effectiveOfflineSince =
      !this.baileysConnected && (activity.offlineSinceIso || activity.lastSeenAtIso)
        ? (activity.offlineSinceIso ?? activity.lastSeenAtIso)
        : null;
    if (!effectiveOfflineSince) {
      return {
        lastSeenAtIso: activity.lastSeenAtIso,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const sinceMs = Date.parse(effectiveOfflineSince);
    const offlineMs = Number.isFinite(sinceMs) ? Math.max(0, this.now() - sinceMs) : 0;
    const offlineDurationSec = Math.floor(offlineMs / 1000);
    const offlineNudgeActive = offlineMs >= OFFLINE_NUDGE_THRESHOLD_MS;

    if (
      offlineNudgeActive &&
      activity.offlineNudgeNotifiedForSinceIso !== effectiveOfflineSince
    ) {
      this.prefsStore.markOfflineNudgeNotified(effectiveOfflineSince);
      if (this.ctx.notifications.isSupported()) {
        this.ctx.notifications.show({
          title: "WhatsApp Offline",
          body: `WhatsApp has been disconnected for over 24 hours. Open ${this.ctx.appName} to reconnect.`,
        });
      }
    }

    return {
      lastSeenAtIso: activity.lastSeenAtIso,
      offlineDurationSec,
      offlineNudgeActive,
    };
  }

  private computeConnectorStatus(riskAccepted: boolean): ConnectorStatus {
    if (this.disconnected || !this.store || this.store.isClosed()) {
      return "disconnected";
    }
    if (!riskAccepted) {
      return "disconnected";
    }
    if (this.pairingState === "requires_reconnect") {
      return "requires_reconnect";
    }
    if (this.localCapturePaused) {
      return "paused";
    }
    if (this.baileysConnected) {
      return "connected";
    }
    if (this.baileysReconnecting) {
      return "reconnecting";
    }
    if (this.baileysRunning) {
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
    const normalizedId = jidNormalizedUser(externalId);
    this.prefsStore.setChatExcluded(normalizedId, excluded);
    this.syncMapperPolicyFromPrefs();

    const catalogEntry = this.prefsStore
      .listChatCatalog()
      .find((entry) => entry.externalId === normalizedId);
    const convType = catalogEntry?.type ?? resolveWhatsAppConversationType(normalizedId);
    const title = catalogEntry?.title ?? this.mapper.getChatTitle(normalizedId);

    if (excluded) {
      const excludedEvent: ConversationUpsertedEvent = {
        sourceEventId: `wa_conv_excl:${normalizedId}:${title ?? ""}:${this.now()}`,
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
      const includeEvents = this.mapper.mapChats([
        { id: normalizedId, name: title ?? undefined },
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
    const normalizedId = jidNormalizedUser(externalId);
    if (enabled && this.mapper.isConversationExcluded(normalizedId)) {
      throw new Error("Cannot enable attachments for an excluded chat.");
    }
    this.prefsStore.setChatAttachmentsEnabled(normalizedId, enabled);
    this.syncMapperPolicyFromPrefs();
    this.emitState();
  }

  private async refreshChatsInternal(): Promise<void> {
    await this.ensureStoresOpen();
    if (this.bridge && this.baileysConnected) {
      await this.bridge.resyncAppState().catch(() => {});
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

    const shouldAutoStart =
      this.ctx.config.autoStartWorker !== false &&
      Boolean(this.prefsStore?.isRiskDisclosureAccepted()) &&
      (Boolean(this.ctx.config.createWorkerTransport) || isElectronRuntime());

    if (shouldAutoStart && !this.baileysRunning) {
      await this.startBaileysInternal({ pairingCodeMode: false });
    } else {
      this.emitState();
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.started = false;
    this.sessionEpoch += 1;
    this.emitChain = Promise.resolve();

    await this.shutdownBridgeBounded(false);

    if (this.signalStore && !this.signalStore.isClosed()) {
      this.signalStore.close();
    }
    if (this.store && !this.store.isClosed()) {
      this.store.close();
    }

    this.emitState();
  }

  getSnapshot(): ConnectorSnapshot {
    const storeOpen = Boolean(this.store && !this.store.isClosed() && !this.disconnected);
    const riskDisclosure: RiskDisclosureState =
      storeOpen && this.prefsStore
        ? this.prefsStore.getRiskDisclosure()
        : { accepted: false, version: RISK_DISCLOSURE_VERSION, acceptedAtIso: null };
    const syncSettings: SyncSettingsState =
      storeOpen && this.prefsStore
        ? this.prefsStore.getSyncSettings()
        : {
            mode: "live",
            backfillDays: MAX_BACKFILL_DAYS,
            localCapturePaused: this.localCapturePaused,
          };

    const status = this.computeConnectorStatus(riskDisclosure.accepted);
    const offline = this.evaluateOfflineNudge();
    const filterState = this.buildFilterState();

    return buildWhatsAppConnectorSnapshot({
      status,
      pairingState: this.pairingState,
      riskDisclosure,
      syncSettings: {
        ...syncSettings,
        localCapturePaused: this.localCapturePaused || syncSettings.localCapturePaused,
      },
      qrDataUrl: this.qrDataUrl,
      pairingCode: this.pairingCode,
      ownAccountLabel: this.ownAccountLabel,
      lastSeenAtIso: offline.lastSeenAtIso,
      offlineDurationSec: offline.offlineDurationSec,
      offlineNudgeActive: offline.offlineNudgeActive,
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
        case "accept_risk": {
          if (this.stopped) {
            return {
              ok: false,
              errorCode: "plugin_stopped",
              errorMessage: "WhatsApp plugin is stopped.",
            };
          }
          await this.ensureStoresOpen();
          if (!this.prefsStore) {
            return {
              ok: false,
              errorCode: "store_unavailable",
              errorMessage: "Preferences store is unavailable.",
            };
          }
          this.prefsStore.acceptRiskDisclosure();
          this.emitState();
          return { ok: true };
        }

        case "start_qr": {
          await this.startBaileysInternal({ pairingCodeMode: false });
          return { ok: true };
        }

        case "request_pairing_code": {
          const phone = typeof payload?.phoneNumber === "string" ? payload.phoneNumber : "";
          const code = await this.requestPairingCodeInternal(phone);
          return { ok: true, data: { code } };
        }

        case "relink": {
          const pairingCodeMode = payload?.pairingCodeMode === true;
          await this.relinkInternal({ pairingCodeMode });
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
            errorMessage: `Unsupported WhatsApp action: ${actionId}`,
          };
      }
    } catch (err) {
      const errorCode =
        err && typeof err === "object" && "code" in err && typeof (err as { code?: unknown }).code === "string"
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
    return buildSanitizedDiagnosticsSnapshot({
      appId: `incoming:${this.ctx.connectorId}`,
      clientVersion: this.ctx.appVersion,
      installationId: null,
      deviceId: null,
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

  // Helpers exposed for unit/integration verification without leaking sink concepts
  isConversationAttachmentsEnabled(remoteJid: string): boolean {
    return this.mapper ? this.mapper.isConversationAttachmentsEnabled(remoteJid) : false;
  }

  getBridge(): BaileysWorkerBridge | null {
    return this.bridge;
  }

  getSignalStore(): EncryptedSignalStore | null {
    return this.signalStore;
  }

  getPrefsStore(): ConnectorPrefsStore | null {
    return this.prefsStore;
  }

  getConnectorStore(): EncryptedConnectorStore | null {
    return this.store;
  }
}
