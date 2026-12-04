import fs from "node:fs";
import path from "node:path";
import type {
  ConnectorActionResult,
  ConnectorPluginContext,
  ConnectorSnapshot,
  ConnectorStatus,
  NormalizedIncomingEvent,
  OutgoingConnectorInstance,
  OutgoingSourceRegistration,
} from "@mnevie/connector-core";
import {
  DEFAULT_AUTH_BASE_URL,
  OAuthPkceTokenProvider,
  PersonalTokenProvider,
  type TokenProvider,
} from "@mnevie/connector-kit/auth";
import {
  buildSanitizedDiagnosticsSnapshot,
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
  type SanitizedReceiptSummary,
} from "@mnevie/connector-kit/diagnostics";
import type { SecretStore } from "@mnevie/connector-kit/platform";
import {
  CommandInboxPoller,
  ConnectorLifecycleRuntime,
  DEFAULT_BASE_BACKOFF_MS,
  DEFAULT_COMMAND_POLL_INTERVAL_MS,
  DEFAULT_DRAIN_INTERVAL_MS,
  DEFAULT_HEARTBEAT_INTERVAL_MS,
  DEFAULT_JITTER_RATIO,
  DEFAULT_MAX_BACKOFF_MS,
  DEFAULT_POLICY_POLL_INTERVAL_MS,
  ErrorReactionHandler,
  MandatoryUpdateGate,
  PolicySyncManager,
  SpoolDrainer,
  StatusHeartbeatLoop,
  filterEventForPolicy,
  mapShellStatusToInstallationStatus,
} from "@mnevie/connector-kit/runtime";
import type { ConnectorShell, ConnectorShellStatus } from "@mnevie/connector-kit/shell";
import {
  DEFAULT_MAX_SPOOL_AGE_MS,
  DEFAULT_MAX_SPOOL_BYTES,
  EncryptedConnectorStore,
  type AuthState,
  type SpoolBoundsOptions,
  type SpoolEvictionResult,
  type SpoolMetrics,
} from "@mnevie/connector-kit/storage";
import { IngestionClient } from "@mnevie/ingestion-client";
import {
  INGESTION_API_BASE_URL,
  SEMVER_REGEX,
  type IngestEvent,
  type InstallationPolicyResponse,
  type InstallationStatus,
} from "@mnevie/ingestion-protocol";
import {
  resolveIncomingEventAttachments,
  toSanitizedAttachmentPlaceholder,
} from "./media-uploader.js";
import {
  ScopedSourceTokenProvider,
  createScopedSecretStore,
} from "./secret-namespace.js";
import { purgeExcludedConversationsFromSpool } from "./spool-purge.js";
import {
  buildMnevieConnectorSnapshot,
  type MnevieSourceUiSummary,
} from "./ui-view.js";

export const DEFAULT_MNEVIE_OAUTH_CLIENT_ID = "mnevie-whatsapp-connector" as const;
const MNEVIE_CONFIG_NAMESPACE = "mnevie_config";
const MNEVIE_ENDPOINT_STATE_KEY = "endpoint";
const MNEVIE_FILTERS_NAMESPACE = "mnevie_filters";
const MNEVIE_LOCALLY_EXCLUDED_STATE_KEY = "locally_excluded_ids";

export interface TokenProviderFactoryParams {
  sourceId?: string;
  secretStore: SecretStore;
  clientId: string;
  deviceKey: string;
  authBaseUrl: string;
  baseUrl: string;
}

export interface MnevieOutgoingConfig {
  baseUrl?: string;
  authBaseUrl?: string;
  oauthClientId?: string;
  deviceKey?: string;
  personalToken?: string;
  sourceTokens?: Record<string, string>;
  policyPollIntervalMs?: number;
  drainIntervalMs?: number;
  heartbeatIntervalMs?: number;
  commandPollIntervalMs?: number;
  maxSpoolAgeMs?: number;
  maxSpoolBytes?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  jitterRatio?: number;
  fetchImpl?: typeof fetch;
  now?: () => number;
  random?: () => number;
  openBrowser?: (authorizeUrl: string) => Promise<void> | void;
  tokenProviderFactory?: (params: TokenProviderFactoryParams) => TokenProvider;
  sourceSecretStoreFactory?: (sourceId: string, parentSecretStore: SecretStore) => SecretStore;
  onWiped?: (params: {
    reason: string;
    takeover: boolean;
    sourceId?: string;
  }) => Promise<void> | void;
  onRequiresReconnect?: (params: {
    errorCode: string;
    reason: string;
    sourceId?: string;
  }) => Promise<void> | void;
}

interface RecentErrorRecord {
  timestamp: string;
  error: unknown;
  httpStatus?: number;
}

interface SharedSourceEntry {
  mode: "shared";
  source: OutgoingSourceRegistration;
  dbPath: string;
  secretStore: SecretStore;
  store: EncryptedConnectorStore;
  drainer: SpoolDrainer;
  locallyExcludedIds: Set<string>;
  ingestChain: Promise<void>;
  wiped: boolean;
  status: ConnectorStatus;
}

interface DedicatedSourceEntry {
  mode: "dedicated";
  source: OutgoingSourceRegistration;
  dbPath: string;
  secretStore: SecretStore;
  store: EncryptedConnectorStore;
  tokenProvider: TokenProvider;
  runtime: ConnectorLifecycleRuntime;
  locallyExcludedIds: Set<string>;
  ingestChain: Promise<void>;
  wiped: boolean;
  lastError: string | null;
  lastPolicySyncAtIso: string | null;
  lastSeenAtIso: string | null;
}

type ManagedSourceEntry = SharedSourceEntry | DedicatedSourceEntry;

function createAbortError(message = "The operation was aborted."): Error {
  const err = new Error(message);
  err.name = "AbortError";
  return err;
}

function combineAbortSignals(a: AbortSignal, b: AbortSignal): AbortSignal {
  if (typeof AbortSignal.any === "function") {
    return AbortSignal.any([a, b]);
  }
  const controller = new AbortController();
  const onAbort = (): void => controller.abort();
  if (a.aborted || b.aborted) {
    controller.abort();
    return controller.signal;
  }
  a.addEventListener("abort", onAbort, { once: true });
  b.addEventListener("abort", onAbort, { once: true });
  return controller.signal;
}

async function raceWithAbortSignal<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    throw createAbortError();
  }
  let onAbort: (() => void) | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_resolve, reject) => {
        onAbort = () => reject(createAbortError());
        signal.addEventListener("abort", onAbort, { once: true });
      }),
    ]);
  } finally {
    if (onAbort) {
      signal.removeEventListener("abort", onAbort);
    }
  }
}

function sanitizeSourcePathSegment(sourceId: string): string {
  const trimmed = sourceId.trim();
  const safe = trimmed.replace(/[^a-zA-Z0-9._-]/g, "_");
  if (!safe || safe === "." || safe === "..") {
    throw new Error(`Invalid sourceId "${sourceId}"`);
  }
  return safe;
}

function sanitizeDeviceKey(raw: string): string {
  const safe = raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 64);
  return safe || "mnevie-desktop-1";
}

function sanitizeEndpointUrl(raw: unknown, fieldName: string): string {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new Error(`${fieldName} must be a non-empty URL.`);
  }
  const parsed = new URL(raw.trim());
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new Error(`${fieldName} must use https: or http: protocol.`);
  }
  return parsed.toString().replace(/\/+$/, "");
}

function resolveSemver(version: string): string {
  return SEMVER_REGEX.test(version) ? version : "0.1.0";
}

function loadPersistedLocallyExcludedIds(store: EncryptedConnectorStore): Set<string> {
  const excluded = new Set<string>();
  if (store.isClosed()) {
    return excluded;
  }
  try {
    const raw = store.getProviderState(MNEVIE_FILTERS_NAMESPACE, MNEVIE_LOCALLY_EXCLUDED_STATE_KEY);
    if (!raw) {
      return excluded;
    }
    const parsed = JSON.parse(raw) as unknown;
    if (Array.isArray(parsed)) {
      for (const item of parsed) {
        if (typeof item === "string" && item.trim()) {
          excluded.add(item.trim());
        }
      }
    }
  } catch {
    // Ignore corrupt filter state.
  }
  return excluded;
}

function persistLocallyExcludedIds(
  store: EncryptedConnectorStore,
  excludedIds: ReadonlySet<string>,
): void {
  if (store.isClosed()) {
    return;
  }
  if (excludedIds.size === 0) {
    store.deleteProviderState(MNEVIE_FILTERS_NAMESPACE, MNEVIE_LOCALLY_EXCLUDED_STATE_KEY);
    return;
  }
  store.setProviderState(
    MNEVIE_FILTERS_NAMESPACE,
    MNEVIE_LOCALLY_EXCLUDED_STATE_KEY,
    JSON.stringify([...excludedIds]),
  );
}

function scrubConversationUpsertedTombstone(
  event: Extract<IngestEvent, { kind: "conversation.upserted" }>,
): IngestEvent {
  const title =
    typeof event.conversation.title === "string" && event.conversation.title.trim()
      ? event.conversation.title.trim()
      : undefined;
  return {
    sourceEventId: event.sourceEventId,
    kind: "conversation.upserted",
    occurredAt: event.occurredAt,
    mode: event.mode,
    conversation: {
      externalId: event.conversation.externalId,
      type: event.conversation.type,
      ...(title ? { title } : {}),
    },
    excluded: true,
  };
}

function sanitizeEventAttachmentsToPlaceholders(event: IngestEvent): IngestEvent {
  if (
    (event.kind !== "message.created" && event.kind !== "message.edited") ||
    !event.message.attachments ||
    event.message.attachments.length === 0
  ) {
    return event;
  }
  const placeholders = event.message.attachments.map(toSanitizedAttachmentPlaceholder);
  if (event.kind === "message.created") {
    return {
      ...event,
      message: {
        ...event.message,
        attachments: placeholders,
      },
    };
  }
  return {
    ...event,
    message: {
      ...event.message,
      attachments: placeholders,
    },
  };
}

function toDiagnosticsStatus(
  status: ConnectorStatus,
): "connected" | "reconnecting" | "requires_reconnect" | "paused" | "disconnected" | "update_required" | "takeover_displaced" {
  switch (status) {
    case "connected":
    case "reconnecting":
    case "requires_reconnect":
    case "paused":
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

export class MnevieOutgoingInstance implements OutgoingConnectorInstance {
  private readonly ctx: ConnectorPluginContext<MnevieOutgoingConfig>;
  private readonly config: MnevieOutgoingConfig;
  private readonly now: () => number;
  private readonly clientVersion: string;
  private readonly deviceKey: string;

  private baseUrl: string;
  private authBaseUrl: string;
  private oauthClientId: string;

  private readonly stateListeners = new Set<(snapshot: ConnectorSnapshot) => void>();
  private readonly registeredSourceSpecs = new Map<string, OutgoingSourceRegistration>();
  private readonly sources = new Map<string, ManagedSourceEntry>();
  private readonly pendingSourceRegistrations = new Map<string, Promise<void>>();
  private readonly unlinkedSources = new Set<string>();

  private coordinatorSecretStore: SecretStore;
  private coordinatorStore!: EncryptedConnectorStore;
  private sharedTokenProvider!: TokenProvider;
  private coordinatorClient!: IngestionClient;
  private coordinatorUpdateGate!: MandatoryUpdateGate;
  private coordinatorErrorHandler!: ErrorReactionHandler;
  private coordinatorPolicySync!: PolicySyncManager;
  private coordinatorHeartbeatLoop!: StatusHeartbeatLoop;
  private coordinatorCommandPoller!: CommandInboxPoller;
  private coordinatorAbortController = new AbortController();

  private started = false;
  private stopped = false;
  private sharedWiping = false;
  private sharedWiped = false;
  private sharedWipePromise: Promise<{ wiped: boolean; capturedToken: string | null }> | null = null;
  private takeoverDisplaced = false;
  private authState: AuthState = "signed_out";
  private authPaused = false;
  private capturePaused = false;
  private capturePauseReason: string | null = null;
  private localPaused = false;
  private coordinatorStatus: ConnectorShellStatus = "disconnected";
  private lastError: string | null = null;
  private lastPolicySyncAtIso: string | null = null;
  private lastSeenAtIso: string | null = null;

  private readonly recentReceipts: SanitizedReceiptSummary[] = [];
  private readonly recentErrors: RecentErrorRecord[] = [];

  private constructor(
    ctx: ConnectorPluginContext<MnevieOutgoingConfig>,
    config: MnevieOutgoingConfig,
  ) {
    this.ctx = ctx;
    this.config = config;
    this.now = config.now ?? (() => Date.now());
    this.clientVersion = resolveSemver(ctx.appVersion);
    this.deviceKey = sanitizeDeviceKey(
      config.deviceKey ?? `mnevie-${ctx.platformInfo.deviceName || "desktop"}`,
    );
    this.baseUrl = config.baseUrl?.trim() || INGESTION_API_BASE_URL;
    this.authBaseUrl = config.authBaseUrl?.trim() || DEFAULT_AUTH_BASE_URL;
    this.oauthClientId = config.oauthClientId?.trim() || DEFAULT_MNEVIE_OAUTH_CLIENT_ID;
    this.coordinatorSecretStore = createScopedSecretStore(ctx.secretStore, "__coordinator__");
  }

  static async create(
    ctx: ConnectorPluginContext<MnevieOutgoingConfig>,
  ): Promise<MnevieOutgoingInstance> {
    const config = ctx.config ?? {};
    const instance = new MnevieOutgoingInstance(ctx, config);
    await instance.initializeCoordinator();
    return instance;
  }

  private createSourceSecretStore(sourceId: string): SecretStore {
    if (this.config.sourceSecretStoreFactory) {
      return this.config.sourceSecretStoreFactory(sourceId, this.ctx.secretStore);
    }
    return createScopedSecretStore(this.ctx.secretStore, `source:${sourceId}`);
  }

  private getSourceDbPath(sourceId: string): string {
    return path.join(
      this.ctx.paths.baseDir,
      "sources",
      sanitizeSourcePathSegment(sourceId),
      "connector.db",
    );
  }

  private isCoordinatorHalted(): boolean {
    return (
      this.stopped ||
      this.sharedWiping ||
      this.sharedWiped ||
      this.coordinatorAbortController.signal.aborted
    );
  }

  private createAbortableFetch(
    baseFetch: typeof fetch,
    signalGetter: () => AbortSignal,
  ): typeof fetch {
    return async (input, init) => {
      const runtimeSignal = signalGetter();
      if (runtimeSignal.aborted) {
        throw createAbortError();
      }
      const combinedSignal = init?.signal
        ? combineAbortSignals(init.signal, runtimeSignal)
        : runtimeSignal;
      const fetchPromise = baseFetch(input, { ...init, signal: combinedSignal });
      fetchPromise.catch(() => {});
      return await raceWithAbortSignal(fetchPromise, runtimeSignal);
    };
  }

  private createSharedTokenProvider(): TokenProvider {
    if (this.config.tokenProviderFactory) {
      return this.config.tokenProviderFactory({
        secretStore: this.ctx.secretStore,
        clientId: this.oauthClientId,
        deviceKey: this.deviceKey,
        authBaseUrl: this.authBaseUrl,
        baseUrl: this.baseUrl,
      });
    }

    if (this.config.personalToken?.trim()) {
      return new PersonalTokenProvider({
        token: this.config.personalToken.trim(),
        secretStore: this.ctx.secretStore,
        requireMneviePrefix: false,
      });
    }

    return new OAuthPkceTokenProvider({
      clientId: this.oauthClientId,
      clientVersion: this.clientVersion,
      deviceKey: this.deviceKey,
      deviceName: this.ctx.platformInfo.deviceName,
      authBaseUrl: this.authBaseUrl,
      resourceUrl: this.baseUrl,
      secretStore: this.ctx.secretStore,
      fetchImpl: this.config.fetchImpl,
      now: this.now,
      openBrowser: async (authorizeUrl) => {
        if (this.config.openBrowser) {
          await this.config.openBrowser(authorizeUrl);
        } else {
          await this.ctx.openExternalUrl(authorizeUrl);
        }
      },
      onAuthEvent: async (event) => {
        if (this.stopped) return;
        if (event.type === "authenticated" || event.type === "refreshed") {
          this.authState = "authenticated";
          this.authPaused = false;
        } else if (event.type === "requires_reconnect") {
          this.authState = "requires_reconnect";
          this.authPaused = true;
          this.coordinatorStatus = "requires_reconnect";
          this.lastError = event.reason ? sanitizeErrorCode(event.reason) : "requires_reconnect";
        } else if (event.type === "signed_out") {
          if (!this.sharedWiping && !this.sharedWiped) {
            this.authState = "signed_out";
            this.coordinatorStatus = "disconnected";
          }
        }
        this.emitStateChanged();
      },
      onWipeRequired: async (err) => {
        if (this.stopped) return;
        await this.executeSharedWipe({
          reason: err.reason,
          takeover: err.takeover,
          captureToken: false,
        });
      },
    });
  }

  private async initializeCoordinator(): Promise<void> {
    this.sharedWiping = false;
    this.sharedWiped = false;
    this.sharedWipePromise = null;
    this.coordinatorAbortController = new AbortController();

    fs.mkdirSync(path.dirname(this.ctx.paths.dbPath), { recursive: true, mode: 0o700 });
    this.coordinatorStore = await EncryptedConnectorStore.open({
      dbPath: this.ctx.paths.dbPath,
      secretStore: this.coordinatorSecretStore,
      now: this.now,
    });

    // Restore persisted non-secret endpoint override if present and not overridden by explicit config.
    const savedEndpointRaw = this.coordinatorStore.getProviderState(
      MNEVIE_CONFIG_NAMESPACE,
      MNEVIE_ENDPOINT_STATE_KEY,
    );
    if (savedEndpointRaw) {
      try {
        const saved = JSON.parse(savedEndpointRaw) as {
          baseUrl?: string;
          authBaseUrl?: string;
          oauthClientId?: string;
        };
        if (!this.config.baseUrl && typeof saved.baseUrl === "string" && saved.baseUrl.trim()) {
          this.baseUrl = saved.baseUrl.trim();
        }
        if (
          !this.config.authBaseUrl &&
          typeof saved.authBaseUrl === "string" &&
          saved.authBaseUrl.trim()
        ) {
          this.authBaseUrl = saved.authBaseUrl.trim();
        }
        if (
          !this.config.oauthClientId &&
          typeof saved.oauthClientId === "string" &&
          saved.oauthClientId.trim()
        ) {
          this.oauthClientId = saved.oauthClientId.trim();
        }
      } catch {
        // Ignore corrupt saved endpoint config.
      }
    }

    this.sharedTokenProvider = this.createSharedTokenProvider();
    const tokenStatus = await this.sharedTokenProvider.getStatus();
    if (tokenStatus === "authenticated") {
      this.authState = "authenticated";
    } else if (tokenStatus === "requires_reconnect") {
      this.authState = "requires_reconnect";
      this.authPaused = true;
    } else {
      this.authState = "signed_out";
    }

    const existingMeta = this.coordinatorStore.getInstallationMetadata();
    if (!existingMeta) {
      this.coordinatorStore.upsertInstallationMetadata({
        installationId: null,
        generation: 1,
        deviceKey: this.deviceKey,
        clientId: this.oauthClientId,
        authState: this.authState,
      });
    } else if (existingMeta.authState !== this.authState) {
      this.coordinatorStore.upsertInstallationMetadata({
        ...existingMeta,
        authState: this.authState,
      });
    }

    this.buildCoordinatorLoops();
  }

  private buildCoordinatorLoops(): void {
    const baseFetch = this.config.fetchImpl ?? fetch;
    this.coordinatorClient = new IngestionClient({
      baseUrl: this.baseUrl,
      clientVersion: this.clientVersion,
      getAccessToken: () => {
        if (this.isCoordinatorHalted()) {
          throw createAbortError("Mnevie outgoing runtime is halted.");
        }
        return this.sharedTokenProvider.getAccessToken();
      },
      fetchImpl: this.createAbortableFetch(
        baseFetch,
        () => this.coordinatorAbortController.signal,
      ),
    });

    this.coordinatorUpdateGate = new MandatoryUpdateGate({
      currentClientVersion: this.clientVersion,
      updater: this.ctx.updater,
      onStateChange: async (gateState) => {
        if (gateState.updateRequired && !this.isCoordinatorHalted()) {
          this.coordinatorStatus = "update_required";
          this.lastError = "connector_too_old";
          this.emitStateChanged();
        }
      },
    });

    this.coordinatorErrorHandler = new ErrorReactionHandler({
      tokenProvider: this.sharedTokenProvider,
      updateGate: this.coordinatorUpdateGate,
      now: this.now,
      isStopped: () => this.isCoordinatorHalted(),
      executeWipe: (params) => this.executeSharedWipe(params),
      onRequiresReconnect: async ({ errorCode, reason }) => {
        if (this.isCoordinatorHalted()) return;
        this.authPaused = true;
        this.authState = "requires_reconnect";
        this.coordinatorStatus = "requires_reconnect";
        this.lastError = errorCode;
        this.updateAllSharedMetadataAuthState("requires_reconnect");
        await this.config.onRequiresReconnect?.({ errorCode, reason });
        this.emitStateChanged();
      },
      onErrorRecorded: (entry) => {
        this.recordSharedError(entry);
      },
    });

    this.coordinatorPolicySync = new PolicySyncManager({
      store: this.coordinatorStore,
      client: this.coordinatorClient,
      updateGate: this.coordinatorUpdateGate,
      errorHandler: this.coordinatorErrorHandler,
      pollIntervalMs: this.config.policyPollIntervalMs ?? DEFAULT_POLICY_POLL_INTERVAL_MS,
      isStopped: () => this.isCoordinatorHalted(),
      isPaused: () =>
        this.authPaused ||
        this.authState !== "authenticated" ||
        this.coordinatorUpdateGate.isIngestionPaused(),
      onPolicyApplied: async (policy, meta) => {
        if (this.isCoordinatorHalted()) return;
        await this.applySharedPolicy(policy, meta.etag);
      },
      onError: (err) => {
        this.recordSharedError({
          timestamp: new Date(this.now()).toISOString(),
          error: err,
        });
        this.ctx.onError(err);
      },
    });

    const aggregatedStoreFacade = this.createAggregatedHeartbeatStoreFacade();
    const shellFacade: ConnectorShell = {
      start: async () => ({ singleInstanceAcquired: true }),
      setState: async () => {
        this.emitStateChanged();
      },
      getState: () => ({
        status: this.getCoordinatorShellStatus(),
        queuedEvents: this.computeSharedQueueMetrics().count,
        queueAgeSec: this.computeSharedQueueMetrics().queueAgeSec,
      }),
      showStatusPopover: async () => {},
      hideStatusPopover: () => {},
      refreshMenu: async () => [],
      dispose: () => {},
    };

    this.coordinatorHeartbeatLoop = new StatusHeartbeatLoop({
      store: aggregatedStoreFacade,
      client: this.coordinatorClient,
      clientVersion: this.clientVersion,
      errorHandler: this.coordinatorErrorHandler,
      shell: shellFacade,
      heartbeatIntervalMs: this.config.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS,
      maxSpoolAgeMs: this.config.maxSpoolAgeMs ?? DEFAULT_MAX_SPOOL_AGE_MS,
      maxSpoolBytes: this.config.maxSpoolBytes ?? DEFAULT_MAX_SPOOL_BYTES,
      now: this.now,
      getStatus: () => this.getCoordinatorShellStatus(),
      getLastError: () => this.lastError,
      isStopped: () => this.isCoordinatorHalted(),
      onAck: async (ack) => {
        if (this.isCoordinatorHalted()) return;
        this.lastSeenAtIso = ack.recordedAt;
        if (!this.coordinatorStore.isClosed()) {
          const meta = this.coordinatorStore.getInstallationMetadata();
          if (meta) {
            this.coordinatorStore.upsertInstallationMetadata({
              ...meta,
              installationId: ack.installationId,
              generation: ack.generation,
            });
          }
        }
        this.emitStateChanged();
      },
      onError: (err) => {
        this.recordSharedError({
          timestamp: new Date(this.now()).toISOString(),
          error: err,
        });
        this.ctx.onError(err);
      },
    });

    this.coordinatorCommandPoller = new CommandInboxPoller({
      baseUrl: this.baseUrl,
      clientVersion: this.clientVersion,
      fetchImpl: this.config.fetchImpl,
      client: this.coordinatorClient,
      getActiveToken: async () => {
        try {
          if (typeof this.sharedTokenProvider.peekStoredAccessToken === "function") {
            return await this.sharedTokenProvider.peekStoredAccessToken();
          }
          return await this.sharedTokenProvider.getAccessToken();
        } catch {
          return null;
        }
      },
      policySync: this.coordinatorPolicySync,
      executeWipe: (params) => this.executeSharedWipe(params),
      onPauseCapture: async (reason) => {
        if (this.isCoordinatorHalted()) return;
        this.capturePaused = true;
        this.capturePauseReason = reason === "capture_disabled" ? "capture_disabled" : "stop";
        this.coordinatorStatus = "paused";
        this.emitStateChanged();
      },
      onConfigChanged: async (policy) => {
        if (this.isCoordinatorHalted()) return;
        if (policy) {
          const etag = !this.coordinatorStore.isClosed()
            ? (this.coordinatorStore.getPolicyCache()?.etag ?? null)
            : null;
          await this.applySharedPolicy(policy, etag);
        }
      },
      errorHandler: this.coordinatorErrorHandler,
      pollIntervalMs: this.config.commandPollIntervalMs ?? DEFAULT_COMMAND_POLL_INTERVAL_MS,
      isStopped: () => this.isCoordinatorHalted(),
      onError: (err) => {
        this.recordSharedError({
          timestamp: new Date(this.now()).toISOString(),
          error: err,
        });
        this.ctx.onError(err);
      },
    });
  }

  private getCoordinatorShellStatus(): ConnectorShellStatus {
    if (this.takeoverDisplaced) return "takeover_displaced";
    if (this.coordinatorUpdateGate.isIngestionPaused()) return "update_required";
    if (this.authPaused || this.authState === "requires_reconnect") return "requires_reconnect";
    if (this.authState !== "authenticated" || this.sharedWiped) return "disconnected";
    if (this.capturePaused || this.localPaused) return "paused";
    return this.coordinatorStatus;
  }

  private computeSharedQueueMetrics(): SpoolMetrics {
    const nowMs = this.now();
    let count = 0;
    let totalBytes = 0;
    let oldestEnqueuedAtMs: number | null = null;
    let queueAgeSec = 0;
    let queueOverflow = false;
    let unrecoverableGap = false;
    let quarantinedCount = 0;
    let evictedExpiredCount = 0;
    let evictedOverflowCount = 0;
    let uploadedEventsCount = 0;
    let failedBatchesCount = 0;

    for (const entry of this.sources.values()) {
      if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) {
        continue;
      }
      try {
        const m = entry.store.getSpoolMetrics(nowMs);
        count += m.count;
        totalBytes += m.totalBytes;
        if (
          m.oldestEnqueuedAtMs !== null &&
          (oldestEnqueuedAtMs === null || m.oldestEnqueuedAtMs < oldestEnqueuedAtMs)
        ) {
          oldestEnqueuedAtMs = m.oldestEnqueuedAtMs;
        }
        if (m.queueAgeSec > queueAgeSec) {
          queueAgeSec = m.queueAgeSec;
        }
        queueOverflow = queueOverflow || m.queueOverflow;
        unrecoverableGap = unrecoverableGap || m.unrecoverableGap;
        quarantinedCount += m.quarantinedCount;
        evictedExpiredCount += m.evictedExpiredCount;
        evictedOverflowCount += m.evictedOverflowCount;
        uploadedEventsCount += m.uploadedEventsCount;
        failedBatchesCount += m.failedBatchesCount;
      } catch {
        // Ignore concurrently closing store.
      }
    }

    return {
      count,
      totalBytes,
      oldestEnqueuedAtMs,
      queueAgeSec,
      queueOverflow,
      unrecoverableGap,
      quarantinedCount,
      evictedExpiredCount,
      evictedOverflowCount,
      uploadedEventsCount,
      failedBatchesCount,
    };
  }

  private createAggregatedHeartbeatStoreFacade(): EncryptedConnectorStore {
    const facade = {
      isClosed: () => this.isCoordinatorHalted() || this.coordinatorStore.isClosed(),
      evictSpool: (opts?: SpoolBoundsOptions): SpoolEvictionResult => {
        let expiredEvicted = 0;
        let overflowEvicted = 0;
        let evictedBytes = 0;
        for (const entry of this.sources.values()) {
          if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) continue;
          try {
            const res = entry.store.evictSpool(opts);
            expiredEvicted += res.expiredEvicted;
            overflowEvicted += res.overflowEvicted;
            evictedBytes += res.evictedBytes;
          } catch {
            // Ignore closed store.
          }
        }
        return { expiredEvicted, overflowEvicted, evictedBytes };
      },
      getSpoolMetrics: (): SpoolMetrics => this.computeSharedQueueMetrics(),
      markSpoolTelemetryReported: (reportedAtMs?: number): void => {
        for (const entry of this.sources.values()) {
          if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) continue;
          try {
            entry.store.markSpoolTelemetryReported(reportedAtMs);
          } catch {
            // Ignore closed store.
          }
        }
      },
    };
    return facade as unknown as EncryptedConnectorStore;
  }

  private updateAllSharedMetadataAuthState(authState: AuthState): void {
    if (!this.coordinatorStore.isClosed()) {
      try {
        const meta = this.coordinatorStore.getInstallationMetadata();
        if (meta) {
          this.coordinatorStore.upsertInstallationMetadata({ ...meta, authState });
        }
      } catch {
        // Best-effort.
      }
    }
    for (const entry of this.sources.values()) {
      if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) continue;
      try {
        const meta = entry.store.getInstallationMetadata();
        if (meta) {
          entry.store.upsertInstallationMetadata({ ...meta, authState });
        }
      } catch {
        // Best-effort.
      }
    }
  }

  private async applySharedPolicy(
    policy: InstallationPolicyResponse,
    etag: string | null,
  ): Promise<void> {
    this.lastPolicySyncAtIso = new Date(this.now()).toISOString();

    if (!policy.captureEnabled) {
      this.capturePaused = true;
      this.capturePauseReason = "capture_disabled";
      this.coordinatorStatus = "paused";
    } else if (this.capturePaused && this.capturePauseReason === "capture_disabled") {
      this.capturePaused = false;
      this.capturePauseReason = null;
      if (!this.authPaused && !this.coordinatorUpdateGate.isIngestionPaused() && !this.localPaused) {
        this.coordinatorStatus = "connected";
      }
    }

    if (!this.coordinatorStore.isClosed()) {
      const meta = this.coordinatorStore.getInstallationMetadata();
      if (meta) {
        this.coordinatorStore.upsertInstallationMetadata({
          ...meta,
          installationId: policy.installationId,
          generation: policy.generation,
        });
      }
    }

    // Broadcast policy to all shared source stores and purge newly excluded chats (T09).
    for (const entry of this.sources.values()) {
      if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) continue;
      try {
        entry.store.setPolicyCache(etag, policy);
        const meta = entry.store.getInstallationMetadata();
        if (meta) {
          entry.store.upsertInstallationMetadata({
            ...meta,
            installationId: policy.installationId,
            generation: policy.generation,
          });
        }
        if (policy.excludedConversationIds.length > 0) {
          purgeExcludedConversationsFromSpool(entry.store, policy.excludedConversationIds);
        }
      } catch {
        // Best-effort broadcast per source.
      }
    }

    this.emitStateChanged();
  }

  private recordSharedError(entry: RecentErrorRecord): void {
    const code = sanitizeErrorCode(entry.error);
    this.lastError = code;
    this.recentErrors.push(entry);
    if (this.recentErrors.length > 50) {
      this.recentErrors.splice(0, this.recentErrors.length - 50);
    }
    this.emitStateChanged();
  }

  private recordSharedReceipts(receipts: readonly SanitizedReceiptSummary[]): void {
    if (receipts.length === 0) return;
    this.recentReceipts.push(...receipts);
    if (this.recentReceipts.length > 50) {
      this.recentReceipts.splice(0, this.recentReceipts.length - 50);
    }
  }

  private async executeSharedWipe(params: {
    reason: string;
    takeover: boolean;
    captureToken?: boolean;
  }): Promise<{ wiped: boolean; capturedToken: string | null }> {
    if (this.sharedWipePromise) {
      return await this.sharedWipePromise;
    }

    this.sharedWiping = true;
    this.coordinatorAbortController.abort();
    this.coordinatorPolicySync.stop();
    this.coordinatorHeartbeatLoop.stop();
    this.coordinatorCommandPoller.stop();

    for (const entry of this.sources.values()) {
      if (entry.mode === "shared") {
        entry.drainer.stop();
      }
    }

    this.sharedTokenProvider.abortPendingRefresh?.();

    const task = (async () => {
      await Promise.resolve();
      let capturedToken: string | null = null;
      const shouldCapture =
        params.captureToken ??
        (params.reason === "purge" ||
          params.reason === "disconnect" ||
          params.reason === "takeover");
      if (shouldCapture) {
        try {
          if (typeof this.sharedTokenProvider.peekStoredAccessToken === "function") {
            capturedToken = await this.sharedTokenProvider.peekStoredAccessToken();
          } else {
            capturedToken = await this.sharedTokenProvider.getAccessToken();
          }
        } catch {
          capturedToken = null;
        }
      }

      await this.sharedTokenProvider.clearCredentials().catch(() => {});

      for (const entry of this.sources.values()) {
        if (entry.mode !== "shared" || entry.wiped) continue;
        entry.wiped = true;
        entry.status = params.takeover ? "takeover_displaced" : "disconnected";
        await entry.store.wipeLocalState().catch(() => {});
      }

      if (!this.coordinatorStore.isClosed()) {
        await this.coordinatorStore.wipeLocalState().catch(() => {});
      }

      this.sharedWiped = true;
      this.sharedWiping = false;
      this.takeoverDisplaced = params.takeover;
      this.authPaused = false;
      this.capturePaused = false;
      this.capturePauseReason = null;
      this.authState = params.takeover
        ? "takeover_displaced"
        : params.reason === "installation_revoked" ||
            params.reason === "tenant_deleted" ||
            params.reason === "device_revoked"
          ? "revoked"
          : "signed_out";
      this.coordinatorStatus = params.takeover ? "takeover_displaced" : "disconnected";
      this.lastError = params.takeover
        ? "Active on another computer"
        : params.reason === "user_unlink"
          ? null
          : sanitizeErrorCode(params.reason);

      await this.config.onWiped?.({
        reason: params.reason,
        takeover: params.takeover,
      });
      this.emitStateChanged();
      return { wiped: true, capturedToken };
    })();

    this.sharedWipePromise = task;
    return await task;
  }

  private async openSourceEntry(
    source: OutgoingSourceRegistration,
  ): Promise<ManagedSourceEntry> {
    const dbPath = this.getSourceDbPath(source.id);
    fs.mkdirSync(path.dirname(dbPath), { recursive: true, mode: 0o700 });
    const sourceSecretStore = this.createSourceSecretStore(source.id);
    const store = await EncryptedConnectorStore.open({
      dbPath,
      secretStore: sourceSecretStore,
      now: this.now,
    });

    const sourceToken = this.config.sourceTokens?.[source.id]?.trim();
    const persistedExcludedIds = loadPersistedLocallyExcludedIds(store);
    if (sourceToken) {
      const innerProvider = this.config.tokenProviderFactory
        ? this.config.tokenProviderFactory({
            sourceId: source.id,
            secretStore: sourceSecretStore,
            clientId: this.oauthClientId,
            deviceKey: `${this.deviceKey}-${sanitizeSourcePathSegment(source.id)}`,
            authBaseUrl: this.authBaseUrl,
            baseUrl: this.baseUrl,
          })
        : new PersonalTokenProvider({
            token: sourceToken,
            secretStore: sourceSecretStore,
            requireMneviePrefix: false,
          });

      const scopedTokenProvider = new ScopedSourceTokenProvider({
        sharedProvider: innerProvider,
        clearSharedOnWipe: true,
        allowAbortPendingRefresh: true,
      });

      const existingMeta = store.getInstallationMetadata();
      if (!existingMeta) {
        store.upsertInstallationMetadata({
          installationId: null,
          generation: 1,
          deviceKey: `${this.deviceKey}-${sanitizeSourcePathSegment(source.id)}`,
          clientId: this.oauthClientId,
          authState: "authenticated",
        });
      }

      const entryRef: DedicatedSourceEntry = {
        mode: "dedicated",
        source,
        dbPath,
        secretStore: sourceSecretStore,
        store,
        tokenProvider: scopedTokenProvider,
        runtime: undefined as unknown as ConnectorLifecycleRuntime,
        locallyExcludedIds: persistedExcludedIds,
        ingestChain: Promise.resolve(),
        wiped: false,
        lastError: null,
        lastPolicySyncAtIso: null,
        lastSeenAtIso: null,
      };
      const runtime = new ConnectorLifecycleRuntime({
        appId: `${this.ctx.connectorId}:${source.id}`,
        clientVersion: this.clientVersion,
        baseUrl: this.baseUrl,
        store,
        tokenProvider: scopedTokenProvider,
        updater: this.ctx.updater,
        fetchImpl: this.config.fetchImpl,
        now: this.now,
        random: this.config.random,
        policyPollIntervalMs: this.config.policyPollIntervalMs,
        drainIntervalMs: this.config.drainIntervalMs,
        heartbeatIntervalMs: this.config.heartbeatIntervalMs,
        commandPollIntervalMs: this.config.commandPollIntervalMs,
        maxSpoolAgeMs: this.config.maxSpoolAgeMs,
        maxSpoolBytes: this.config.maxSpoolBytes,
        baseBackoffMs: this.config.baseBackoffMs,
        maxBackoffMs: this.config.maxBackoffMs,
        jitterRatio: this.config.jitterRatio,
        onConfigChanged: async (policy) => {
          entryRef.lastPolicySyncAtIso = new Date(this.now()).toISOString();
          if (policy && policy.excludedConversationIds.length > 0 && !entryRef.store.isClosed()) {
            purgeExcludedConversationsFromSpool(entryRef.store, policy.excludedConversationIds);
          }
          this.emitStateChanged();
        },
        onRequiresReconnect: async ({ errorCode, reason }) => {
          entryRef.lastError = errorCode;
          await this.config.onRequiresReconnect?.({ errorCode, reason, sourceId: source.id });
          this.emitStateChanged();
        },
        onWiped: async ({ reason, takeover }) => {
          entryRef.wiped = true;
          entryRef.lastError = takeover
            ? "Active on another computer"
            : reason === "user_unlink"
              ? null
              : sanitizeErrorCode(reason);
          await this.config.onWiped?.({ reason, takeover, sourceId: source.id });
          this.emitStateChanged();
        },
        onError: (err) => {
          entryRef.lastError = sanitizeErrorCode(err);
          this.ctx.onError(err);
          this.emitStateChanged();
        },
      });

      const originalSetPolicyCache = store.setPolicyCache.bind(store);
      store.setPolicyCache = (etag, policy) => {
        originalSetPolicyCache(etag, policy);
        if (!entryRef.wiped && !this.stopped && !store.isClosed()) {
          entryRef.lastPolicySyncAtIso = new Date(this.now()).toISOString();
          if (policy.excludedConversationIds.length > 0) {
            purgeExcludedConversationsFromSpool(store, policy.excludedConversationIds);
          }
          this.emitStateChanged();
        }
      };

      entryRef.runtime = runtime;
      return entryRef;
    }

    // Shared-token source entry: isolated store + isolated ScopedSecretStore + dedicated SpoolDrainer,
    // coordinated by the single shared PolicySyncManager, StatusHeartbeatLoop, and CommandInboxPoller.
    const existingMeta = store.getInstallationMetadata();
    const coordPolicy = !this.coordinatorStore.isClosed()
      ? this.coordinatorStore.getPolicyCache()
      : null;
    const coordMeta = !this.coordinatorStore.isClosed()
      ? this.coordinatorStore.getInstallationMetadata()
      : null;

    if (!existingMeta) {
      store.upsertInstallationMetadata({
        installationId: coordPolicy?.policy.installationId ?? coordMeta?.installationId ?? null,
        generation: coordPolicy?.policy.generation ?? coordMeta?.generation ?? 1,
        deviceKey: this.deviceKey,
        clientId: this.oauthClientId,
        authState: this.authState,
      });
    }
    if (coordPolicy) {
      store.setPolicyCache(coordPolicy.etag, coordPolicy.policy);
    }

    const sharedEntryRef: SharedSourceEntry = {
      mode: "shared",
      source,
      dbPath,
      secretStore: sourceSecretStore,
      store,
      drainer: undefined as unknown as SpoolDrainer,
      locallyExcludedIds: persistedExcludedIds,
      ingestChain: Promise.resolve(),
      wiped: false,
      status: this.authState === "authenticated" ? "connected" : "disconnected",
    };
    sharedEntryRef.drainer = this.createSharedDrainer(sharedEntryRef);
    return sharedEntryRef;
  }

  private createSharedDrainer(sharedEntryRef: SharedSourceEntry): SpoolDrainer {
    return new SpoolDrainer({
      store: sharedEntryRef.store,
      client: this.coordinatorClient,
      updateGate: this.coordinatorUpdateGate,
      errorHandler: this.coordinatorErrorHandler,
      baseBackoffMs: this.config.baseBackoffMs ?? DEFAULT_BASE_BACKOFF_MS,
      maxBackoffMs: this.config.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS,
      jitterRatio: this.config.jitterRatio ?? DEFAULT_JITTER_RATIO,
      drainIntervalMs: this.config.drainIntervalMs ?? DEFAULT_DRAIN_INTERVAL_MS,
      maxSpoolAgeMs: this.config.maxSpoolAgeMs ?? DEFAULT_MAX_SPOOL_AGE_MS,
      maxSpoolBytes: this.config.maxSpoolBytes ?? DEFAULT_MAX_SPOOL_BYTES,
      random: this.config.random,
      now: this.now,
      isStopped: () =>
        this.isCoordinatorHalted() || sharedEntryRef.wiped || sharedEntryRef.store.isClosed(),
      isPaused: () =>
        this.authPaused ||
        this.localPaused ||
        this.authState !== "authenticated" ||
        this.coordinatorUpdateGate.isIngestionPaused(),
      onStatusHint: async (status, errorCode) => {
        if (this.isCoordinatorHalted() || sharedEntryRef.wiped) return;
        sharedEntryRef.status = status;
        if (errorCode) {
          this.lastError = sanitizeErrorCode(errorCode);
        } else if (status === "connected" && !this.capturePaused && !this.localPaused) {
          this.coordinatorStatus = "connected";
          this.lastError = null;
        }
        this.emitStateChanged();
      },
      onReceipts: async (receipts) => {
        if (this.isCoordinatorHalted() || sharedEntryRef.wiped) return;
        this.recordSharedReceipts(receipts);
        this.lastSeenAtIso = new Date(this.now()).toISOString();
        this.emitStateChanged();
      },
      onError: (err) => {
        this.recordSharedError({
          timestamp: new Date(this.now()).toISOString(),
          error: err,
        });
        this.ctx.onError(err);
      },
    });
  }

  private rebuildSharedSourceDrainers(): void {
    for (const entry of this.sources.values()) {
      if (entry.mode !== "shared" || entry.wiped || entry.store.isClosed()) {
        continue;
      }
      entry.drainer.stop();
      entry.drainer = this.createSharedDrainer(entry);
    }
  }

  private closeSourceEntry(entry: ManagedSourceEntry): void {
    if (entry.mode === "dedicated") {
      entry.runtime.stop();
    } else {
      entry.drainer.stop();
    }
    if (!entry.store.isClosed()) {
      entry.store.close();
    }
  }

  async registerSource(source: OutgoingSourceRegistration): Promise<void> {
    if (this.stopped) return;
    this.unlinkedSources.delete(source.id);
    this.registeredSourceSpecs.set(source.id, source);

    while (this.pendingSourceRegistrations.has(source.id)) {
      await this.pendingSourceRegistrations.get(source.id)?.catch(() => {});
      if (this.stopped) return;
    }

    const existing = this.sources.get(source.id);
    if (existing && !existing.wiped && !existing.store.isClosed()) {
      existing.source = source;
      this.emitStateChanged();
      return;
    }

    if (this.sharedWiped && !this.config.sourceTokens?.[source.id]) {
      return;
    }

    const registrationTask = (async () => {
      if (this.stopped || this.unlinkedSources.has(source.id)) {
        return;
      }
      const entry = await this.openSourceEntry(source);
      if (
        this.stopped ||
        this.unlinkedSources.has(source.id) ||
        (this.sharedWiped && entry.mode === "shared")
      ) {
        this.closeSourceEntry(entry);
        return;
      }

      this.sources.set(source.id, entry);

      if (this.started && !this.stopped) {
        if (entry.mode === "dedicated") {
          await entry.runtime.start();
          if (this.stopped) {
            this.closeSourceEntry(entry);
            this.sources.delete(source.id);
            return;
          }
        } else if (this.authState === "authenticated" && !this.isCoordinatorHalted()) {
          entry.drainer.start();
        }
      }
      this.emitStateChanged();
    })();

    this.pendingSourceRegistrations.set(source.id, registrationTask);
    try {
      await registrationTask;
    } finally {
      if (this.pendingSourceRegistrations.get(source.id) === registrationTask) {
        this.pendingSourceRegistrations.delete(source.id);
      }
    }
  }

  async start(): Promise<void> {
    if (this.stopped || this.started) {
      return;
    }
    this.started = true;

    const tokenStatus = await this.sharedTokenProvider.getStatus();
    if (tokenStatus === "authenticated" && !this.sharedWiped) {
      await this.startSharedCoordinatorLoops();
    }

    for (const entry of this.sources.values()) {
      if (entry.wiped || entry.store.isClosed()) continue;
      if (entry.mode === "dedicated") {
        await entry.runtime.start();
      } else if (this.authState === "authenticated" && !this.isCoordinatorHalted()) {
        entry.drainer.start();
      }
    }

    this.emitStateChanged();
  }

  private async startSharedCoordinatorLoops(): Promise<void> {
    if (this.isCoordinatorHalted()) {
      return;
    }
    this.authState = "authenticated";
    this.authPaused = false;
    this.coordinatorStatus = this.localPaused || this.capturePaused ? "paused" : "connected";
    this.updateAllSharedMetadataAuthState("authenticated");

    try {
      await this.coordinatorPolicySync.syncNow();
    } catch (err) {
      this.recordSharedError({
        timestamp: new Date(this.now()).toISOString(),
        error: err,
      });
      this.ctx.onError(err);
    }

    if (!this.isCoordinatorHalted()) {
      this.coordinatorPolicySync.start();
      this.coordinatorHeartbeatLoop.start();
      this.coordinatorCommandPoller.start();
      for (const entry of this.sources.values()) {
        if (entry.mode === "shared" && !entry.wiped && !entry.store.isClosed()) {
          entry.status = this.coordinatorStatus === "paused" ? "paused" : "connected";
          entry.drainer.start();
        }
      }
    }
  }

  private stopSharedCoordinatorLoops(): void {
    this.coordinatorPolicySync.stop();
    this.coordinatorHeartbeatLoop.stop();
    this.coordinatorCommandPoller.stop();
    for (const entry of this.sources.values()) {
      if (entry.mode === "shared") {
        entry.drainer.stop();
      }
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      await Promise.allSettled([...this.pendingSourceRegistrations.values()]);
      return;
    }
    this.stopped = true;
    this.started = false;
    this.coordinatorAbortController.abort();
    this.stopSharedCoordinatorLoops();
    this.sharedTokenProvider.abortPendingRefresh?.();

    await Promise.allSettled([
      ...this.pendingSourceRegistrations.values(),
      ...Array.from(this.sources.values(), (entry) => entry.ingestChain),
    ]);

    for (const entry of this.sources.values()) {
      this.closeSourceEntry(entry);
    }

    if (!this.coordinatorStore.isClosed()) {
      this.coordinatorStore.close();
    }

    this.stateListeners.clear();
  }

  async ingest(
    sourceId: string,
    events: readonly NormalizedIncomingEvent[],
  ): Promise<void> {
    if (this.stopped || events.length === 0) {
      return;
    }
    if (this.unlinkedSources.has(sourceId)) {
      return;
    }

    if (!this.sources.has(sourceId)) {
      if (this.sharedWiped && !this.config.sourceTokens?.[sourceId]) {
        return;
      }
      await this.registerSource({
        id: sourceId,
        displayName: sourceId,
        kind: sourceId,
      });
    }

    const entry = this.sources.get(sourceId);
    if (!entry || entry.wiped || entry.store.isClosed()) {
      return;
    }

    const task = async (): Promise<void> => {
      if (this.stopped || entry.wiped || entry.store.isClosed()) {
        return;
      }
      await this.processSourceIngestBatch(entry, events);
    };

    const next = entry.ingestChain.then(task, task);
    entry.ingestChain = next.catch(() => {});
    await next;
  }

  private async processSourceIngestBatch(
    entry: ManagedSourceEntry,
    items: readonly NormalizedIncomingEvent[],
  ): Promise<void> {
    if (this.stopped || entry.wiped || entry.store.isClosed()) {
      return;
    }

    const getCachedPolicy = (): InstallationPolicyResponse | null =>
      entry.mode === "dedicated"
        ? entry.runtime.policySync.getCachedPolicy()
        : (entry.store.getPolicyCache()?.policy ??
          (!this.coordinatorStore.isClosed()
            ? (this.coordinatorStore.getPolicyCache()?.policy ?? null)
            : null));

    const isSourceHalted = (): boolean =>
      this.stopped ||
      entry.wiped ||
      entry.store.isClosed() ||
      (entry.mode === "dedicated" ? entry.runtime.isWiped() : this.isCoordinatorHalted());

    const shouldAllowUploads = (): boolean => {
      if (isSourceHalted()) return false;
      if (entry.mode === "dedicated") {
        return (
          !entry.runtime.isAuthPaused() &&
          !entry.runtime.isCapturePaused() &&
          !entry.runtime.updateGate.isIngestionPaused()
        );
      }
      return (
        this.authState === "authenticated" &&
        !this.authPaused &&
        !this.capturePaused &&
        !this.localPaused &&
        !this.coordinatorUpdateGate.isIngestionPaused()
      );
    };

    const client =
      entry.mode === "dedicated" ? entry.runtime.client : this.coordinatorClient;
    const errorHandler =
      entry.mode === "dedicated" ? entry.runtime.errorHandler : this.coordinatorErrorHandler;

    const maxSpoolAgeMs = this.config.maxSpoolAgeMs ?? DEFAULT_MAX_SPOOL_AGE_MS;
    const maxSpoolBytes = this.config.maxSpoolBytes ?? DEFAULT_MAX_SPOOL_BYTES;
    const bounds: SpoolBoundsOptions = {
      maxAgeMs: maxSpoolAgeMs,
      maxBytes: maxSpoolBytes,
      nowMs: this.now(),
    };

    for (const item of items) {
      if (isSourceHalted()) {
        return;
      }

      const rawEvent = item.event;
      const convId = "conversation" in rawEvent ? rawEvent.conversation.externalId : null;

      // T09: Handle exclusion declarations immediately and purge any previously spooled events.
      if (rawEvent.kind === "conversation.upserted" && rawEvent.excluded === true) {
        entry.locallyExcludedIds.add(rawEvent.conversation.externalId);
        persistLocallyExcludedIds(entry.store, entry.locallyExcludedIds);
        purgeExcludedConversationsFromSpool(entry.store, [rawEvent.conversation.externalId]);
      } else if (rawEvent.kind === "conversation.upserted" && rawEvent.excluded === false) {
        if (entry.locallyExcludedIds.delete(rawEvent.conversation.externalId)) {
          persistLocallyExcludedIds(entry.store, entry.locallyExcludedIds);
        }
      }

      const isLocallyExcluded = Boolean(convId && entry.locallyExcludedIds.has(convId));
      if (isLocallyExcluded && rawEvent.kind !== "conversation.upserted") {
        // Locally excluded chat: drop messages/reactions without calling readBytes().
        continue;
      }

      // Check cached policy BEFORE resolving attachments so unopted/excluded/dropped
      // events never trigger LocalAttachmentHandle.readBytes() (D15).
      const cachedPolicy = getCachedPolicy();
      let preFilteredEvent: IngestEvent = rawEvent;
      if (cachedPolicy) {
        const decision = filterEventForPolicy(rawEvent, cachedPolicy);
        if (decision.action === "drop") {
          continue;
        }
        preFilteredEvent = decision.event;
      } else if (
        preFilteredEvent.kind === "conversation.upserted" &&
        (preFilteredEvent.excluded === true ||
          (isLocallyExcluded && preFilteredEvent.excluded !== false))
      ) {
        preFilteredEvent = scrubConversationUpsertedTombstone(preFilteredEvent);
      }

      if (
        preFilteredEvent.kind === "conversation.upserted" &&
        (preFilteredEvent.excluded === true ||
          (isLocallyExcluded && preFilteredEvent.excluded !== false))
      ) {
        preFilteredEvent = scrubConversationUpsertedTombstone(preFilteredEvent);
      }

      // If signed out or uploads disallowed, spool with sanitized placeholders and zero readBytes().
      let eventToSpool: IngestEvent;
      if (
        (preFilteredEvent.kind === "message.created" ||
          preFilteredEvent.kind === "message.edited") &&
        preFilteredEvent.message.attachments &&
        preFilteredEvent.message.attachments.length > 0
      ) {
        if (!shouldAllowUploads()) {
          eventToSpool = sanitizeEventAttachmentsToPlaceholders(preFilteredEvent);
        } else {
          const resolved = await resolveIncomingEventAttachments(
            [{ ...item, event: preFilteredEvent }],
            {
              getCachedPolicy,
              shouldAllowUploads,
              isRuntimeHalted: isSourceHalted,
              client,
              handleApiError: (err) => errorHandler.handleError(err),
              onAttachmentError: (code) => {
                if (isSourceHalted()) return;
                if (entry.mode === "dedicated") {
                  entry.lastError = code;
                } else {
                  this.lastError = code;
                }
                this.ctx.onError(Object.assign(new Error(code), { code }));
              },
              fetchImpl: this.config.fetchImpl,
              now: this.now,
            },
          );
          if (resolved.aborted || isSourceHalted()) {
            return;
          }
          eventToSpool = resolved.events[0] ?? sanitizeEventAttachmentsToPlaceholders(preFilteredEvent);
        }
      } else {
        eventToSpool = preFilteredEvent;
      }

      if (isSourceHalted()) {
        return;
      }

      if (entry.mode === "dedicated") {
        entry.runtime.enqueueEvent(eventToSpool, bounds);
      } else {
        entry.store.enqueueSpoolEventBounded(
          {
            sourceEventId: eventToSpool.sourceEventId,
            kind: eventToSpool.kind,
            payloadJson: JSON.stringify(eventToSpool),
            enqueuedAtMs: this.now(),
          },
          bounds,
        );
      }
    }

    this.emitStateChanged();
  }

  getSnapshot(): ConnectorSnapshot {
    const sharedMetrics = this.computeSharedQueueMetrics();
    let totalQueued = sharedMetrics.count;
    let maxQueueAgeSec = sharedMetrics.queueAgeSec;
    let effectiveLastSeen = this.lastSeenAtIso;
    let effectiveLastPolicySync = this.lastPolicySyncAtIso;

    const coordMeta =
      !this.sharedWiped && !this.coordinatorStore.isClosed()
        ? this.coordinatorStore.getInstallationMetadata()
        : null;
    const coordPolicy =
      !this.sharedWiped && !this.coordinatorStore.isClosed()
        ? this.coordinatorStore.getPolicyCache()?.policy
        : null;

    const sourceSummaries: MnevieSourceUiSummary[] = [];

    for (const entry of this.sources.values()) {
      if (entry.mode === "shared") {
        let queued = 0;
        let age = 0;
        let instId = coordMeta?.installationId ?? coordPolicy?.installationId ?? null;
        let gen = coordMeta?.generation ?? coordPolicy?.generation ?? 1;

        if (!entry.wiped && !entry.store.isClosed()) {
          try {
            const m = entry.store.getSpoolMetrics(this.now());
            queued = m.count;
            age = m.queueAgeSec;
            const meta = entry.store.getInstallationMetadata();
            if (meta?.installationId) instId = meta.installationId;
            if (meta?.generation) gen = meta.generation;
          } catch {
            // Ignore closed store.
          }
        }

        const effectiveSourceStatus: ConnectorStatus = entry.wiped
          ? this.takeoverDisplaced
            ? "takeover_displaced"
            : "disconnected"
          : this.getAggregateSharedStatus();

        sourceSummaries.push({
          id: entry.source.id,
          displayName: entry.source.displayName,
          kind: entry.source.kind,
          mode: "shared",
          status: effectiveSourceStatus,
          installationId: instId,
          generation: gen,
          queuedEvents: queued,
          queueAgeSec: age,
        });
      } else {
        let queued = 0;
        let age = 0;
        let instId: string | null = null;
        let gen = 1;
        if (!entry.wiped && !entry.store.isClosed()) {
          try {
            const m = entry.store.getSpoolMetrics(this.now());
            queued = m.count;
            age = m.queueAgeSec;
            const meta = entry.store.getInstallationMetadata();
            const pol = entry.store.getPolicyCache()?.policy;
            instId = meta?.installationId ?? pol?.installationId ?? null;
            gen = meta?.generation ?? pol?.generation ?? 1;
          } catch {
            // Ignore closed store.
          }
        }
        totalQueued += queued;
        if (age > maxQueueAgeSec) {
          maxQueueAgeSec = age;
        }
        if (entry.lastSeenAtIso && (!effectiveLastSeen || entry.lastSeenAtIso > effectiveLastSeen)) {
          effectiveLastSeen = entry.lastSeenAtIso;
        }
        if (
          entry.lastPolicySyncAtIso &&
          (!effectiveLastPolicySync || entry.lastPolicySyncAtIso > effectiveLastPolicySync)
        ) {
          effectiveLastPolicySync = entry.lastPolicySyncAtIso;
        }
        sourceSummaries.push({
          id: entry.source.id,
          displayName: entry.source.displayName,
          kind: entry.source.kind,
          mode: "dedicated",
          status: entry.wiped ? "disconnected" : entry.runtime.getStatus(),
          installationId: instId,
          generation: gen,
          queuedEvents: queued,
          queueAgeSec: age,
        });
      }
    }

    const overallStatus = this.getOverallStatus(sourceSummaries);
    const updateMinVersion =
      this.coordinatorUpdateGate.getState().requiredMinClientVersion ?? null;

    return buildMnevieConnectorSnapshot({
      status: overallStatus,
      authState: this.authState,
      installationId: coordMeta?.installationId ?? coordPolicy?.installationId ?? null,
      generation: coordMeta?.generation ?? coordPolicy?.generation ?? 1,
      queuedEvents: totalQueued,
      queueAgeSec: maxQueueAgeSec,
      lastSeenAtIso: effectiveLastSeen,
      lastPolicySyncAtIso: effectiveLastPolicySync,
      lastError: this.lastError,
      wiped: this.sharedWiped,
      takeoverDisplaced: this.takeoverDisplaced,
      updateRequiredMinVersion: updateMinVersion,
      capturePaused: this.capturePaused,
      localPaused: this.localPaused,
      baseUrl: this.baseUrl,
      authBaseUrl: this.authBaseUrl,
      oauthClientId: this.oauthClientId,
      sources: sourceSummaries,
    });
  }

  private getAggregateSharedStatus(): ConnectorStatus {
    if (this.takeoverDisplaced) return "takeover_displaced";
    if (this.coordinatorUpdateGate.isIngestionPaused()) return "update_required";
    if (this.authPaused || this.authState === "requires_reconnect") return "requires_reconnect";
    if (this.sharedWiped || this.authState !== "authenticated") return "disconnected";
    if (this.capturePaused || this.localPaused) return "paused";
    return this.coordinatorStatus;
  }

  private getOverallStatus(sourceSummaries: readonly MnevieSourceUiSummary[]): ConnectorStatus {
    const sharedStatus = this.getAggregateSharedStatus();
    if (
      sharedStatus === "update_required" ||
      sharedStatus === "takeover_displaced" ||
      sharedStatus === "requires_reconnect"
    ) {
      return sharedStatus;
    }
    if (this.authState === "authenticated") {
      return sharedStatus;
    }
    const hasConnectedDedicated = sourceSummaries.some(
      (s) => s.mode === "dedicated" && s.status === "connected",
    );
    if (hasConnectedDedicated) {
      return "connected";
    }
    return sharedStatus;
  }

  onStateChanged(listener: (snapshot: ConnectorSnapshot) => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  private emitStateChanged(): void {
    if (this.stopped || this.stateListeners.size === 0) return;
    const snapshot = this.getSnapshot();
    for (const listener of this.stateListeners) {
      try {
        listener(snapshot);
      } catch {
        // Isolate listener failures.
      }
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
        errorMessage: "Mnevie outgoing connector is stopped.",
      };
    }

    try {
      switch (actionId) {
        case "sign_in":
          return await this.handleSignIn(payload);
        case "sign_out":
          return await this.handleSignOut();
        case "takeover":
          return await this.handleTakeover();
        case "refresh_policy":
          return await this.handleRefreshPolicy();
        case "drain_now":
          return await this.handleDrainNow(payload);
        case "unlink_source":
          return await this.handleUnlinkSource(payload);
        case "set_endpoint":
          return await this.handleSetEndpoint(payload);
        default:
          return {
            ok: false,
            errorCode: "unknown_action",
            errorMessage: `Unknown action "${actionId}".`,
          };
      }
    } catch (err) {
      const errorCode = sanitizeErrorCode(err);
      this.lastError = errorCode;
      this.emitStateChanged();
      return {
        ok: false,
        errorCode,
        errorMessage: err instanceof Error ? err.message : String(err),
      };
    }
  }

  private async handleSignIn(
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    if (this.sharedWiped || this.takeoverDisplaced || this.coordinatorStore.isClosed()) {
      return await this.handleTakeover(payload);
    }

    const tokenOverride =
      typeof payload?.["personalToken"] === "string" && payload["personalToken"].trim()
        ? payload["personalToken"].trim()
        : undefined;
    if (tokenOverride && this.sharedTokenProvider instanceof PersonalTokenProvider) {
      await this.sharedTokenProvider.setToken(tokenOverride);
    }

    if (this.sharedTokenProvider instanceof OAuthPkceTokenProvider) {
      await this.sharedTokenProvider.signIn();
    } else {
      const tokenStatus = await this.sharedTokenProvider.getStatus();
      if (tokenStatus !== "authenticated") {
        this.authState = "signed_out";
        this.emitStateChanged();
        return {
          ok: false,
          errorCode:
            this.sharedTokenProvider.mode === "personal_token"
              ? "personal_token_required"
              : "missing_credentials",
          errorMessage: "A valid personal token or credential is required to sign in.",
        };
      }
    }

    this.authState = "authenticated";
    this.authPaused = false;
    this.lastError = null;
    this.updateAllSharedMetadataAuthState("authenticated");

    if (this.started) {
      await this.startSharedCoordinatorLoops();
    }
    this.emitStateChanged();
    return { ok: true };
  }

  private async handleSignOut(): Promise<ConnectorActionResult> {
    this.stopSharedCoordinatorLoops();
    this.coordinatorAbortController.abort();
    await this.sharedTokenProvider.clearCredentials();
    this.coordinatorAbortController = new AbortController();
    this.buildCoordinatorLoops();
    this.rebuildSharedSourceDrainers();

    this.authState = "signed_out";
    this.authPaused = false;
    this.capturePaused = false;
    this.capturePauseReason = null;
    this.coordinatorStatus = "disconnected";
    this.lastError = null;
    this.updateAllSharedMetadataAuthState("signed_out");

    for (const entry of this.sources.values()) {
      if (entry.mode === "shared" && !entry.wiped) {
        entry.status = "disconnected";
      }
    }

    this.emitStateChanged();
    return { ok: true };
  }

  private async handleTakeover(
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    const needReinit =
      this.sharedWiped || this.takeoverDisplaced || this.coordinatorStore.isClosed();
    if (needReinit) {
      await this.initializeCoordinator();
      for (const [sourceId, spec] of this.registeredSourceSpecs.entries()) {
        if (this.unlinkedSources.has(sourceId) || this.config.sourceTokens?.[sourceId]) {
          continue;
        }
        const entry = await this.openSourceEntry(spec);
        this.sources.set(sourceId, entry);
      }
    }

    const tokenOverride =
      typeof payload?.["personalToken"] === "string" && payload["personalToken"].trim()
        ? payload["personalToken"].trim()
        : undefined;
    if (tokenOverride && this.sharedTokenProvider instanceof PersonalTokenProvider) {
      await this.sharedTokenProvider.setToken(tokenOverride);
    }

    if (this.sharedTokenProvider instanceof OAuthPkceTokenProvider) {
      await this.sharedTokenProvider.signIn();
    } else {
      const tokenStatus = await this.sharedTokenProvider.getStatus();
      if (tokenStatus !== "authenticated") {
        this.authState = "signed_out";
        this.emitStateChanged();
        return {
          ok: false,
          errorCode:
            this.sharedTokenProvider.mode === "personal_token"
              ? "personal_token_required"
              : "missing_credentials",
          errorMessage: "A valid personal token or credential is required to take over.",
        };
      }
    }

    this.sharedWiped = false;
    this.takeoverDisplaced = false;
    this.authPaused = false;
    this.lastError = null;
    this.authState = "authenticated";
    this.updateAllSharedMetadataAuthState("authenticated");

    if (this.started) {
      await this.startSharedCoordinatorLoops();
    }
    this.emitStateChanged();
    return { ok: true };
  }

  private async handleRefreshPolicy(): Promise<ConnectorActionResult> {
    let policy: InstallationPolicyResponse | null = null;
    if (!this.isCoordinatorHalted() && this.authState === "authenticated") {
      const res = await this.coordinatorPolicySync.syncNow();
      policy = res.policy;
    }

    for (const entry of this.sources.values()) {
      if (entry.mode === "dedicated" && !entry.wiped && !entry.runtime.isWiped()) {
        await entry.runtime.syncPolicyNow();
      }
    }

    this.emitStateChanged();
    return {
      ok: true,
      data: policy ? { installationId: policy.installationId, generation: policy.generation } : {},
    };
  }

  private async handleDrainNow(
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    const targetSourceId =
      typeof payload?.["sourceId"] === "string" && payload["sourceId"].trim()
        ? payload["sourceId"].trim()
        : null;

    let drained = 0;
    let quarantined = 0;

    for (const [id, entry] of this.sources.entries()) {
      if (targetSourceId && id !== targetSourceId) continue;
      if (entry.wiped || entry.store.isClosed()) continue;

      if (entry.mode === "dedicated") {
        const res = await entry.runtime.drainNow();
        drained += res.drained;
        quarantined += res.quarantined;
      } else if (this.authState === "authenticated" && !this.isCoordinatorHalted()) {
        const res = await entry.drainer.drainOnce();
        drained += res.drained;
        quarantined += res.quarantined;
      }
    }

    this.emitStateChanged();
    return { ok: true, data: { drained, quarantined } };
  }

  private async handleUnlinkSource(
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    const sourceId =
      typeof payload?.["sourceId"] === "string" ? payload["sourceId"].trim() : "";
    if (!sourceId) {
      return {
        ok: false,
        errorCode: "invalid_source_id",
        errorMessage: "unlink_source requires a non-empty sourceId.",
      };
    }

    const entry = this.sources.get(sourceId);
    if (!entry) {
      return {
        ok: false,
        errorCode: "unknown_source",
        errorMessage: `Source "${sourceId}" is not registered.`,
      };
    }

    this.unlinkedSources.add(sourceId);

    if (entry.mode === "dedicated") {
      if (!entry.wiped && !entry.store.isClosed()) {
        try {
          await entry.runtime.heartbeatLoop.sendHeartbeatNow("disconnected", "user_unlink");
        } catch {
          // Best-effort disconnected heartbeat prior to local wipe.
        }
        await entry.runtime.executeWipe({ reason: "user_unlink", takeover: false });
      }
    } else {
      entry.drainer.stop();
      entry.wiped = true;
      entry.status = "disconnected";
      // Wipes ONLY this source's isolated DB + scoped SecretStore keys; shared Mnevie OAuth
      // credentials and sibling sources' DEKs/DBs remain completely intact.
      await entry.store.wipeLocalState();
    }

    this.sources.delete(sourceId);
    this.emitStateChanged();
    return { ok: true, data: { sourceId } };
  }

  private async handleSetEndpoint(
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> {
    const nextBaseUrl =
      payload?.["baseUrl"] !== undefined
        ? sanitizeEndpointUrl(payload["baseUrl"], "baseUrl")
        : this.baseUrl;
    const nextAuthBaseUrl =
      payload?.["authBaseUrl"] !== undefined
        ? sanitizeEndpointUrl(payload["authBaseUrl"], "authBaseUrl")
        : this.authBaseUrl;
    const nextClientId =
      typeof payload?.["oauthClientId"] === "string" && payload["oauthClientId"].trim()
        ? payload["oauthClientId"].trim()
        : this.oauthClientId;

    this.baseUrl = nextBaseUrl;
    this.authBaseUrl = nextAuthBaseUrl;
    this.oauthClientId = nextClientId;

    if (!this.coordinatorStore.isClosed()) {
      this.coordinatorStore.setProviderState(
        MNEVIE_CONFIG_NAMESPACE,
        MNEVIE_ENDPOINT_STATE_KEY,
        JSON.stringify({
          baseUrl: this.baseUrl,
          authBaseUrl: this.authBaseUrl,
          oauthClientId: this.oauthClientId,
        }),
      );
    }

    const wasRunning = this.started && this.authState === "authenticated" && !this.isCoordinatorHalted();
    this.stopSharedCoordinatorLoops();
    this.coordinatorAbortController.abort();
    this.coordinatorAbortController = new AbortController();
    if (!(this.sharedTokenProvider instanceof PersonalTokenProvider)) {
      this.sharedTokenProvider = this.createSharedTokenProvider();
    }
    this.buildCoordinatorLoops();
    this.rebuildSharedSourceDrainers();

    if (wasRunning) {
      await this.startSharedCoordinatorLoops();
    }

    this.emitStateChanged();
    return {
      ok: true,
      data: {
        baseUrl: this.baseUrl,
        authBaseUrl: this.authBaseUrl,
        oauthClientId: this.oauthClientId,
      },
    };
  }

  async exportDiagnostics(): Promise<SanitizedDiagnosticsSnapshot> {
    const sharedMetrics = this.computeSharedQueueMetrics();
    let queuedEvents = sharedMetrics.count;
    let quarantinedEvents = sharedMetrics.quarantinedCount;
    let uploadedEvents = sharedMetrics.uploadedEventsCount;
    let failedBatches = sharedMetrics.failedBatchesCount;
    let queueAgeSec = sharedMetrics.queueAgeSec;
    let queueOverflow = sharedMetrics.queueOverflow;
    let unrecoverableGap = sharedMetrics.unrecoverableGap;

    const coordMeta =
      !this.sharedWiped && !this.coordinatorStore.isClosed()
        ? this.coordinatorStore.getInstallationMetadata()
        : null;
    const coordPolicy =
      !this.sharedWiped && !this.coordinatorStore.isClosed()
        ? this.coordinatorStore.getPolicyCache()?.policy
        : null;

    let installationId: string | null =
      coordMeta?.installationId ?? coordPolicy?.installationId ?? null;
    let generation = coordMeta?.generation ?? coordPolicy?.generation ?? 1;

    const allReceipts: SanitizedReceiptSummary[] = [...this.recentReceipts];
    const allErrors: RecentErrorRecord[] = [...this.recentErrors];

    for (const entry of this.sources.values()) {
      if (entry.mode === "dedicated") {
        const snap = entry.runtime.getDiagnosticsSnapshot(this.deviceKey);
        queuedEvents += snap.counters.queuedEvents;
        quarantinedEvents += snap.counters.quarantinedEvents;
        uploadedEvents += snap.counters.uploadedEvents;
        failedBatches += snap.counters.failedBatches;
        if (snap.counters.queueAgeSec > queueAgeSec) {
          queueAgeSec = snap.counters.queueAgeSec;
        }
        queueOverflow = queueOverflow || snap.counters.queueOverflow;
        unrecoverableGap = unrecoverableGap || snap.counters.unrecoverableGap;
        if (!installationId && snap.installationId) {
          installationId = snap.installationId;
        }
        if (snap.generation > generation) {
          generation = snap.generation;
        }
        allReceipts.push(...snap.recentReceipts);
        for (const err of snap.recentErrors) {
          allErrors.push({
            timestamp: err.timestamp,
            error: err.errorCode,
            ...(err.httpStatus !== undefined ? { httpStatus: err.httpStatus } : {}),
          });
        }
      }
    }

    const overallStatus = toDiagnosticsStatus(this.getSnapshot().status);
    const diagStatus: InstallationStatus | "update_required" | "takeover_displaced" =
      overallStatus === "update_required" || overallStatus === "takeover_displaced"
        ? overallStatus
        : mapShellStatusToInstallationStatus(overallStatus);

    return buildSanitizedDiagnosticsSnapshot({
      appId: this.ctx.connectorId,
      clientVersion: this.clientVersion,
      installationId,
      deviceId: this.deviceKey,
      generation,
      status: diagStatus,
      error: this.lastError,
      counters: {
        queuedEvents,
        quarantinedEvents,
        uploadedEvents,
        failedBatches,
        queueAgeSec,
        queueOverflow,
        unrecoverableGap,
      },
      recentReceipts: allReceipts.slice(-50),
      recentErrors: allErrors.slice(-50),
      generatedAt: new Date(this.now()).toISOString(),
    });
  }
}
