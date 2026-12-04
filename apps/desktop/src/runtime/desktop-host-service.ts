import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  ConnectorAppConfigOverrideSchema,
  ConnectorRouter,
  PluginLoader,
  RouteConfigEntrySchema,
  deepMergeRecords,
  isSecretConfigSchemaProperty,
  mergeConnectorConfigs,
  parseConnectorAppConfig,
  stripSecretConfigFields,
  validateAndSplitDestinationConfig,
  type ConnectorAppConfig,
  type ConnectorAppConfigOverride,
  type ConnectorPluginContext,
  type ConnectorPluginLogger,
  type IncomingConnectorInstance,
  type LoadedIncomingPluginDescriptor,
  type LoadedOutgoingPluginDescriptor,
  type OutgoingConnectorInstance,
  type RouteConfigEntry,
} from "@mnevie/connector-core";
import type {
  ConnectorActionResult,
  ConnectorDirection,
  ConnectorStatus,
} from "@mnevie/connector-core/ui";
import {
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import {
  ElectronAutoUpdaterAdapter,
  ElectronSafeStorageSecretStore,
  createDirectoryAppPaths,
  createElectronPlatformAdapters,
  createInMemorySecretStore,
  ensureAppDirectories,
  getPlatformInfo,
  getPlatformKind,
  isElectronRuntime,
  whenElectronReady,
  type AppPaths,
  type ElectronUpdaterLike,
  type PlatformAdapters,
  type PlatformKind,
  type SecretStore,
  type TrayMenuItem,
  type UpdaterAdapter,
  type UpdaterStatusEvent,
} from "@mnevie/connector-kit/platform";
import {
  createConnectorShell,
  type ConnectorShell,
  type ConnectorShellStatus,
} from "@mnevie/connector-kit/shell";
import type {
  AddDestinationInput,
  AddDestinationResult,
  AppUiState,
  ConnectorSlotState,
  DesktopDiagnosticsScope,
  DesktopNavView,
  DestinationCatalogItem,
  ExportDesktopDiagnosticsResult,
} from "../ui/ipc-types.js";
import { migrateLegacyChannelStorage } from "./storage-migration.js";

export const DESKTOP_CONNECTOR_APP_NAME = "Messaging Connector" as const;
export const DESKTOP_CONNECTOR_APP_ID = "com.mnevie.messaging-connector" as const;
export const DESKTOP_CONNECTOR_VERSION = "0.1.1" as const;
export const DEFAULT_DESKTOP_UPDATE_FEED_URL =
  "https://github.com/mnevie/messaging-connector/releases/latest/download" as const;
export const DESTINATION_CONFIG_SECRET_PREFIX = "config:" as const;

export function getDestinationConfigSecretKey(fieldName: string): string {
  return `${DESTINATION_CONFIG_SECRET_PREFIX}${fieldName}`;
}

const DEFAULT_SHUTDOWN_TIMEOUT_MS = 5_000;

export interface DesktopHostServiceOptions {
  appName?: string;
  appId?: string;
  appVersion?: string;
  userDataDir?: string;
  platformKind?: PlatformKind;
  trayIconPath?: string;
  updateFeedUrl?: string;
  expectedUpdatePublishers?: readonly string[];
  expectedUpdateTeamIds?: readonly string[];
  adapters?: PlatformAdapters;
  connectorsConfig?: ConnectorAppConfig;
  connectorsConfigPath?: string;
  pluginOverrides?: Record<string, unknown>;
  pluginConfigOverrides?: Record<string, Record<string, unknown>>;
  secretStoreFactory?: (
    direction: ConnectorDirection,
    connectorId: string,
    paths: AppPaths,
  ) => SecretStore;
  onOpenControlWindow?: (view?: DesktopNavView) => Promise<void> | void;
  onError?: (err: unknown) => void;
  shutdownTimeoutMs?: number;
}

export interface DesktopHostServiceHandle {
  readonly acquired: boolean;
  readonly shell: ConnectorShell | null;
  readonly adapters: PlatformAdapters | null;
  getUiState(): AppUiState;
  onStateChanged(listener: (state: AppUiState) => void): () => void;
  setWindowOpener(opener: (view?: DesktopNavView) => Promise<void> | void): void;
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
  destinations: {
    listCatalog(): Promise<readonly DestinationCatalogItem[]>;
    addDestination(input: AddDestinationInput): Promise<AddDestinationResult>;
  };
  checkForUpdates(): Promise<AppUiState>;
  downloadAndInstallUpdate(): Promise<AppUiState>;
  quitAndInstallUpdate(): void;
  exportDiagnostics(scope?: DesktopDiagnosticsScope): Promise<ExportDesktopDiagnosticsResult>;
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

export function resolveConnectorsConfigPath(): string {
  const candidates = [
    fileURLToPath(new URL("../connectors.config.json", import.meta.url)),
    fileURLToPath(new URL("../../connectors.config.json", import.meta.url)),
  ];
  const found = candidates.find((candidate) => fs.existsSync(candidate));
  if (!found) {
    throw new Error(
      `Unable to locate connectors.config.json (probed: ${candidates.join(", ")})`,
    );
  }
  return found;
}

function resolveUpdateFeedUrl(explicit?: string): string {
  const raw =
    explicit ?? (process.env.MNEVIE_UPDATE_FEED_URL?.trim() || DEFAULT_DESKTOP_UPDATE_FEED_URL);
  const parsed = new URL(raw);
  if (parsed.protocol !== "https:") {
    throw new Error(`Update feed URL must use https: (got ${parsed.protocol}).`);
  }
  return parsed.toString();
}

function createNoopUpdater(): UpdaterAdapter {
  return {
    checkForUpdates: async () => null,
    downloadAndInstall: async () => {},
    quitAndInstall: () => {},
    onStatus: () => () => {},
  };
}

function createFallbackNonElectronAdapters(
  userDataDir: string,
  platformKind: PlatformKind,
): PlatformAdapters {
  const paths = createDirectoryAppPaths(userDataDir);
  const info = {
    ...getPlatformInfo(),
    platform: platformKind,
    kind: platformKind,
  };
  return {
    info,
    paths,
    secretStore: createInMemorySecretStore(),
    tray: {
      setTooltip: () => {},
      setTitle: () => {},
      setContextMenu: () => {},
      onActivate: () => {},
      getBounds: () => null,
      destroy: () => {},
    },
    loginItem: {
      isLoginItemEnabled: async () => false,
      setLoginItemEnabled: async () => {},
    },
    notifications: {
      isSupported: () => false,
      show: () => {},
    },
    permissions: {
      getSettingsUrl: () => null,
      openSettings: async () => false,
    },
    updater: createNoopUpdater(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({
      acquired: true,
      release: () => {},
    }),
  };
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

export function createDesktopAutoUpdaterAdapter(options: {
  currentVersion: string;
  feedUrl?: string;
  expectedPublishers?: readonly string[];
  expectedTeamIds?: readonly string[];
  updaterLoader?: () => Promise<ElectronUpdaterLike>;
}): ElectronAutoUpdaterAdapter {
  const feedUrl = resolveUpdateFeedUrl(options.feedUrl);
  return new ElectronAutoUpdaterAdapter({
    currentVersion: options.currentVersion,
    feedUrl,
    expectedPublishers: options.expectedPublishers,
    expectedTeamIds: options.expectedTeamIds,
    updaterLoader: options.updaterLoader ?? loadElectronAutoUpdater,
  });
}

function mapConnectorStatusToShellStatus(status: ConnectorStatus): ConnectorShellStatus {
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

function computeAggregateShellStatus(statuses: readonly ConnectorStatus[]): ConnectorShellStatus {
  const mapped = statuses.map(mapConnectorStatusToShellStatus);
  if (mapped.includes("update_required")) return "update_required";
  if (mapped.includes("requires_reconnect")) return "requires_reconnect";
  if (mapped.includes("takeover_displaced")) return "takeover_displaced";
  if (mapped.includes("connected")) return "connected";
  if (mapped.includes("reconnecting")) return "reconnecting";
  if (mapped.includes("paused")) return "paused";
  return "disconnected";
}

function createPluginLogger(
  connectorId: string,
  onError?: (err: unknown) => void,
): ConnectorPluginLogger {
  return {
    info(code, meta) {
      if (meta && Object.keys(meta).length > 0) {
        console.info(`[${connectorId}] ${code}`, meta);
      } else {
        console.info(`[${connectorId}] ${code}`);
      }
    },
    warn(code, meta) {
      if (meta && Object.keys(meta).length > 0) {
        console.warn(`[${connectorId}] ${code}`, meta);
      } else {
        console.warn(`[${connectorId}] ${code}`);
      }
    },
    error(code, err) {
      console.error(`[${connectorId}] ${code}: ${sanitizeErrorCode(err)}`);
      if (err !== undefined) {
        onError?.(err);
      }
    },
  };
}

async function withBoundedTimeout(
  promise: Promise<void>,
  timeoutMs: number,
  onTimeout?: () => void,
): Promise<void> {
  const bounded = Math.max(0, timeoutMs);
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      promise,
      new Promise<void>((resolve) => {
        timer = setTimeout(() => {
          onTimeout?.();
          resolve();
        }, bounded);
      }),
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

function loadMergedConnectorConfig(
  baseDir: string,
  options: DesktopHostServiceOptions,
): ConnectorAppConfig {
  let baseConfig: ConnectorAppConfig;
  if (options.connectorsConfig) {
    baseConfig = parseConnectorAppConfig(options.connectorsConfig);
  } else {
    const configPath = options.connectorsConfigPath ?? resolveConnectorsConfigPath();
    const raw = JSON.parse(fs.readFileSync(configPath, "utf8")) as unknown;
    baseConfig = parseConnectorAppConfig(raw);
  }

  const userConfigPath = path.join(baseDir, "connectors.user.json");
  if (!fs.existsSync(userConfigPath)) {
    return baseConfig;
  }

  const userOverrides = JSON.parse(fs.readFileSync(userConfigPath, "utf8")) as unknown;
  return mergeConnectorConfigs(baseConfig, userOverrides);
}

function loadPersistedRoutes(
  routesFilePath: string,
  onError?: (err: unknown) => void,
): RouteConfigEntry[] {
  if (!fs.existsSync(routesFilePath)) {
    return [];
  }
  try {
    const raw = JSON.parse(fs.readFileSync(routesFilePath, "utf8")) as unknown;
    if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      throw new Error("Invalid routes.json: expected object");
    }
    const record = raw as Record<string, unknown>;
    if (record["version"] !== 1 || !Array.isArray(record["routes"])) {
      throw new Error("Invalid routes.json: expected version 1 and routes array");
    }
    const deduped = new Map<string, RouteConfigEntry>();
    for (const item of record["routes"]) {
      const parsed = RouteConfigEntrySchema.parse(item);
      deduped.set(`${parsed.incomingId}=>${parsed.outgoingId}`, parsed);
    }
    return Array.from(deduped.values());
  } catch (err) {
    console.warn(`[routes] routes_override_load_failed: ${sanitizeErrorCode(err)}`);
    onError?.(err);
    return [];
  }
}

function loadUserConfigOverrides(userConfigPath: string): ConnectorAppConfigOverride {
  if (!fs.existsSync(userConfigPath)) {
    return {};
  }
  const raw = JSON.parse(fs.readFileSync(userConfigPath, "utf8")) as unknown;
  return ConnectorAppConfigOverrideSchema.parse(raw);
}

function writeFileAtomic(filePath: string, content: string): void {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tmpPath = `${filePath}.tmp-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
  try {
    fs.writeFileSync(tmpPath, content, {
      encoding: "utf8",
      mode: 0o600,
    });
    fs.renameSync(tmpPath, filePath);
  } catch (err) {
    fs.rmSync(tmpPath, { force: true });
    throw err;
  }
}

function saveUserConfigOverrides(
  userConfigPath: string,
  overrides: ConnectorAppConfigOverride,
): void {
  const parsed = ConnectorAppConfigOverrideSchema.parse(overrides);
  writeFileAtomic(userConfigPath, `${JSON.stringify(parsed, null, 2)}\n`);
}

function savePersistedRoutes(
  routesFilePath: string,
  routes: readonly RouteConfigEntry[],
): void {
  const deduped = new Map<string, RouteConfigEntry>();
  for (const item of routes) {
    const parsed = RouteConfigEntrySchema.parse(item);
    deduped.set(`${parsed.incomingId}=>${parsed.outgoingId}`, parsed);
  }
  const payload = {
    version: 1 as const,
    routes: Array.from(deduped.values()),
  };
  writeFileAtomic(routesFilePath, `${JSON.stringify(payload, null, 2)}\n`);
}

export async function startDesktopHostService(
  options: DesktopHostServiceOptions = {},
): Promise<DesktopHostServiceHandle> {
  const appName = options.appName ?? DESKTOP_CONNECTOR_APP_NAME;
  const appVersion = options.appVersion ?? DESKTOP_CONNECTOR_VERSION;
  const platformKind = options.platformKind ?? getPlatformKind();
  const shutdownTimeoutMs = options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;

  const inElectron = isElectronRuntime();
  if (inElectron && !options.adapters) {
    await whenElectronReady();
  }

  let adapters: PlatformAdapters;
  if (options.adapters) {
    adapters = options.adapters;
  } else if (inElectron) {
    adapters = createElectronPlatformAdapters({
      appSubdir: "messaging-connector",
      userDataDir: options.userDataDir,
      clientVersion: appVersion,
      trayIconPath: options.trayIconPath ?? resolveDefaultTrayIconPath(),
      trayTooltip: appName,
      updateFeedUrl: resolveUpdateFeedUrl(options.updateFeedUrl),
      expectedUpdatePublishers: options.expectedUpdatePublishers,
      expectedUpdateTeamIds: options.expectedUpdateTeamIds,
    });
  } else {
    adapters = createFallbackNonElectronAdapters(
      options.userDataDir ?? path.join(process.cwd(), ".data", "messaging-connector"),
      platformKind,
    );
  }

  const baseDir = options.userDataDir ?? adapters.paths.baseDir;
  const hostPaths = ensureAppDirectories(createDirectoryAppPaths(baseDir));

  const stateListeners = new Set<(state: AppUiState) => void>();
  let updaterStatus: UpdaterStatusEvent = { state: "idle" };
  let lastError: string | null = null;
  let windowOpener = options.onOpenControlWindow;
  let shell: ConnectorShell | null = null;
  let stopped = false;

  const incomingDescriptors: LoadedIncomingPluginDescriptor[] = [];
  const outgoingDescriptors: LoadedOutgoingPluginDescriptor[] = [];
  const incomingInstances = new Map<string, IncomingConnectorInstance>();
  const outgoingInstances = new Map<string, OutgoingConnectorInstance>();
  const pluginFailures = new Map<string, string>();
  const pluginUnsubscribers: Array<() => void> = [];

  const router = new ConnectorRouter({
    logger: createPluginLogger("router", options.onError),
  });

  const buildIncomingSlots = (): ConnectorSlotState[] =>
    incomingDescriptors.map((desc) => {
      const instance = incomingInstances.get(desc.manifest.id);
      if (instance) {
        const snapshot = instance.getSnapshot();
        const filterState =
          desc.manifest.capabilities.chatFilters && instance.filters
            ? instance.filters.getFilterState()
            : null;
        return {
          manifest: desc.manifest,
          enabled: desc.entry.enabled,
          available: true,
          unavailableReason: null,
          snapshot,
          filterState,
        };
      }
      const failure = pluginFailures.get(`incoming:${desc.manifest.id}`);
      const unavailableReason = !desc.entry.enabled
        ? "Connector is disabled."
        : (failure ?? desc.unavailableReason ?? "Connector is unavailable.");
      return {
        manifest: desc.manifest,
        enabled: desc.entry.enabled,
        available: false,
        unavailableReason,
        snapshot: null,
        filterState: null,
      };
    });

  const buildOutgoingSlots = (): ConnectorSlotState[] =>
    outgoingDescriptors.map((desc) => {
      const instance = outgoingInstances.get(desc.manifest.id);
      if (instance) {
        return {
          manifest: desc.manifest,
          enabled: desc.entry.enabled,
          available: true,
          unavailableReason: null,
          snapshot: instance.getSnapshot(),
        };
      }
      const failure = pluginFailures.get(`outgoing:${desc.manifest.id}`);
      const unavailableReason = !desc.entry.enabled
        ? "Connector is disabled."
        : (failure ?? desc.unavailableReason ?? "Connector is unavailable.");
      return {
        manifest: desc.manifest,
        enabled: desc.entry.enabled,
        available: false,
        unavailableReason,
        snapshot: null,
      };
    });

  const getUiState = (): AppUiState => ({
    appName,
    appVersion,
    platform: platformKind,
    updaterStatus,
    incoming: buildIncomingSlots(),
    outgoing: buildOutgoingSlots(),
    routes: router.getRoutes(),
    lastError,
  });

  const emitState = (): void => {
    if (stopped) {
      return;
    }
    const snapshot = getUiState();
    for (const listener of stateListeners) {
      try {
        listener(snapshot);
      } catch (err) {
        options.onError?.(err);
      }
    }

    if (shell && !stopped) {
      const activeSnapshots = [
        ...snapshot.incoming.map((s) => s.snapshot).filter((s) => s !== null),
        ...snapshot.outgoing.map((s) => s.snapshot).filter((s) => s !== null),
      ];
      const aggregateStatus = computeAggregateShellStatus(
        activeSnapshots.map((s) => s.status),
      );
      const queuedEvents = activeSnapshots.reduce(
        (sum, s) => sum + (s.queuedEvents ?? 0),
        0,
      );
      const queueAgeSec = activeSnapshots.reduce(
        (max, s) => Math.max(max, s.queueAgeSec ?? 0),
        0,
      );
      void shell
        .setState({
          status: aggregateStatus,
          queuedEvents,
          queueAgeSec,
        })
        .catch((err) => {
          if (!stopped) {
            options.onError?.(err);
          }
        });
    }
  };

  const invokeAction = async (
    direction: ConnectorDirection,
    connectorId: string,
    actionId: string,
    payload?: Record<string, unknown>,
  ): Promise<ConnectorActionResult> => {
    if (stopped) {
      return {
        ok: false,
        errorCode: "host_stopped",
        errorMessage: "Messaging Connector host has stopped.",
      };
    }
    const instance =
      direction === "incoming"
        ? incomingInstances.get(connectorId)
        : outgoingInstances.get(connectorId);
    if (!instance) {
      return {
        ok: false,
        errorCode: "connector_unavailable",
        errorMessage: `Connector "${direction}:${connectorId}" is not active.`,
      };
    }

    try {
      const result = await instance.invokeAction(actionId, payload);
      if (!stopped) {
        lastError = result.ok ? null : (result.errorCode ?? result.errorMessage ?? null);
        emitState();
      }
      return result;
    } catch (err) {
      const code = sanitizeErrorCode(err);
      if (!stopped) {
        lastError = code;
        options.onError?.(err);
        emitState();
      }
      return {
        ok: false,
        errorCode: code,
        errorMessage: err instanceof Error ? err.message : code,
      };
    }
  };

  const buildTrayMenuItems = (): TrayMenuItem[] => {
    const items: TrayMenuItem[] = [];

    for (const slot of buildIncomingSlots()) {
      const id = slot.manifest.id;
      const statusLabel = slot.snapshot?.statusLabel ?? (slot.enabled ? "Unavailable" : "Disabled");
      items.push({
        id: `incoming-${id}-status`,
        label: `${slot.manifest.displayName}: ${statusLabel}`,
        enabled: false,
      });
      if (slot.available && slot.snapshot) {
        if (slot.snapshot.status === "paused") {
          items.push({
            id: `incoming-${id}-resume`,
            label: `Resume ${slot.manifest.displayName}`,
            click: async () => {
              await invokeAction("incoming", id, "resume");
            },
          });
        } else if (
          slot.snapshot.status === "connected" ||
          slot.snapshot.status === "reconnecting" ||
          slot.snapshot.status === "connecting"
        ) {
          items.push({
            id: `incoming-${id}-pause`,
            label: `Pause ${slot.manifest.displayName}`,
            click: async () => {
              await invokeAction("incoming", id, "pause");
            },
          });
        }
        items.push({
          id: `incoming-${id}-open`,
          label: `Open ${slot.manifest.displayName}...`,
          click: async () => {
            await windowOpener?.({ kind: "connector", direction: "incoming", id });
          },
        });
      }
    }

    for (const slot of buildOutgoingSlots()) {
      const id = slot.manifest.id;
      const statusLabel = slot.snapshot?.statusLabel ?? (slot.enabled ? "Unavailable" : "Disabled");
      const queuedSuffix =
        slot.snapshot?.queuedEvents && slot.snapshot.queuedEvents > 0
          ? ` (${slot.snapshot.queuedEvents} queued)`
          : "";
      items.push({
        id: `outgoing-${id}-status`,
        label: `${slot.manifest.displayName}: ${statusLabel}${queuedSuffix}`,
        enabled: false,
      });
      if (slot.available) {
        items.push({
          id: `outgoing-${id}-open`,
          label: `Open ${slot.manifest.displayName}...`,
          click: async () => {
            await windowOpener?.({ kind: "connector", direction: "outgoing", id });
          },
        });
      }
    }

    items.push({ type: "separator" });
    items.push({
      id: "open-overview",
      label: `Open ${appName}`,
      click: async () => {
        await windowOpener?.({ kind: "overview" });
      },
    });
    return items;
  };

  shell = createConnectorShell({
    appName,
    clientVersion: appVersion,
    platformInfo: adapters.info,
    tray: adapters.tray,
    loginItem: adapters.loginItem,
    permissions: adapters.permissions,
    updater: adapters.updater,
    acquireSingleInstanceLock: adapters.acquireSingleInstanceLock,
    hooks: {
      getCustomMenuItems: buildTrayMenuItems,
      onOpenSetup: async () => {
        await windowOpener?.({ kind: "overview" });
      },
    },
    quitOnDuplicateInstance: false,
  });

  const { singleInstanceAcquired } = await shell.start();
  if (!singleInstanceAcquired) {
    return {
      acquired: false,
      shell,
      adapters,
      getUiState,
      onStateChanged: (listener) => {
        stateListeners.add(listener);
        return () => stateListeners.delete(listener);
      },
      setWindowOpener: (opener) => {
        windowOpener = opener;
      },
      invokeAction: async () => ({
        ok: false,
        errorCode: "instance_lock_not_acquired",
        errorMessage: "Messaging Connector instance lock not acquired.",
      }),
      filters: {
        setMode: async () => getUiState(),
        toggleExcluded: async () => getUiState(),
        toggleAttachments: async () => getUiState(),
        refreshChats: async () => getUiState(),
      },
      routes: {
        setEnabled: async () => getUiState(),
      },
      destinations: {
        listCatalog: async () => [],
        addDestination: async () => ({
          ok: false,
          state: getUiState(),
          errorCode: "instance_lock_not_acquired",
          errorMessage: "Messaging Connector instance lock not acquired.",
        }),
      },
      checkForUpdates: async () => getUiState(),
      downloadAndInstallUpdate: async () => getUiState(),
      quitAndInstallUpdate: () => {},
      exportDiagnostics: async () => {
        throw new Error("Messaging Connector instance lock not acquired.");
      },
      stop: async () => {
        shell?.dispose();
      },
    };
  }

  const unsubUpdater = adapters.updater.onStatus((evt) => {
    updaterStatus = evt;
    emitState();
  });

  const pluginSecretStores = new Map<string, SecretStore>();

  const getOrCreatePluginSecretStore = (
    direction: ConnectorDirection,
    connectorId: string,
    pluginPaths: AppPaths,
  ): SecretStore => {
    const cacheKey = `${direction}:${connectorId}`;
    const cached = pluginSecretStores.get(cacheKey);
    if (cached) {
      return cached;
    }
    const created = options.secretStoreFactory
      ? options.secretStoreFactory(direction, connectorId, pluginPaths)
      : inElectron
        ? new ElectronSafeStorageSecretStore({ secretsDir: pluginPaths.secretsDir })
        : createInMemorySecretStore();
    pluginSecretStores.set(cacheKey, created);
    return created;
  };

  const hydrateSecretConfigFields = async (
    configSchema: Record<string, unknown>,
    secretStore: SecretStore,
    baseConfig: Record<string, unknown>,
  ): Promise<Record<string, unknown>> => {
    const props = configSchema["properties"];
    if (typeof props !== "object" || props === null || Array.isArray(props)) {
      return baseConfig;
    }
    const hydrated: Record<string, unknown> = { ...baseConfig };
    for (const [key, rawProp] of Object.entries(props)) {
      if (!isSecretConfigSchemaProperty(rawProp)) {
        continue;
      }
      if (hydrated[key] !== undefined && hydrated[key] !== null && hydrated[key] !== "") {
        continue;
      }
      const storedSecret = await secretStore.getSecret(getDestinationConfigSecretKey(key));
      if (storedSecret !== null) {
        hydrated[key] = storedSecret;
      }
    }
    return hydrated;
  };

  const createPluginContext = async (
    direction: ConnectorDirection,
    connectorId: string,
    resolvedConfig: Record<string, unknown>,
    configSchema?: Record<string, unknown>,
  ): Promise<ConnectorPluginContext> => {
    const pluginBaseDir = path.join(hostPaths.baseDir, direction, connectorId);
    const pluginPaths = ensureAppDirectories(createDirectoryAppPaths(pluginBaseDir));
    const secretStore = getOrCreatePluginSecretStore(direction, connectorId, pluginPaths);
    const hydratedConfig = configSchema
      ? await hydrateSecretConfigFields(configSchema, secretStore, resolvedConfig)
      : resolvedConfig;
    const overrideConfig = options.pluginConfigOverrides?.[connectorId];
    const effectiveConfig = overrideConfig
      ? deepMergeRecords(hydratedConfig, overrideConfig)
      : hydratedConfig;

    return {
      connectorId,
      appName,
      appVersion,
      platform: platformKind,
      platformInfo: adapters.info,
      config: effectiveConfig,
      paths: pluginPaths,
      secretStore,
      permissions: adapters.permissions,
      notifications: adapters.notifications,
      updater: adapters.updater,
      openExternalUrl: (url) => adapters.openExternalUrl(url),
      logger: createPluginLogger(connectorId, options.onError),
      onError: (err) => {
        if (stopped) {
          return;
        }
        lastError = sanitizeErrorCode(err);
        options.onError?.(err);
        emitState();
      },
    };
  };

  // Boot sequence (SPEC.md Gap 4):
  // 1. Load & merge config + persisted routes.json overrides
  const routesFilePath = path.join(hostPaths.baseDir, "routes.json");
  const baseConfig = loadMergedConnectorConfig(hostPaths.baseDir, options);
  const persistedRoutes = loadPersistedRoutes(routesFilePath, options.onError);
  const config =
    persistedRoutes.length > 0
      ? mergeConnectorConfigs(baseConfig, { routes: persistedRoutes })
      : baseConfig;

  // 2. Run idempotent crash-safe legacy channel storage migration
  migrateLegacyChannelStorage(hostPaths.baseDir);

  // 3. Load configured plugins via PluginLoader
  const loader = new PluginLoader({
    importer: (pkg) => import(pkg),
    overrides: options.pluginOverrides,
  });
  const loadedPlugins = await loader.loadConfiguredPlugins(config, platformKind);
  incomingDescriptors.push(...loadedPlugins.incoming);
  outgoingDescriptors.push(...loadedPlugins.outgoing);

  const incomingUnsubscribers = new Map<string, () => void>();
  const outgoingUnsubscribers = new Map<string, () => void>();

  // 4. Instantiate outgoing plugins
  for (const desc of outgoingDescriptors) {
    if (!desc.entry.enabled || !desc.available) {
      continue;
    }
    try {
      const ctx = await createPluginContext(
        "outgoing",
        desc.manifest.id,
        desc.resolvedConfig,
        desc.manifest.configSchema,
      );
      const instance = await desc.plugin.create(ctx);
      outgoingInstances.set(desc.manifest.id, instance);
      const unsub = instance.onStateChanged(() => emitState());
      outgoingUnsubscribers.set(desc.manifest.id, unsub);
      pluginUnsubscribers.push(unsub);
    } catch (err) {
      const code = sanitizeErrorCode(err);
      pluginFailures.set(`outgoing:${desc.manifest.id}`, code);
      lastError = code;
      options.onError?.(err);
    }
  }

  // 5. Instantiate incoming plugins
  for (const desc of incomingDescriptors) {
    if (!desc.entry.enabled || !desc.available) {
      continue;
    }
    try {
      const ctx = await createPluginContext(
        "incoming",
        desc.manifest.id,
        desc.resolvedConfig,
        desc.manifest.configSchema,
      );
      const instance = await desc.plugin.create(ctx);
      incomingInstances.set(desc.manifest.id, instance);
      const unsub = instance.onStateChanged(() => emitState());
      incomingUnsubscribers.set(desc.manifest.id, unsub);
      pluginUnsubscribers.push(unsub);
    } catch (err) {
      const code = sanitizeErrorCode(err);
      pluginFailures.set(`incoming:${desc.manifest.id}`, code);
      lastError = code;
      options.onError?.(err);
    }
  }

  // 6. Register each enabled incoming source with outgoing plugins
  for (const desc of incomingDescriptors) {
    if (!incomingInstances.has(desc.manifest.id)) {
      continue;
    }
    for (const [outgoingId, outgoingInstance] of outgoingInstances.entries()) {
      if (typeof outgoingInstance.registerSource === "function") {
        try {
          await outgoingInstance.registerSource({
            id: desc.manifest.id,
            displayName: desc.manifest.displayName,
            kind: desc.manifest.id,
          });
        } catch (err) {
          const code = sanitizeErrorCode(err);
          lastError = code;
          options.onError?.(err);
          console.error(
            `Failed to register incoming source "${desc.manifest.id}" on outgoing "${outgoingId}": ${code}`,
          );
        }
      }
    }
  }

  // 7. Wire ConnectorRouter
  router.configureRoutes(config.routes);
  router.ensureRouteMatrix(
    Array.from(incomingInstances.keys()),
    Array.from(outgoingInstances.keys()),
  );
  for (const [outgoingId, outgoingInstance] of outgoingInstances.entries()) {
    router.registerOutgoing(outgoingId, outgoingInstance);
  }
  for (const [incomingId, incomingInstance] of incomingInstances.entries()) {
    router.registerIncoming(incomingId, incomingInstance);
  }

  const unsubRouter = router.onRouteChanged(() => {
    if (!stopped) {
      emitState();
    }
  });

  // 8. Start outgoing plugins before incoming plugins so no startup events are missed
  for (const [outgoingId, outgoingInstance] of Array.from(outgoingInstances.entries())) {
    try {
      await outgoingInstance.start();
    } catch (err) {
      const code = sanitizeErrorCode(err);
      pluginFailures.set(`outgoing:${outgoingId}`, code);
      outgoingInstances.delete(outgoingId);
      router.unregisterOutgoing(outgoingId);
      try {
        outgoingUnsubscribers.get(outgoingId)?.();
      } catch {
        // Ignore unsubscribe error during failed-start cleanup
      }
      outgoingUnsubscribers.delete(outgoingId);
      await withBoundedTimeout(
        Promise.resolve().then(() => outgoingInstance.stop()),
        shutdownTimeoutMs,
      ).catch(() => {});
      lastError = code;
      options.onError?.(err);
    }
  }

  for (const [incomingId, incomingInstance] of Array.from(incomingInstances.entries())) {
    try {
      await incomingInstance.start();
    } catch (err) {
      const code = sanitizeErrorCode(err);
      pluginFailures.set(`incoming:${incomingId}`, code);
      incomingInstances.delete(incomingId);
      router.unregisterIncoming(incomingId);
      try {
        incomingUnsubscribers.get(incomingId)?.();
      } catch {
        // Ignore unsubscribe error during failed-start cleanup
      }
      incomingUnsubscribers.delete(incomingId);
      await withBoundedTimeout(
        Promise.resolve().then(() => incomingInstance.stop()),
        shutdownTimeoutMs,
      ).catch(() => {});
      lastError = code;
      options.onError?.(err);
    }
  }

  emitState();

  const requireIncomingFilters = (connectorId: string) => {
    const instance = incomingInstances.get(connectorId);
    if (!instance) {
      throw new Error(`Incoming connector "${connectorId}" is unavailable.`);
    }
    if (!instance.filters) {
      throw new Error(`Incoming connector "${connectorId}" does not support chat filters.`);
    }
    return instance.filters;
  };

  const userConfigPath = path.join(hostPaths.baseDir, "connectors.user.json");
  let addDestinationMutex = Promise.resolve();

  const withAddDestinationLock = async <T>(fn: () => Promise<T>): Promise<T> => {
    const prev = addDestinationMutex;
    let release!: () => void;
    addDestinationMutex = new Promise<void>((resolve) => {
      release = resolve;
    });
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  };

  const listDestinationCatalog = async (): Promise<readonly DestinationCatalogItem[]> => {
    if (stopped) {
      return [];
    }
    return outgoingDescriptors
      .filter((desc) => !desc.entry.enabled && !outgoingInstances.has(desc.manifest.id))
      .map((desc) => ({
        id: desc.manifest.id,
        package: desc.entry.package,
        displayName: desc.manifest.displayName,
        subtitle: desc.manifest.subtitle,
        platforms: [...desc.manifest.platforms],
        available: desc.available,
        unavailableReason: desc.unavailableReason,
        configSchema: desc.manifest.configSchema,
        defaultConfig: stripSecretConfigFields(
          desc.manifest.configSchema,
          desc.manifest.defaultConfig ?? {},
        ),
        currentConfig: stripSecretConfigFields(desc.manifest.configSchema, desc.resolvedConfig),
      }));
  };

  const addDestination = async (input: AddDestinationInput): Promise<AddDestinationResult> =>
    await withAddDestinationLock(async () => {
      if (stopped) {
        return {
          ok: false,
          state: getUiState(),
          errorCode: "host_stopped",
          errorMessage: "Messaging Connector host has stopped.",
        };
      }

      const descIndex = outgoingDescriptors.findIndex((d) => d.manifest.id === input.id);
      if (descIndex === -1) {
        return {
          ok: false,
          state: getUiState(),
          errorCode: "destination_not_found",
          errorMessage: `Unknown outgoing destination "${input.id}".`,
        };
      }

      const desc = outgoingDescriptors[descIndex]!;
      if (desc.entry.enabled || outgoingInstances.has(desc.manifest.id)) {
        return {
          ok: false,
          state: getUiState(),
          errorCode: "destination_already_enabled",
          errorMessage: `Destination "${desc.manifest.displayName}" is already enabled.`,
        };
      }

      if (!desc.available) {
        return {
          ok: false,
          state: getUiState(),
          errorCode: "destination_unavailable",
          errorMessage:
            desc.unavailableReason ??
            `Destination "${desc.manifest.displayName}" is unavailable on this platform.`,
        };
      }

      const validation = validateAndSplitDestinationConfig(
        desc.manifest.configSchema,
        input.config ?? {},
        desc.resolvedConfig,
      );
      if (!validation.ok) {
        return {
          ok: false,
          state: getUiState(),
          errorCode: validation.errorCode,
          errorMessage: validation.errorMessage,
        };
      }

      const pluginBaseDir = path.join(hostPaths.baseDir, "outgoing", desc.manifest.id);
      const pluginPaths = ensureAppDirectories(createDirectoryAppPaths(pluginBaseDir));
      const secretStore = getOrCreatePluginSecretStore("outgoing", desc.manifest.id, pluginPaths);

      const userConfigExisted = fs.existsSync(userConfigPath);
      const prevUserConfigRaw = userConfigExisted ? fs.readFileSync(userConfigPath, "utf8") : null;
      const routesFileExisted = fs.existsSync(routesFilePath);
      const prevRoutesRaw = routesFileExisted ? fs.readFileSync(routesFilePath, "utf8") : null;
      const prevSecretValues = new Map<string, string | null>();

      const prevEntry = {
        ...desc.entry,
        config: deepMergeRecords(desc.entry.config, {}),
      };
      const prevResolvedConfig = deepMergeRecords(desc.resolvedConfig, {});
      const prevDescriptor = desc;
      const priorRouteKeys = new Set(
        router.getRoutes().map((r) => `${r.incomingId}=>${r.outgoingId}`),
      );

      let createdInstance: OutgoingConnectorInstance | null = null;
      let createdUnsub: (() => void) | null = null;

      const rollbackAddDestination = async (): Promise<void> => {
        if (createdUnsub) {
          try {
            createdUnsub();
          } catch {
            // Ignore unsubscribe errors during rollback
          }
          const idx = pluginUnsubscribers.indexOf(createdUnsub);
          if (idx !== -1) {
            pluginUnsubscribers.splice(idx, 1);
          }
          createdUnsub = null;
        }
        outgoingUnsubscribers.delete(desc.manifest.id);
        outgoingInstances.delete(desc.manifest.id);
        router.unregisterOutgoing(desc.manifest.id);
        for (const r of router.getRoutes()) {
          if (
            r.outgoingId === desc.manifest.id &&
            !priorRouteKeys.has(`${r.incomingId}=>${r.outgoingId}`)
          ) {
            router.removeRoute(r.incomingId, r.outgoingId);
          }
        }
        outgoingDescriptors[descIndex] = prevDescriptor;
        prevDescriptor.entry = prevEntry;
        prevDescriptor.resolvedConfig = prevResolvedConfig;

        if (createdInstance) {
          const toStop = createdInstance;
          createdInstance = null;
          await withBoundedTimeout(
            Promise.resolve().then(() => toStop.stop()),
            shutdownTimeoutMs,
          ).catch(() => {});
        }

        try {
          if (userConfigExisted && prevUserConfigRaw !== null) {
            writeFileAtomic(userConfigPath, prevUserConfigRaw);
          } else if (!userConfigExisted && fs.existsSync(userConfigPath)) {
            fs.rmSync(userConfigPath, { force: true });
          }
        } catch {
          // Best-effort config rollback
        }

        try {
          if (routesFileExisted && prevRoutesRaw !== null) {
            writeFileAtomic(routesFilePath, prevRoutesRaw);
          } else if (!routesFileExisted && fs.existsSync(routesFilePath)) {
            fs.rmSync(routesFilePath, { force: true });
          }
        } catch {
          // Best-effort routes rollback
        }

        for (const [storeKey, prevVal] of prevSecretValues.entries()) {
          try {
            if (prevVal === null) {
              await secretStore.deleteSecret(storeKey);
            } else {
              await secretStore.setSecret(storeKey, prevVal);
            }
          } catch {
            // Best-effort secret rollback
          }
        }
      };

      try {
        // 1. Store all secret/password fields encrypted via SecretStore (never in connectors.user.json)
        for (const [fieldKey, secretValue] of Object.entries(validation.secretFields)) {
          const storeKey = getDestinationConfigSecretKey(fieldKey);
          prevSecretValues.set(storeKey, await secretStore.getSecret(storeKey));
          await secretStore.setSecret(storeKey, secretValue);
        }

        // 2. Persist non-secret config + enabled: true atomically to connectors.user.json
        const existingOverrides = loadUserConfigOverrides(userConfigPath);
        const existingOutgoing = (existingOverrides.outgoing ?? []).filter(
          (entry) => entry.id !== desc.manifest.id,
        );
        const nextOverrides: ConnectorAppConfigOverride = {
          ...existingOverrides,
          outgoing: [
            ...existingOutgoing,
            {
              id: desc.manifest.id,
              enabled: true,
              config: validation.nonSecretConfig,
            },
          ],
        };
        saveUserConfigOverrides(userConfigPath, nextOverrides);

        // 3. Hot-load plugin via PluginLoader
        const reloaded = await loader.loadPlugin(
          {
            id: desc.entry.id,
            package: desc.entry.package,
            enabled: true,
            config: validation.nonSecretConfig,
          },
          "outgoing",
          platformKind,
        );

        const ctx = await createPluginContext(
          "outgoing",
          desc.manifest.id,
          reloaded.resolvedConfig,
          reloaded.manifest.configSchema,
        );
        createdInstance = await reloaded.plugin.create(ctx);

        // 4. Register all active incoming sources before start()
        if (typeof createdInstance.registerSource === "function") {
          for (const inDesc of incomingDescriptors) {
            if (!incomingInstances.has(inDesc.manifest.id)) {
              continue;
            }
            await createdInstance.registerSource({
              id: inDesc.manifest.id,
              displayName: inDesc.manifest.displayName,
              kind: inDesc.manifest.id,
            });
          }
        }

        // 5. Start newly enabled destination plugin
        await createdInstance.start();

        if (stopped) {
          await rollbackAddDestination();
          return {
            ok: false,
            state: getUiState(),
            errorCode: "host_stopped",
            errorMessage: "Messaging Connector host stopped while adding destination.",
          };
        }

        createdUnsub = createdInstance.onStateChanged(() => emitState());
        outgoingInstances.set(desc.manifest.id, createdInstance);
        outgoingUnsubscribers.set(desc.manifest.id, createdUnsub);
        pluginUnsubscribers.push(createdUnsub);
        pluginFailures.delete(`outgoing:${desc.manifest.id}`);
        outgoingDescriptors[descIndex] = reloaded;

        // 6. Wire into ConnectorRouter and ensure enabled routes for active incoming sources
        router.registerOutgoing(desc.manifest.id, createdInstance);
        router.ensureRouteMatrix(
          Array.from(incomingInstances.keys()),
          [desc.manifest.id],
          true,
        );
        if (incomingInstances.size > 0) {
          savePersistedRoutes(
            routesFilePath,
            router.getRoutes().map((r) => ({
              incomingId: r.incomingId,
              outgoingId: r.outgoingId,
              enabled: r.enabled,
            })),
          );
        }

        lastError = null;
        emitState();
        return {
          ok: true,
          state: getUiState(),
        };
      } catch (err) {
        const code = sanitizeErrorCode(err);
        await rollbackAddDestination();
        options.onError?.(err);
        return {
          ok: false,
          state: getUiState(),
          errorCode: code,
          errorMessage: err instanceof Error ? err.message : code,
        };
      }
    });

  return {
    acquired: true,
    shell,
    adapters,
    getUiState,
    onStateChanged: (listener) => {
      stateListeners.add(listener);
      return () => stateListeners.delete(listener);
    },
    setWindowOpener: (opener) => {
      windowOpener = opener;
    },
    invokeAction,
    filters: {
      setMode: async (connectorId, mode) => {
        if (stopped) {
          return getUiState();
        }
        await requireIncomingFilters(connectorId).setFilterMode(mode);
        emitState();
        return getUiState();
      },
      toggleExcluded: async (connectorId, externalId, excluded) => {
        if (stopped) {
          return getUiState();
        }
        await requireIncomingFilters(connectorId).toggleChatExcluded(externalId, excluded);
        emitState();
        return getUiState();
      },
      toggleAttachments: async (connectorId, externalId, enabled) => {
        if (stopped) {
          return getUiState();
        }
        await requireIncomingFilters(connectorId).toggleChatAttachments(externalId, enabled);
        emitState();
        return getUiState();
      },
      refreshChats: async (connectorId) => {
        if (stopped) {
          return getUiState();
        }
        await requireIncomingFilters(connectorId).refreshChats();
        emitState();
        return getUiState();
      },
    },
    routes: {
      setEnabled: async (incomingId, outgoingId, enabled) => {
        if (stopped) {
          return getUiState();
        }
        router.setRouteEnabled(incomingId, outgoingId, enabled);
        savePersistedRoutes(
          routesFilePath,
          router.getRoutes().map((r) => ({
            incomingId: r.incomingId,
            outgoingId: r.outgoingId,
            enabled: r.enabled,
          })),
        );
        emitState();
        return getUiState();
      },
    },
    destinations: {
      listCatalog: listDestinationCatalog,
      addDestination,
    },
    checkForUpdates: async () => {
      if (stopped) {
        return getUiState();
      }
      try {
        await adapters.updater.checkForUpdates();
        if (!stopped) {
          lastError = null;
        }
      } catch (err) {
        if (!stopped) {
          lastError = sanitizeErrorCode(err);
        }
      }
      emitState();
      return getUiState();
    },
    downloadAndInstallUpdate: async () => {
      if (stopped) {
        return getUiState();
      }
      try {
        await adapters.updater.downloadAndInstall?.();
        if (!stopped) {
          lastError = null;
        }
      } catch (err) {
        if (!stopped) {
          lastError = sanitizeErrorCode(err);
        }
      }
      emitState();
      return getUiState();
    },
    quitAndInstallUpdate: () => {
      adapters.updater.quitAndInstall();
    },
    exportDiagnostics: async (scope: DesktopDiagnosticsScope = "all") => {
      const exportedAtIso = new Date().toISOString();
      const incoming: Record<string, SanitizedDiagnosticsSnapshot> = {};
      const outgoing: Record<string, SanitizedDiagnosticsSnapshot> = {};

      if (scope === "all") {
        for (const [id, instance] of incomingInstances.entries()) {
          if (typeof instance.exportDiagnostics === "function") {
            incoming[id] = await instance.exportDiagnostics();
          }
        }
        for (const [id, instance] of outgoingInstances.entries()) {
          if (typeof instance.exportDiagnostics === "function") {
            outgoing[id] = await instance.exportDiagnostics();
          }
        }
      } else if (scope.startsWith("incoming:")) {
        const id = scope.slice("incoming:".length);
        const instance = incomingInstances.get(id);
        if (!instance || typeof instance.exportDiagnostics !== "function") {
          throw new Error(`Diagnostics unavailable for incoming connector "${id}".`);
        }
        incoming[id] = await instance.exportDiagnostics();
      } else if (scope.startsWith("outgoing:")) {
        const id = scope.slice("outgoing:".length);
        const instance = outgoingInstances.get(id);
        if (!instance || typeof instance.exportDiagnostics !== "function") {
          throw new Error(`Diagnostics unavailable for outgoing connector "${id}".`);
        }
        outgoing[id] = await instance.exportDiagnostics();
      } else {
        throw new Error(`Unsupported diagnostics scope "${scope}".`);
      }

      const snapshot: ExportDesktopDiagnosticsResult["snapshot"] = {
        appName,
        appVersion,
        platform: platformKind,
        exportedAtIso,
        incoming,
        outgoing,
      };
      const safeScope = scope.replace(/[^a-zA-Z0-9_-]/g, "-") || "all";
      const fileName = `diagnostics-${safeScope}-${Date.now()}.json`;
      const filePath = path.join(hostPaths.diagnosticsDir, fileName);
      fs.writeFileSync(filePath, `${JSON.stringify(snapshot, null, 2)}\n`, "utf8");
      return {
        scope,
        filePath,
        snapshot,
      };
    },
    stop: async () => {
      if (stopped) {
        return;
      }
      stopped = true;
      unsubUpdater();
      unsubRouter();
      for (const unsub of pluginUnsubscribers.splice(0)) {
        try {
          unsub();
        } catch (err) {
          options.onError?.(err);
        }
      }

      // Shutdown order (SPEC.md Gap 4):
      // 1. Stop incoming plugins (bounded timeout, synchronous throw isolated)
      await Promise.allSettled(
        Array.from(incomingInstances.entries(), ([id, instance]) =>
          withBoundedTimeout(
            Promise.resolve().then(() => instance.stop()),
            shutdownTimeoutMs,
            () => {
              console.warn(`[${id}] incoming_stop_timeout`);
            },
          ),
        ),
      );

      // 2. Flush & stop ConnectorRouter
      try {
        await router.flushAndStop(shutdownTimeoutMs);
      } catch (err) {
        options.onError?.(err);
      }

      // 3. Stop outgoing plugins (bounded timeout, synchronous throw isolated)
      await Promise.allSettled(
        Array.from(outgoingInstances.entries(), ([id, instance]) =>
          withBoundedTimeout(
            Promise.resolve().then(() => instance.stop()),
            shutdownTimeoutMs,
            () => {
              console.warn(`[${id}] outgoing_stop_timeout`);
            },
          ),
        ),
      );

      // 4. Dispose shell (tray + single-instance lock release)
      shell?.dispose();
    },
  };
}
