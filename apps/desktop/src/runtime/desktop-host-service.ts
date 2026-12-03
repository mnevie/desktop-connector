import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  startTextingConnectorService,
  type TextingConnectorServiceHandle,
  type TextingConnectorServiceOptions,
} from "@mnevie/channel-texting";
import {
  startWhatsAppConnectorService,
  type WhatsAppConnectorServiceHandle,
  type WhatsAppConnectorServiceOptions,
} from "@mnevie/channel-whatsapp";
import { sanitizeErrorCode } from "@mnevie/connector-kit/diagnostics";
import {
  ElectronAutoUpdaterAdapter,
  ElectronSafeStorageSecretStore,
  createDirectoryAppPaths,
  createElectronPlatformAdapters,
  createInMemorySecretStore,
  getPlatformInfo,
  getPlatformKind,
  isElectronRuntime,
  whenElectronReady,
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
  DesktopControlUiState,
  DesktopDiagnosticsScope,
  DesktopNavView,
  ExportDesktopDiagnosticsResult,
} from "../ui/ipc-types.js";

export const DESKTOP_CONNECTOR_APP_NAME = "Mnevie Connector" as const;
export const DESKTOP_CONNECTOR_APP_ID = "com.mnevie.desktop-connector" as const;
export const DESKTOP_CONNECTOR_VERSION = "0.1.0" as const;
export const DEFAULT_DESKTOP_UPDATE_FEED_URL =
  "https://github.com/mnevie/desktop-connector/releases/latest/download" as const;
export const WEB_CHANNEL_SETTINGS_URL =
  "https://mnevie.com/settings/whatsapp-channels" as const;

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
  textingSecretStore?: SecretStore;
  whatsappSecretStore?: SecretStore;
  textingOptions?: Omit<TextingConnectorServiceOptions, "userDataDir" | "adapters" | "secretStore">;
  whatsappOptions?: Omit<WhatsAppConnectorServiceOptions, "userDataDir" | "adapters" | "secretStore">;
  enableTexting?: boolean;
  enableWhatsApp?: boolean;
  onOpenControlWindow?: (view?: DesktopNavView) => Promise<void> | void;
  onError?: (err: unknown) => void;
}

export interface DesktopHostServiceHandle {
  readonly acquired: boolean;
  readonly shell: ConnectorShell | null;
  readonly adapters: PlatformAdapters | null;
  readonly texting: TextingConnectorServiceHandle | null;
  readonly whatsapp: WhatsAppConnectorServiceHandle | null;
  getUiState(): DesktopControlUiState;
  onStateChanged(listener: (state: DesktopControlUiState) => void): () => void;
  setWindowOpener(opener: (view?: DesktopNavView) => Promise<void> | void): void;
  checkForUpdates(): Promise<DesktopControlUiState>;
  downloadAndInstallUpdate(): Promise<DesktopControlUiState>;
  quitAndInstallUpdate(): void;
  exportDiagnostics(scope?: DesktopDiagnosticsScope): Promise<ExportDesktopDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;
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

/**
 * Wraps host PlatformAdapters for a single channel driver so the driver does not
 * claim its own tray icon, single-instance lock, login item, or auto-updater.
 * Each channel still gets its own isolated `AppPaths` and `SecretStore`.
 */
export function createHeadlessChannelAdapters(
  hostAdapters: PlatformAdapters,
  channelDir: string,
  channelSecretStore?: SecretStore,
): PlatformAdapters {
  const channelPaths = createDirectoryAppPaths(channelDir);
  return {
    info: hostAdapters.info,
    paths: channelPaths,
    secretStore:
      channelSecretStore ??
      (isElectronRuntime()
        ? new ElectronSafeStorageSecretStore({ secretsDir: channelPaths.secretsDir })
        : createInMemorySecretStore()),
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
    notifications: hostAdapters.notifications,
    permissions: hostAdapters.permissions,
    updater: createNoopUpdater(),
    openExternalUrl: (url) => hostAdapters.openExternalUrl(url),
    acquireSingleInstanceLock: () => ({
      acquired: true,
      release: () => {},
    }),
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

function computeAggregateShellStatus(
  texting: TextingConnectorServiceHandle | null,
  whatsapp: WhatsAppConnectorServiceHandle | null,
): ConnectorShellStatus {
  const statuses: ConnectorShellStatus[] = [];
  if (texting) statuses.push(texting.getUiState().shellStatus);
  if (whatsapp) statuses.push(whatsapp.getUiState().shellStatus);

  if (statuses.includes("update_required")) return "update_required";
  if (statuses.includes("requires_reconnect")) return "requires_reconnect";
  if (statuses.includes("takeover_displaced")) return "takeover_displaced";
  if (statuses.includes("connected")) return "connected";
  if (statuses.includes("reconnecting")) return "reconnecting";
  if (statuses.includes("paused")) return "paused";
  return "disconnected";
}

export async function startDesktopHostService(
  options: DesktopHostServiceOptions = {},
): Promise<DesktopHostServiceHandle> {
  const appName = options.appName ?? DESKTOP_CONNECTOR_APP_NAME;
  const appVersion = options.appVersion ?? DESKTOP_CONNECTOR_VERSION;
  const platformKind = options.platformKind ?? getPlatformKind();

  const inElectron = isElectronRuntime();
  if (inElectron && !options.adapters) {
    await whenElectronReady();
  }

  let adapters: PlatformAdapters;
  if (options.adapters) {
    adapters = options.adapters;
  } else if (inElectron) {
    adapters = createElectronPlatformAdapters({
      appSubdir: "mnevie-desktop-connector",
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
      options.userDataDir ?? path.join(process.cwd(), ".data", "mnevie-desktop-connector"),
      platformKind,
    );
  }

  const baseDir = options.userDataDir ?? adapters.paths.baseDir;
  const hostPaths = createDirectoryAppPaths(baseDir);
  fs.mkdirSync(hostPaths.baseDir, { recursive: true });
  fs.mkdirSync(hostPaths.diagnosticsDir, { recursive: true });

  const stateListeners = new Set<(state: DesktopControlUiState) => void>();
  let updaterStatus: UpdaterStatusEvent = { state: "idle" };
  let lastError: string | null = null;
  let windowOpener = options.onOpenControlWindow;

  let textingHandle: TextingConnectorServiceHandle | null = null;
  let whatsappHandle: WhatsAppConnectorServiceHandle | null = null;
  let shell: ConnectorShell | null = null;

  const getUiState = (): DesktopControlUiState => ({
    appName,
    appVersion,
    platform: platformKind,
    updaterStatus,
    texting: textingHandle
      ? {
          available: true,
          unavailableReason: null,
          state: textingHandle.getUiState(),
        }
      : {
          available: false,
          unavailableReason:
            platformKind === "macos"
              ? "Apple Messages driver is disabled."
              : "Apple Messages requires macOS (~/Library/Messages/chat.db).",
          state: null,
        },
    whatsapp: whatsappHandle
      ? {
          available: true,
          unavailableReason: null,
          state: whatsappHandle.getUiState(),
        }
      : {
          available: false,
          unavailableReason: "WhatsApp driver is disabled.",
          state: null,
        },
    lastError,
  });

  const emitState = (): void => {
    const snapshot = getUiState();
    for (const listener of stateListeners) {
      try {
        listener(snapshot);
      } catch (err) {
        options.onError?.(err);
      }
    }
    if (shell) {
      const aggregateStatus = computeAggregateShellStatus(textingHandle, whatsappHandle);
      const queuedEvents =
        (textingHandle?.getUiState().queuedEvents ?? 0) +
        (whatsappHandle?.getUiState().queuedEvents ?? 0);
      const queueAgeSec = Math.max(
        textingHandle?.getUiState().queueAgeSec ?? 0,
        whatsappHandle?.getUiState().queueAgeSec ?? 0,
      );
      void shell.setState({
        status: aggregateStatus,
        queuedEvents,
        queueAgeSec,
      });
    }
  };

  const buildTrayMenuItems = (): TrayMenuItem[] => {
    const items: TrayMenuItem[] = [];
    if (textingHandle) {
      const ts = textingHandle.getUiState();
      items.push({
        id: "texting-status",
        label: `Apple Messages: ${ts.shellStatus} (${ts.queuedEvents} queued)`,
        enabled: false,
      });
      items.push({
        id: "texting-toggle-pause",
        label: ts.syncSettings.localCapturePaused
          ? "Resume Apple Messages"
          : "Pause Apple Messages",
        click: async () => {
          if (ts.syncSettings.localCapturePaused) {
            await textingHandle?.resumeCapture();
          } else {
            await textingHandle?.pauseCapture();
          }
        },
      });
    }
    if (whatsappHandle) {
      const ws = whatsappHandle.getUiState();
      items.push({
        id: "wa-status",
        label: `WhatsApp: ${ws.shellStatus} (${ws.queuedEvents} queued)`,
        enabled: false,
      });
      items.push({
        id: "wa-toggle-pause",
        label: ws.syncSettings.localCapturePaused ? "Resume WhatsApp" : "Pause WhatsApp",
        click: async () => {
          if (ws.syncSettings.localCapturePaused) {
            await whatsappHandle?.resumeCapture();
          } else {
            await whatsappHandle?.pauseCapture();
          }
        },
      });
    }
    items.push({ type: "separator" });
    items.push({
      id: "open-overview",
      label: `Open ${appName}`,
      click: async () => {
        await windowOpener?.("overview");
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
        await windowOpener?.("overview");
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
      texting: null,
      whatsapp: null,
      getUiState,
      onStateChanged: (listener) => {
        stateListeners.add(listener);
        return () => stateListeners.delete(listener);
      },
      setWindowOpener: (opener) => {
        windowOpener = opener;
      },
      checkForUpdates: async () => getUiState(),
      downloadAndInstallUpdate: async () => getUiState(),
      quitAndInstallUpdate: () => {},
      exportDiagnostics: async () => {
        throw new Error("Desktop connector instance lock not acquired.");
      },
      openWebChannelSettings: async () => {},
      stop: async () => {},
    };
  }

  const unsubUpdater = adapters.updater.onStatus((evt) => {
    updaterStatus = evt;
    emitState();
  });

  const shouldEnableTexting = options.enableTexting ?? platformKind === "macos";
  const shouldEnableWhatsApp = options.enableWhatsApp ?? true;

  if (shouldEnableTexting) {
    const textingDir = path.join(baseDir, "channels", "texting");
    const textingAdapters = createHeadlessChannelAdapters(
      adapters,
      textingDir,
      options.textingSecretStore,
    );
    textingHandle = await startTextingConnectorService({
      ...options.textingOptions,
      appName: `${appName} (Apple Messages)`,
      userDataDir: textingDir,
      adapters: textingAdapters,
      secretStore: textingAdapters.secretStore,
      onOpenControlWindow: (tab) => {
        const mapped: DesktopNavView = tab === "chats" ? "texting-filters" : "texting";
        return windowOpener?.(mapped);
      },
      onError: options.onError,
    });
    textingHandle.onStateChanged(() => emitState());
  }

  if (shouldEnableWhatsApp) {
    const waDir = path.join(baseDir, "channels", "whatsapp");
    const waAdapters = createHeadlessChannelAdapters(
      adapters,
      waDir,
      options.whatsappSecretStore,
    );
    whatsappHandle = await startWhatsAppConnectorService({
      ...options.whatsappOptions,
      appName: `${appName} (WhatsApp)`,
      userDataDir: waDir,
      adapters: waAdapters,
      secretStore: waAdapters.secretStore,
      onOpenControlWindow: (tab) => {
        const mapped: DesktopNavView = tab === "chats" ? "whatsapp-filters" : "whatsapp";
        return windowOpener?.(mapped);
      },
      onError: options.onError,
    });
    whatsappHandle.onStateChanged(() => emitState());
  }

  emitState();

  return {
    acquired: true,
    shell,
    adapters,
    texting: textingHandle,
    whatsapp: whatsappHandle,
    getUiState,
    onStateChanged: (listener) => {
      stateListeners.add(listener);
      return () => stateListeners.delete(listener);
    },
    setWindowOpener: (opener) => {
      windowOpener = opener;
    },
    checkForUpdates: async () => {
      try {
        await adapters.updater.checkForUpdates();
        lastError = null;
      } catch (err) {
        lastError = sanitizeErrorCode(err);
      }
      emitState();
      return getUiState();
    },
    downloadAndInstallUpdate: async () => {
      try {
        await adapters.updater.downloadAndInstall?.();
        lastError = null;
      } catch (err) {
        lastError = sanitizeErrorCode(err);
      }
      emitState();
      return getUiState();
    },
    quitAndInstallUpdate: () => {
      adapters.updater.quitAndInstall();
    },
    exportDiagnostics: async (scope: DesktopDiagnosticsScope = "all") => {
      const exportedAtIso = new Date().toISOString();
      const channels: ExportDesktopDiagnosticsResult["snapshot"]["channels"] = {};
      if ((scope === "all" || scope === "texting") && textingHandle) {
        const res = await textingHandle.exportDiagnostics();
        channels.texting = res.snapshot;
      }
      if ((scope === "all" || scope === "whatsapp") && whatsappHandle) {
        const res = await whatsappHandle.exportDiagnostics();
        channels.whatsapp = res.snapshot;
      }
      const snapshot: ExportDesktopDiagnosticsResult["snapshot"] = {
        appName,
        appVersion,
        platform: platformKind,
        exportedAtIso,
        channels,
      };
      const fileName = `diagnostics-${scope}-${Date.now()}.json`;
      const filePath = path.join(hostPaths.diagnosticsDir, fileName);
      fs.writeFileSync(filePath, `${JSON.stringify(snapshot, null, 2)}\n`, "utf8");
      return {
        scope,
        filePath,
        snapshot,
      };
    },
    openWebChannelSettings: async () => {
      await adapters.openExternalUrl(WEB_CHANNEL_SETTINGS_URL);
    },
    stop: async () => {
      unsubUpdater();
      await Promise.allSettled([
        textingHandle?.stop(),
        whatsappHandle?.stop(),
      ]);
      shell?.dispose();
    },
  };
}
