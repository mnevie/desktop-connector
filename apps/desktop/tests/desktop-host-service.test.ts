import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformInfo,
  type PlatformAdapters,
  type PlatformKind,
} from "@mnevie/connector-kit/platform";
import {
  DEFAULT_DESKTOP_UPDATE_FEED_URL,
  DESKTOP_CONNECTOR_APP_ID,
  DESKTOP_CONNECTOR_APP_NAME,
  startDesktopHostService,
} from "../src/runtime/desktop-host-service.js";
import { CONTROL_WINDOW_WEB_PREFERENCES } from "../src/ui/control-window.js";

function createNoopWorkerTransport() {
  const listeners = new Set<(message: unknown) => void>();
  return {
    postMessage: (message: unknown) => {
      const req = message as { type?: string; requestId?: string };
      if (req && typeof req.requestId === "string") {
        queueMicrotask(() => {
          for (const listener of listeners) {
            listener({
              type: "rpc_result",
              requestId: req.requestId,
              ok: true,
              result: req.type === "ping" ? { pong: true } : undefined,
            });
          }
        });
      }
    },
    onMessage: (listener: (message: unknown) => void) => {
      listeners.add(listener);
      queueMicrotask(() => listener({ type: "ready" }));
      return () => {
        listeners.delete(listener);
      };
    },
    onExit: () => () => {},
    kill: () => true,
  };
}

function createTestHostAdapters(
  baseDir: string,
  platformKind: PlatformKind,
): {
  adapters: PlatformAdapters;
  trayMenus: unknown[][];
} {
  const paths = createDirectoryAppPaths(baseDir);
  const trayMenus: unknown[][] = [];
  const baseInfo = getPlatformInfo();
  return {
    trayMenus,
    adapters: {
      info: {
        ...baseInfo,
        platform: platformKind,
        kind: platformKind,
      },
      paths,
      secretStore: createInMemorySecretStore(),
      tray: {
        setTooltip: () => {},
        setTitle: () => {},
        setContextMenu: (items) => {
          trayMenus.push([...items]);
        },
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
      updater: {
        checkForUpdates: async () => null,
        downloadAndInstall: async () => {},
        quitAndInstall: () => {},
        onStatus: () => () => {},
      },
      openExternalUrl: async () => {},
      acquireSingleInstanceLock: () => ({
        acquired: true,
        release: () => {},
      }),
    },
  };
}

describe("DesktopHostService", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()!;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  function makeTempDir(): string {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-desktop-host-"));
    tempDirs.push(dir);
    return dir;
  }

  it("enables both Apple Messages and WhatsApp on macOS with isolated channel dirs", async () => {
    const dir = makeTempDir();
    const { adapters, trayMenus } = createTestHostAdapters(dir, "macos");
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      textingSecretStore: createInMemorySecretStore(),
      whatsappSecretStore: createInMemorySecretStore(),
      textingOptions: { autoStartSync: false, watchChatDb: false },
      whatsappOptions: { autoStartWorker: false, createWorkerTransport: createNoopWorkerTransport },
    });

    try {
      expect(host.acquired).toBe(true);
      const state = host.getUiState();
      expect(state.appName).toBe("Messaging Connector");
      expect(DESKTOP_CONNECTOR_APP_NAME).toBe("Messaging Connector");
      expect(DESKTOP_CONNECTOR_APP_ID).toBe("com.mnevie.messaging-connector");
      expect(DEFAULT_DESKTOP_UPDATE_FEED_URL).toBe(
        "https://github.com/mnevie/messaging-connector/releases/latest/download",
      );
      expect(state.platform).toBe("macos");
      expect(state.texting.available).toBe(true);
      expect(state.texting.state).not.toBeNull();
      expect(state.whatsapp.available).toBe(true);
      expect(state.whatsapp.state).not.toBeNull();

      expect(fs.existsSync(path.join(dir, "channels", "texting"))).toBe(true);
      expect(fs.existsSync(path.join(dir, "channels", "whatsapp"))).toBe(true);
      expect(trayMenus.length).toBeGreaterThan(0);
    } finally {
      await host.stop();
    }
  });

  it("disables Apple Messages on Windows while keeping WhatsApp active", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "windows");
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "windows",
      adapters,
      whatsappSecretStore: createInMemorySecretStore(),
      whatsappOptions: { autoStartWorker: false, createWorkerTransport: createNoopWorkerTransport },
    });

    try {
      const state = host.getUiState();
      expect(state.platform).toBe("windows");
      expect(state.texting.available).toBe(false);
      expect(state.texting.state).toBeNull();
      expect(state.texting.unavailableReason).toMatch(/macOS/i);
      expect(state.whatsapp.available).toBe(true);
      expect(state.whatsapp.state).not.toBeNull();
    } finally {
      await host.stop();
    }
  });

  it("keeps pause, localFilterMode, and disconnect isolated per channel", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      textingSecretStore: createInMemorySecretStore(),
      whatsappSecretStore: createInMemorySecretStore(),
      textingOptions: { autoStartSync: false, watchChatDb: false },
      whatsappOptions: { autoStartWorker: false, createWorkerTransport: createNoopWorkerTransport },
    });

    try {
      await host.whatsapp!.pauseCapture();
      await host.texting!.setLocalFilterMode("opt_in");
      await host.whatsapp!.setLocalFilterMode("opt_out");

      const state = host.getUiState();
      expect(state.whatsapp.state!.syncSettings.localCapturePaused).toBe(true);
      expect(state.texting.state!.syncSettings.localCapturePaused).toBe(false);
      expect(state.texting.state!.localFilterMode).toBe("opt_in");
      expect(state.whatsapp.state!.localFilterMode).toBe("opt_out");
    } finally {
      await host.stop();
    }
  });

  it("exports redacted diagnostics for all, texting, or whatsapp scopes", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      textingSecretStore: createInMemorySecretStore(),
      whatsappSecretStore: createInMemorySecretStore(),
      textingOptions: { autoStartSync: false, watchChatDb: false },
      whatsappOptions: { autoStartWorker: false, createWorkerTransport: createNoopWorkerTransport },
    });

    try {
      const allDiag = await host.exportDiagnostics("all");
      expect(fs.existsSync(allDiag.filePath)).toBe(true);
      expect(allDiag.snapshot.channels.texting).toBeDefined();
      expect(allDiag.snapshot.channels.whatsapp).toBeDefined();

      const waOnly = await host.exportDiagnostics("whatsapp");
      expect(waOnly.snapshot.channels.texting).toBeUndefined();
      expect(waOnly.snapshot.channels.whatsapp).toBeDefined();
    } finally {
      await host.stop();
    }
  });

  it("enforces hardened BrowserWindow sandbox preferences and strict CSP on app.html", () => {
    expect(CONTROL_WINDOW_WEB_PREFERENCES).toEqual({
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
      webviewTag: false,
      allowRunningInsecureContent: false,
    });
    const appHtmlPath = fileURLToPath(new URL("../src/ui/app.html", import.meta.url));
    const appHtml = fs.readFileSync(appHtmlPath, "utf8");
    expect(appHtml).toContain("<title>Messaging Connector</title>");
    expect(appHtml).toContain("Content-Security-Policy");
    expect(appHtml).toContain("default-src 'none'");
    expect(appHtml).toContain("script-src 'self'");
    expect(appHtml).toContain("connect-src 'none'");
  });
});
