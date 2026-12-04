import assert from "node:assert/strict";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { app, BrowserWindow } from "electron";
import { INGESTION_SCHEMA_VERSION } from "@mnevie/ingestion-protocol";
import {
  BaileysWorkerBridge,
  EncryptedSignalStore,
  createElectronUtilityProcessTransport,
  serializeWithBufferJson,
} from "@mnevie/incoming-whatsapp";
import {
  EncryptedGoogleMessagesSessionStore,
  GoogleMessagesWorkerBridge,
  createElectronGoogleMessagesTransport,
} from "@mnevie/incoming-google-messages";
import { createContentFreeCrashReporter } from "@mnevie/connector-kit/diagnostics";
import {
  ElectronSafeStorageSecretStore,
  SecretStoreUnavailableError,
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformKind,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import {
  DESKTOP_CONNECTOR_APP_ID,
  DESKTOP_CONNECTOR_APP_NAME,
  DESKTOP_CONNECTOR_VERSION,
  startDesktopHostService,
  type DesktopHostServiceHandle,
} from "./runtime/desktop-host-service.js";
import {
  CONTROL_WINDOW_WEB_PREFERENCES,
  createControlWindowController,
  resolveControlWindowAssetPaths,
} from "./ui/control-window.js";

async function runDesktopElectronSmoke(): Promise<{
  ok: true;
  app: typeof DESKTOP_CONNECTOR_APP_NAME;
  platform: string;
  electron: string | undefined;
  protocolVersion: typeof INGESTION_SCHEMA_VERSION;
  safeStorageAvailable: boolean;
  signalStoreOk: boolean;
  utilityProcessOk: boolean;
  googleMessagesOk: boolean;
  uiSandboxOk: boolean;
  hostServiceOk: boolean;
}> {
  const tempDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-desktop-smoke-"));
  try {
    const paths = createDirectoryAppPaths(tempDir);
    const osSecretStore = new ElectronSafeStorageSecretStore({
      secretsDir: paths.secretsDir,
    });

    let safeStorageAvailable = false;
    try {
      await osSecretStore.setSecret("desktop_smoke_key", "desktop_smoke_val");
      assert.equal(await osSecretStore.getSecret("desktop_smoke_key"), "desktop_smoke_val");
      await osSecretStore.clearAll();
      safeStorageAvailable = true;
    } catch (err) {
      if (!(err instanceof SecretStoreUnavailableError)) {
        throw err;
      }
      safeStorageAvailable = false;
    }

    const secretStore = safeStorageAvailable ? osSecretStore : createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({
      dbPath: paths.dbPath,
      secretStore,
    });
    try {
      const signalStore = await EncryptedSignalStore.open({
        store,
        secretStore,
      });
      try {
        const batchRes = signalStore.setKeysJsonBatched([
          {
            category: "pre-key",
            id: "smoke-1",
            valueJson: serializeWithBufferJson({
              public: Buffer.from("pub-smoke"),
              private: Buffer.from("priv-smoke"),
            }),
          },
        ]);
        assert.equal(batchRes.written, 1);
      } finally {
        signalStore.close();
      }
    } finally {
      store.close();
    }

    // Verify Baileys ESM utilityProcess worker launch and ping round-trip.
    const bridge = new BaileysWorkerBridge({
      transport: createElectronUtilityProcessTransport({
        serviceName: "mnevie-desktop-baileys-smoke",
      }),
      handlers: {
        onKeysGet: () => ({}),
        onKeysSet: () => {},
        onCredsUpdate: () => {},
      },
    });
    try {
      await bridge.waitUntilReady(10_000);
      const pingOk = await bridge.ping();
      assert.equal(pingOk, true);
    } finally {
      bridge.dispose();
    }

    // Verify EncryptedGoogleMessagesSessionStore + GoogleMessagesWorkerBridge utilityProcess round-trip.
    const gmsgPaths = createDirectoryAppPaths(path.join(tempDir, "gmessages-smoke"));
    fs.mkdirSync(path.dirname(gmsgPaths.dbPath), { recursive: true, mode: 0o700 });
    const gmsgSecretStore = safeStorageAvailable
      ? new ElectronSafeStorageSecretStore({ secretsDir: gmsgPaths.secretsDir })
      : createInMemorySecretStore();
    const gmsgStore = await EncryptedConnectorStore.open({
      dbPath: gmsgPaths.dbPath,
      secretStore: gmsgSecretStore,
    });
    try {
      const gmsgSessionStore = await EncryptedGoogleMessagesSessionStore.open({
        store: gmsgStore,
        secretStore: gmsgSecretStore,
      });
      try {
        gmsgSessionStore.saveSession({
          pairKey: "smoke-pair-key",
          sessionToken: "smoke-session-token",
          deviceId: "smoke-device-id",
          mobileId: "smoke-mobile-id",
          pairedAtIso: "2026-12-04T00:00:00.000Z",
        });
        assert.equal(gmsgSessionStore.hasSession(), true);
        assert.equal(gmsgSessionStore.loadSession()?.deviceId, "smoke-device-id");
      } finally {
        gmsgSessionStore.close();
      }
    } finally {
      gmsgStore.close();
    }

    const gmsgBridge = new GoogleMessagesWorkerBridge({
      transport: createElectronGoogleMessagesTransport({
        serviceName: "mnevie-desktop-gmessages-smoke",
      }),
    });
    try {
      await gmsgBridge.waitUntilReady(10_000);
      const gmsgPingOk = await gmsgBridge.ping();
      assert.equal(gmsgPingOk, true);
    } finally {
      gmsgBridge.dispose();
    }

    // Verify ControlWindow HTML + sandboxed preload load.
    const assets = resolveControlWindowAssetPaths();
    assert.equal(fs.existsSync(assets.appHtmlPath), true);
    assert.equal(fs.existsSync(assets.preloadPath), true);
    const smokeWindow = new BrowserWindow({
      show: false,
      webPreferences: {
        ...CONTROL_WINDOW_WEB_PREFERENCES,
        preload: assets.preloadPath,
      },
    });
    try {
      await smokeWindow.loadFile(assets.appHtmlPath);
      const title = await smokeWindow.webContents.executeJavaScript("document.title");
      assert.equal(title, DESKTOP_CONNECTOR_APP_NAME);
      const bridgeType = await smokeWindow.webContents.executeJavaScript(
        "typeof window.messagingConnector",
      );
      assert.equal(bridgeType, "object");
    } finally {
      smokeWindow.destroy();
    }

    // Verify DesktopHostService boots cleanly via connectors.config.json in isolated temp dir.
    const hostDir = path.join(tempDir, "host");
    const hostService = await startDesktopHostService({
      userDataDir: hostDir,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginConfigOverrides: {
        "apple-messages": {
          autoStartSync: false,
          watchChatDb: false,
        },
        whatsapp: {
          autoStartWorker: false,
        },
        "google-messages": {
          autoStartWorker: false,
          autoConnect: false,
        },
      },
    });
    try {
      assert.equal(hostService.acquired, true);
      const uiState = hostService.getUiState();
      const waSlot = uiState.incoming.find((slot) => slot.manifest.id === "whatsapp");
      const appleSlot = uiState.incoming.find((slot) => slot.manifest.id === "apple-messages");
      const gmsgSlot = uiState.incoming.find((slot) => slot.manifest.id === "google-messages");
      const mnevieSlot = uiState.outgoing.find((slot) => slot.manifest.id === "mnevie");
      assert.equal(waSlot?.available, true);
      assert.equal(appleSlot?.available, getPlatformKind() === "macos");
      assert.equal(gmsgSlot?.available, true);
      assert.equal(gmsgSlot?.manifest.capabilities.chatFilters, true);
      assert.equal(mnevieSlot?.available, true);
    } finally {
      await hostService.stop();
    }

    return {
      ok: true,
      app: DESKTOP_CONNECTOR_APP_NAME,
      platform: getPlatformKind(),
      electron: process.versions.electron,
      protocolVersion: INGESTION_SCHEMA_VERSION,
      safeStorageAvailable,
      signalStoreOk: true,
      utilityProcessOk: true,
      googleMessagesOk: true,
      uiSandboxOk: true,
      hostServiceOk: true,
    };
  } finally {
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

async function startInteractiveDesktopConnector(): Promise<void> {
  let serviceHandle: DesktopHostServiceHandle | null = null;
  let windowController: ReturnType<typeof createControlWindowController> | null = null;
  let shuttingDown = false;

  const crashReporter = createContentFreeCrashReporter({
    appId: DESKTOP_CONNECTOR_APP_ID,
    clientVersion: DESKTOP_CONNECTOR_VERSION,
    getContext: () => {
      const state = serviceHandle?.getUiState();
      if (!state) {
        return {};
      }
      const slots = [...state.incoming, ...state.outgoing];
      const queuedEvents = slots.reduce(
        (sum, slot) => sum + (slot.snapshot?.queuedEvents ?? 0),
        0,
      );
      const queueAgeSec = slots.reduce(
        (max, slot) => Math.max(max, slot.snapshot?.queueAgeSec ?? 0),
        0,
      );
      return {
        installationId: null,
        counters: {
          queuedEvents,
          queueAgeSec,
        },
      };
    },
    writeReport: (report) => {
      const crashDir = serviceHandle?.adapters?.paths.crashDir;
      if (!crashDir) return;
      fs.mkdirSync(crashDir, { recursive: true, mode: 0o700 });
      const stamp = report.occurredAt.replace(/[:.]/g, "-");
      const filePath = path.join(crashDir, `crash-${stamp}.json`);
      fs.writeFileSync(filePath, JSON.stringify(report, null, 2), { mode: 0o600 });
    },
  });

  process.on("uncaughtException", (err) => {
    void crashReporter.captureException(err).catch(() => {});
  });
  process.on("unhandledRejection", (reason) => {
    void crashReporter.captureException(reason).catch(() => {});
  });

  await app.whenReady();
  app.setAppUserModelId(DESKTOP_CONNECTOR_APP_ID);

  app.on("window-all-closed", () => {
    // Keep menu bar / tray app running in the background.
  });

  app.on("before-quit", (event) => {
    if (shuttingDown) {
      return;
    }
    event.preventDefault();
    shuttingDown = true;
    windowController?.closeForQuit();
    void (async () => {
      try {
        await serviceHandle?.stop();
        windowController?.dispose();
      } finally {
        app.exit(0);
      }
    })();
  });

  serviceHandle = await startDesktopHostService({
    onError: (err) => {
      void crashReporter.captureException(err).catch(() => {});
    },
  });

  if (!serviceHandle.acquired) {
    app.exit(0);
    return;
  }

  windowController = createControlWindowController(serviceHandle);
  serviceHandle.setWindowOpener(async (view) => {
    await windowController?.open(view);
  });

  await windowController.open({ kind: "overview" });
}

const isSmokeMode =
  process.env.MNEVIE_ELECTRON_SMOKE === "1" || process.argv.includes("--smoke");

if (isSmokeMode) {
  app.on("window-all-closed", () => {
    // Keep smoke process alive after temporary BrowserWindow disposal until smoke checks complete.
  });

  const timeout = setTimeout(() => {
    console.error("Electron smoke timed out waiting for app.whenReady() / checks");
    app.exit(1);
  }, 20_000);

  void app
    .whenReady()
    .then(() => runDesktopElectronSmoke())
    .then((result) => {
      clearTimeout(timeout);
      console.log(JSON.stringify(result));
      app.exit(0);
    })
    .catch((err) => {
      clearTimeout(timeout);
      console.error("Electron smoke failed:", err);
      app.exit(1);
    });
} else {
  void startInteractiveDesktopConnector().catch((err) => {
    console.error(err);
    app.exit(1);
  });
}
