import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  createGoogleMessagesWorkerController,
  createStubGoogleMessagesTransport,
  type ParentPortLike,
  type WorkerTransport,
} from "@mnevie/incoming-google-messages";
import type {
  ConnectorAppConfig,
  ConnectorPluginContext,
  IncomingConnectorInstance,
  IncomingConnectorPlugin,
  NormalizedIncomingEvent,
  OutgoingConnectorInstance,
  OutgoingConnectorPlugin,
  OutgoingSourceRegistration,
} from "@mnevie/connector-core";
import type {
  ConnectorActionResult,
  ConnectorSnapshot,
  IncomingFilterState,
} from "@mnevie/connector-core/ui";
import {
  buildSanitizedDiagnosticsSnapshot,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformInfo,
  type PlatformAdapters,
  type PlatformKind,
  type SecretStore,
} from "@mnevie/connector-kit/platform";
import { afterEach, describe, expect, it, vi } from "vitest";
import type {
  AppUiState,
  DesktopNavView,
  MessagingConnectorBridge,
} from "../src/ui/ipc-types.js";
import {
  DEFAULT_DESKTOP_UPDATE_FEED_URL,
  DESKTOP_CONNECTOR_APP_ID,
  DESKTOP_CONNECTOR_APP_NAME,
  getDestinationConfigSecretKey,
  resolveConnectorsConfigPath,
  startDesktopHostService,
} from "../src/runtime/desktop-host-service.js";
import {
  CONTROL_WINDOW_WEB_PREFERENCES,
  registerControlWindowIpcHandlers,
  type IpcMainLike,
} from "../src/ui/control-window.js";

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

function createFakeIncomingPlugin(options: {
  id: string;
  displayName: string;
  platforms?: readonly PlatformKind[];
  lifecycleLog?: string[];
}): IncomingConnectorPlugin<{ customSetting?: string }> {
  return {
    manifest: {
      apiVersion: "1.0",
      id: options.id,
      direction: "incoming",
      displayName: options.displayName,
      subtitle: `Synthetic ${options.displayName} incoming source`,
      platforms: options.platforms ?? ["macos", "windows"],
      capabilities: {
        chatFilters: true,
        attachments: true,
        diagnostics: true,
      },
      configSchema: { type: "object" },
    },
    async create(ctx: ConnectorPluginContext<{ customSetting?: string }>): Promise<IncomingConnectorInstance> {
      const stateListeners = new Set<(snap: ConnectorSnapshot) => void>();
      const eventListeners = new Set<(events: readonly NormalizedIncomingEvent[]) => void | Promise<void>>();
      let status: ConnectorSnapshot["status"] = "connected";
      let filterState: IncomingFilterState = {
        filterMode: "opt_out",
        includedCount: 1,
        excludedCount: 0,
        chats: [
          {
            externalId: "chat-1",
            displayName: "Demo Chat",
            isGroup: false,
            excluded: false,
            attachmentsEnabled: false,
          },
        ],
      };

      const buildSnapshot = (): ConnectorSnapshot => ({
        status,
        statusLabel: status === "paused" ? "Paused" : "Connected",
        queuedEvents: 0,
        uiView: {
          overviewCard: {
            metrics: [{ label: "Setting", value: ctx.config.customSetting ?? "default" }],
            primaryAction: {
              actionId: status === "paused" ? "resume" : "pause",
              label: status === "paused" ? "Resume" : "Pause",
            },
          },
          sections: [
            {
              id: "main",
              title: options.displayName,
              blocks: [{ type: "metrics", items: [{ label: "Dir", value: ctx.paths.baseDir }] }],
            },
          ],
        },
      });

      const emit = () => {
        const snap = buildSnapshot();
        for (const listener of stateListeners) listener(snap);
      };

      return {
        async start() {
          options.lifecycleLog?.push(`start:${options.id}`);
        },
        async stop() {
          options.lifecycleLog?.push(`stop:${options.id}`);
        },
        getSnapshot: buildSnapshot,
        onStateChanged(listener) {
          stateListeners.add(listener);
          return () => stateListeners.delete(listener);
        },
        onEvents(listener) {
          eventListeners.add(listener);
          return () => eventListeners.delete(listener);
        },
        async invokeAction(actionId: string): Promise<ConnectorActionResult> {
          if (actionId === "pause") {
            status = "paused";
            emit();
            return { ok: true };
          }
          if (actionId === "resume") {
            status = "connected";
            emit();
            return { ok: true };
          }
          return { ok: false, errorCode: "unknown_action", errorMessage: `Unknown action ${actionId}` };
        },
        filters: {
          getFilterState: () => filterState,
          async setFilterMode(mode) {
            filterState = { ...filterState, filterMode: mode };
            emit();
          },
          async toggleChatExcluded(externalId, excluded) {
            const chats = filterState.chats.map((c) =>
              c.externalId === externalId ? { ...c, excluded } : c,
            );
            filterState = {
              ...filterState,
              chats,
              includedCount: chats.filter((c) => !c.excluded).length,
              excludedCount: chats.filter((c) => c.excluded).length,
            };
            emit();
          },
          async toggleChatAttachments(externalId, enabled) {
            const chats = filterState.chats.map((c) =>
              c.externalId === externalId ? { ...c, attachmentsEnabled: enabled } : c,
            );
            filterState = { ...filterState, chats };
            emit();
          },
          async refreshChats() {
            emit();
          },
        },
        async exportDiagnostics(): Promise<SanitizedDiagnosticsSnapshot> {
          return buildSanitizedDiagnosticsSnapshot({
            appId: `test-${options.id}`,
            clientVersion: ctx.appVersion,
            status: "connected",
            counters: {},
          });
        },
      };
    },
  };
}

function createFakeOutgoingPlugin(options: {
  id: string;
  displayName: string;
  lifecycleLog?: string[];
  registeredSources?: OutgoingSourceRegistration[];
}): OutgoingConnectorPlugin {
  return {
    manifest: {
      apiVersion: "1.0",
      id: options.id,
      direction: "outgoing",
      displayName: options.displayName,
      subtitle: `Synthetic ${options.displayName} outgoing sink`,
      platforms: ["macos", "windows"],
      capabilities: {
        diagnostics: true,
        perSourceInstallations: true,
      },
      configSchema: { type: "object" },
    },
    async create(ctx: ConnectorPluginContext): Promise<OutgoingConnectorInstance> {
      const stateListeners = new Set<(snap: ConnectorSnapshot) => void>();
      const buildSnapshot = (): ConnectorSnapshot => ({
        status: "connected",
        statusLabel: "Connected",
        queuedEvents: 0,
        uiView: {
          overviewCard: {
            metrics: [{ label: "Sources", value: String(options.registeredSources?.length ?? 0) }],
          },
          sections: [],
        },
      });
      return {
        async registerSource(source) {
          options.lifecycleLog?.push(`registerSource:${source.id}`);
          options.registeredSources?.push(source);
        },
        async start() {
          options.lifecycleLog?.push(`start:${options.id}`);
        },
        async stop() {
          options.lifecycleLog?.push(`stop:${options.id}`);
        },
        async ingest() {},
        getSnapshot: buildSnapshot,
        onStateChanged(listener) {
          stateListeners.add(listener);
          return () => stateListeners.delete(listener);
        },
        async invokeAction(actionId) {
          if (actionId === "ping") {
            return { ok: true, data: { pong: true } };
          }
          return { ok: false, errorCode: "unknown_action" };
        },
        async exportDiagnostics(): Promise<SanitizedDiagnosticsSnapshot> {
          return buildSanitizedDiagnosticsSnapshot({
            appId: `test-${options.id}`,
            clientVersion: ctx.appVersion,
            status: "connected",
            counters: {},
          });
        },
      };
    },
  };
}

describe("DesktopHostService", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    while (tempDirs.length > 0) {
      fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
    }
  });

  function makeTempDir(): string {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-desktop-host-"));
    tempDirs.push(dir);
    return dir;
  }

  it("loads packaged connectors.config.json and gates macOS-only Apple Messages on Windows", async () => {
    expect(fs.existsSync(resolveConnectorsConfigPath())).toBe(true);

    const macDir = makeTempDir();
    const { adapters: macAdapters, trayMenus } = createTestHostAdapters(macDir, "macos");
    const macHost = await startDesktopHostService({
      userDataDir: macDir,
      platformKind: "macos",
      adapters: macAdapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginConfigOverrides: {
        "apple-messages": { autoStartSync: false, watchChatDb: false },
        whatsapp: { autoStartWorker: false },
        "google-messages": { autoStartWorker: false, autoConnect: false },
      },
    });

    try {
      expect(macHost.acquired).toBe(true);
      const state = macHost.getUiState();
      expect(state.appName).toBe("Messaging Connector");
      expect(DESKTOP_CONNECTOR_APP_NAME).toBe("Messaging Connector");
      expect(DESKTOP_CONNECTOR_APP_ID).toBe("com.mnevie.messaging-connector");
      expect(DEFAULT_DESKTOP_UPDATE_FEED_URL).toBe(
        "https://github.com/mnevie/messaging-connector/releases/latest/download",
      );
      expect(state.platform).toBe("macos");
      expect(state.incoming.map((s) => s.manifest.id)).toEqual([
        "apple-messages",
        "whatsapp",
        "google-messages",
      ]);
      expect(state.outgoing.map((s) => s.manifest.id)).toEqual(["mnevie"]);
      expect(state.incoming.every((s) => s.available && s.snapshot !== null)).toBe(true);
      expect(state.outgoing[0]!.available).toBe(true);

      const macGmsgSlot = state.incoming.find((s) => s.manifest.id === "google-messages")!;
      expect(macGmsgSlot.manifest.capabilities.chatFilters).toBe(true);
      expect(macGmsgSlot.filterState).not.toBeNull();
      expect(state.routes).toContainEqual(
        expect.objectContaining({
          incomingId: "google-messages",
          outgoingId: "mnevie",
          enabled: true,
        }),
      );

      expect(fs.existsSync(path.join(macDir, "incoming", "apple-messages"))).toBe(true);
      expect(fs.existsSync(path.join(macDir, "incoming", "whatsapp"))).toBe(true);
      expect(fs.existsSync(path.join(macDir, "incoming", "google-messages"))).toBe(true);
      expect(fs.existsSync(path.join(macDir, "outgoing", "mnevie"))).toBe(true);
      // Verify registerSource() provisioned per-source Mnevie store for google-messages
      expect(
        fs.existsSync(path.join(macDir, "outgoing", "mnevie", "sources", "google-messages", "connector.db")),
      ).toBe(true);

      // Verify dynamic tray menu includes Google Messages
      expect(trayMenus.length).toBeGreaterThan(0);
      const latestTrayLabels = (trayMenus[trayMenus.length - 1] as Array<{ label?: string }>).map(
        (item) => item.label ?? "",
      );
      expect(latestTrayLabels.some((l) => l.includes("Google Messages:"))).toBe(true);
      expect(latestTrayLabels).toContain("Open Google Messages...");

      // Verify dynamic diagnostics export scope for google-messages
      const gmsgDiag = await macHost.exportDiagnostics("incoming:google-messages");
      expect(Object.keys(gmsgDiag.snapshot.incoming)).toEqual(["google-messages"]);
      expect(Object.keys(gmsgDiag.snapshot.outgoing)).toEqual([]);
    } finally {
      await macHost.stop();
    }

    const winDir = makeTempDir();
    const { adapters: winAdapters } = createTestHostAdapters(winDir, "windows");
    const winHost = await startDesktopHostService({
      userDataDir: winDir,
      platformKind: "windows",
      adapters: winAdapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginConfigOverrides: {
        whatsapp: { autoStartWorker: false },
        "google-messages": { autoStartWorker: false, autoConnect: false },
      },
    });

    try {
      const winState = winHost.getUiState();
      expect(winState.platform).toBe("windows");
      const appleSlot = winState.incoming.find((s) => s.manifest.id === "apple-messages")!;
      const waSlot = winState.incoming.find((s) => s.manifest.id === "whatsapp")!;
      const gmsgSlot = winState.incoming.find((s) => s.manifest.id === "google-messages")!;
      expect(appleSlot.available).toBe(false);
      expect(appleSlot.snapshot).toBeNull();
      expect(appleSlot.unavailableReason).toMatch(/macos/i);
      expect(waSlot.available).toBe(true);
      expect(waSlot.snapshot).not.toBeNull();
      expect(gmsgSlot.available).toBe(true);
      expect(gmsgSlot.snapshot).not.toBeNull();
      expect(gmsgSlot.manifest.capabilities.chatFilters).toBe(true);
    } finally {
      await winHost.stop();
    }
  });

  it("loads arbitrary plugins from config in strict startup/shutdown order with generic IPC & diagnostics", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const lifecycleLog: string[] = [];
    const registeredSources: OutgoingSourceRegistration[] = [];

    const connectorsConfig: ConnectorAppConfig = {
      incoming: [
        {
          id: "source-a",
          package: "@mnevie/fake-source-a",
          enabled: true,
          config: { customSetting: "alpha" },
        },
        {
          id: "source-b",
          package: "@mnevie/fake-source-b",
          enabled: true,
          config: { customSetting: "beta" },
        },
      ],
      outgoing: [
        {
          id: "sink-x",
          package: "@mnevie/fake-sink-x",
          enabled: true,
          config: {},
        },
      ],
      routes: [
        { incomingId: "source-a", outgoingId: "sink-x", enabled: true },
        { incomingId: "source-b", outgoingId: "sink-x", enabled: false },
      ],
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      connectorsConfig,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/fake-source-a": createFakeIncomingPlugin({
          id: "source-a",
          displayName: "Source A",
          lifecycleLog,
        }),
        "@mnevie/fake-source-b": createFakeIncomingPlugin({
          id: "source-b",
          displayName: "Source B",
          lifecycleLog,
        }),
        "@mnevie/fake-sink-x": createFakeOutgoingPlugin({
          id: "sink-x",
          displayName: "Sink X",
          lifecycleLog,
          registeredSources,
        }),
      },
    });

    try {
      // Boot order: registerSource for each incoming -> start outgoing -> start incoming
      expect(lifecycleLog).toEqual([
        "registerSource:source-a",
        "registerSource:source-b",
        "start:sink-x",
        "start:source-a",
        "start:source-b",
      ]);
      expect(registeredSources.map((s) => s.id)).toEqual(["source-a", "source-b"]);

      // Generic invokeAction & filters isolation
      await host.invokeAction("incoming", "source-a", "pause");
      await host.filters.setMode("source-a", "opt_in");
      await host.filters.toggleExcluded("source-b", "chat-1", true);
      await host.routes.setEnabled("source-b", "sink-x", true);

      const state = host.getUiState();
      const slotA = state.incoming.find((s) => s.manifest.id === "source-a")!;
      const slotB = state.incoming.find((s) => s.manifest.id === "source-b")!;
      expect(slotA.snapshot!.status).toBe("paused");
      expect(slotB.snapshot!.status).toBe("connected");
      expect(slotA.filterState!.filterMode).toBe("opt_in");
      expect(slotB.filterState!.excludedCount).toBe(1);
      expect(state.routes.find((r) => r.incomingId === "source-b")!.enabled).toBe(true);

      // Dynamic diagnostics scopes
      const allDiag = await host.exportDiagnostics("all");
      expect(fs.existsSync(allDiag.filePath)).toBe(true);
      expect(Object.keys(allDiag.snapshot.incoming).sort()).toEqual(["source-a", "source-b"]);
      expect(Object.keys(allDiag.snapshot.outgoing)).toEqual(["sink-x"]);

      const oneDiag = await host.exportDiagnostics("incoming:source-a");
      expect(Object.keys(oneDiag.snapshot.incoming)).toEqual(["source-a"]);
      expect(Object.keys(oneDiag.snapshot.outgoing)).toEqual([]);

      // Generic IPC handler validation & dispatch
      const handlers = new Map<string, (event: unknown, ...args: unknown[]) => unknown>();
      const fakeIpc: IpcMainLike = {
        handle: (channel, listener) => {
          handlers.set(channel, listener);
        },
        removeHandler: (channel) => {
          handlers.delete(channel);
        },
      };
      const disposeIpc = registerControlWindowIpcHandlers(host, fakeIpc);
      try {
        const pong = await handlers.get("mc:invoke-action")!(
          {},
          "outgoing",
          "sink-x",
          "ping",
        );
        expect(pong).toEqual({ ok: true, data: { pong: true } });

        await expect(
          handlers.get("mc:invoke-action")!({}, "invalid-dir", "sink-x", "ping"),
        ).rejects.toThrow(/Invalid IPC argument "direction"/);

        await expect(
          handlers.get("mc:routes:set-enabled")!({}, "source-a", "sink-x", "not-bool"),
        ).rejects.toThrow(/Invalid IPC argument "enabled"/);

        await expect(
          handlers.get("mc:invoke-action")!({}, "outgoing", "sink-x", "ping", ["bad-array"]),
        ).rejects.toThrow(/Invalid IPC argument "payload"/);

        await expect(
          handlers.get("mc:invoke-action")!({}, "outgoing", "sink-x", "ping", null),
        ).rejects.toThrow(/Invalid IPC argument "payload"/);

        await expect(
          handlers.get("mc:filters:set-mode")!({}, "source-a", "invalid_mode"),
        ).rejects.toThrow(/Invalid IPC argument "mode"/);

        await expect(
          handlers.get("mc:filters:toggle-excluded")!({}, "source-a", "chat-1", "yes"),
        ).rejects.toThrow(/Invalid IPC argument "excluded"/);

        await expect(
          handlers.get("mc:app:export-diagnostics")!({}, "   "),
        ).rejects.toThrow(/Invalid IPC argument "scope"/);
      } finally {
        disposeIpc();
      }
      expect(handlers.size).toBe(0);
    } finally {
      lifecycleLog.length = 0;
      await host.stop();
    }

    // Shutdown order: stop incoming first, then outgoing
    const sinkStopIndex = lifecycleLog.indexOf("stop:sink-x");
    expect(sinkStopIndex).toBeGreaterThan(lifecycleLog.indexOf("stop:source-a"));
    expect(sinkStopIndex).toBeGreaterThan(lifecycleLog.indexOf("stop:source-b"));
  });

  it("merges connectors.user.json with pluginConfigOverrides, validates diagnostics/action errors, and bounds hanging/rejecting stop()", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    let lockReleased = false;
    adapters.acquireSingleInstanceLock = () => ({
      acquired: true,
      release: () => {
        lockReleased = true;
      },
    });

    fs.writeFileSync(
      path.join(dir, "connectors.user.json"),
      JSON.stringify({
        incoming: [
          {
            id: "hang-src",
            config: {
              nested: { fromUser: true, shared: "user" },
              onlyUser: "u",
            },
          },
        ],
      }),
    );

    let capturedConfig: Record<string, unknown> | null = null;
    let outgoingStopped = false;

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      shutdownTimeoutMs: 80,
      secretStoreFactory: () => createInMemorySecretStore(),
      connectorsConfig: {
        incoming: [
          {
            id: "hang-src",
            package: "@mnevie/fake-hang-src",
            enabled: true,
            config: { nested: { fromBase: true, shared: "base" } },
          },
          {
            id: "rej-src",
            package: "@mnevie/fake-rej-src",
            enabled: true,
            config: {},
          },
        ],
        outgoing: [
          {
            id: "sink-z",
            package: "@mnevie/fake-sink-z",
            enabled: true,
            config: {},
          },
        ],
        routes: [],
      },
      pluginConfigOverrides: {
        "hang-src": { nested: { shared: "override" }, onlyOverride: "o" },
      },
      pluginOverrides: {
        "@mnevie/fake-hang-src": {
          manifest: {
            apiVersion: "1.0",
            id: "hang-src",
            direction: "incoming",
            displayName: "Hang Src",
            subtitle: "Hang",
            platforms: ["macos"],
            capabilities: { diagnostics: true },
            configSchema: { type: "object" },
            defaultConfig: { fromDefault: true, nested: { shared: "default" } },
          },
          async create(ctx: ConnectorPluginContext) {
            capturedConfig = ctx.config;
            return {
              async start() {},
              stop: () => new Promise<void>(() => {}),
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
              exportDiagnostics: async () =>
                buildSanitizedDiagnosticsSnapshot({
                  appId: "test-hang-src",
                  clientVersion: ctx.appVersion,
                  status: "connected",
                  counters: {},
                }),
            };
          },
        },
        "@mnevie/fake-rej-src": {
          manifest: {
            apiVersion: "1.0",
            id: "rej-src",
            direction: "incoming",
            displayName: "Rej Src",
            subtitle: "Rej",
            platforms: ["macos"],
            capabilities: { diagnostics: true },
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              async stop() {
                throw new Error("async_stop_failure");
              },
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
        "@mnevie/fake-sink-z": {
          manifest: {
            apiVersion: "1.0",
            id: "sink-z",
            direction: "outgoing",
            displayName: "Sink Z",
            subtitle: "Sink",
            platforms: ["macos"],
            capabilities: { diagnostics: true },
            configSchema: { type: "object" },
          },
          async create(ctx: ConnectorPluginContext) {
            return {
              async start() {},
              async stop() {
                outgoingStopped = true;
              },
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
              exportDiagnostics: async () =>
                buildSanitizedDiagnosticsSnapshot({
                  appId: "test-sink-z",
                  clientVersion: ctx.appVersion,
                  status: "connected",
                  counters: {},
                }),
            };
          },
        },
      },
    });

    try {
      expect(capturedConfig).toEqual({
        fromDefault: true,
        nested: { fromBase: true, fromUser: true, shared: "override" },
        onlyUser: "u",
        onlyOverride: "o",
      });

      const missingConn = await host.invokeAction("incoming", "does-not-exist", "pause");
      expect(missingConn).toMatchObject({ ok: false, errorCode: "connector_unavailable" });

      const unknownAct = await host.invokeAction("outgoing", "sink-z", "bogus");
      expect(unknownAct).toMatchObject({ ok: false, errorCode: "unknown_action" });

      const outDiag = await host.exportDiagnostics("outgoing:sink-z");
      expect(Object.keys(outDiag.snapshot.outgoing)).toEqual(["sink-z"]);
      expect(Object.keys(outDiag.snapshot.incoming)).toEqual([]);

      await expect(host.exportDiagnostics("incoming:rej-src")).rejects.toThrow(
        /Diagnostics unavailable/,
      );
      await expect(host.exportDiagnostics("bogus-scope")).rejects.toThrow(
        /Unsupported diagnostics scope/,
      );
    } finally {
      const t0 = Date.now();
      await host.stop();
      expect(Date.now() - t0).toBeLessThan(1_000);
    }

    expect(outgoingStopped).toBe(true);
    expect(lockReleased).toBe(true);
  });

  it("isolates synchronous throws in plugin stop() and completes router flush, outgoing stop, and lock release", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    let lockReleased = false;
    adapters.acquireSingleInstanceLock = () => ({
      acquired: true,
      release: () => {
        lockReleased = true;
      },
    });

    let outgoingStopped = false;

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      connectorsConfig: {
        incoming: [
          {
            id: "sync-throw-in",
            package: "@mnevie/fake-sync-throw-in",
            enabled: true,
            config: {},
          },
        ],
        outgoing: [
          {
            id: "ok-out",
            package: "@mnevie/fake-ok-out",
            enabled: true,
            config: {},
          },
          {
            id: "sync-throw-out",
            package: "@mnevie/fake-sync-throw-out",
            enabled: true,
            config: {},
          },
        ],
        routes: [],
      },
      pluginOverrides: {
        "@mnevie/fake-sync-throw-in": {
          manifest: {
            apiVersion: "1.0",
            id: "sync-throw-in",
            direction: "incoming",
            displayName: "Sync Throw In",
            subtitle: "In",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              stop() {
                throw new Error("sync_stop_throw_in");
              },
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
        "@mnevie/fake-ok-out": {
          manifest: {
            apiVersion: "1.0",
            id: "ok-out",
            direction: "outgoing",
            displayName: "OK Out",
            subtitle: "Out",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              async stop() {
                outgoingStopped = true;
              },
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
        "@mnevie/fake-sync-throw-out": {
          manifest: {
            apiVersion: "1.0",
            id: "sync-throw-out",
            direction: "outgoing",
            displayName: "Sync Throw Out",
            subtitle: "Out",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              stop() {
                throw new Error("sync_stop_throw_out");
              },
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
      },
    });

    await expect(host.stop()).resolves.toBeUndefined();
    expect(outgoingStopped).toBe(true);
    expect(lockReleased).toBe(true);
  });

  it("marks slots unavailable and unregisters from router when plugin start() throws", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    let failedInCleanupStop = false;
    let failedOutCleanupStop = false;
    let failedOutIngestCalled = false;
    let healthyOutIngestCount = 0;

    let failedInEmitter: ((events: readonly NormalizedIncomingEvent[]) => void | Promise<void>) | null =
      null;
    let healthyInEmitter: ((events: readonly NormalizedIncomingEvent[]) => void | Promise<void>) | null =
      null;

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      connectorsConfig: {
        incoming: [
          { id: "boom-in", package: "@mnevie/fake-boom-in", enabled: true, config: {} },
          { id: "ok-in", package: "@mnevie/fake-ok-in", enabled: true, config: {} },
        ],
        outgoing: [
          { id: "boom-out", package: "@mnevie/fake-boom-out", enabled: true, config: {} },
          { id: "ok-out", package: "@mnevie/fake-ok-out", enabled: true, config: {} },
        ],
        routes: [
          { incomingId: "boom-in", outgoingId: "ok-out", enabled: true },
          { incomingId: "ok-in", outgoingId: "boom-out", enabled: true },
          { incomingId: "ok-in", outgoingId: "ok-out", enabled: true },
        ],
      },
      pluginOverrides: {
        "@mnevie/fake-boom-in": {
          manifest: {
            apiVersion: "1.0",
            id: "boom-in",
            direction: "incoming",
            displayName: "Boom In",
            subtitle: "Boom",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {
                throw new Error("boom_incoming_start");
              },
              async stop() {
                failedInCleanupStop = true;
              },
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents(listener: (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>) {
                failedInEmitter = listener;
                return () => {
                  failedInEmitter = null;
                };
              },
              invokeAction: async () => ({ ok: true }),
            };
          },
        },
        "@mnevie/fake-ok-in": {
          manifest: {
            apiVersion: "1.0",
            id: "ok-in",
            direction: "incoming",
            displayName: "OK In",
            subtitle: "OK",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              async stop() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents(listener: (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>) {
                healthyInEmitter = listener;
                return () => {
                  healthyInEmitter = null;
                };
              },
              invokeAction: async () => ({ ok: true }),
            };
          },
        },
        "@mnevie/fake-boom-out": {
          manifest: {
            apiVersion: "1.0",
            id: "boom-out",
            direction: "outgoing",
            displayName: "Boom Out",
            subtitle: "Boom",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {
                throw new Error("boom_outgoing_start");
              },
              async stop() {
                failedOutCleanupStop = true;
              },
              async ingest() {
                failedOutIngestCalled = true;
              },
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: true }),
            };
          },
        },
        "@mnevie/fake-ok-out": {
          manifest: {
            apiVersion: "1.0",
            id: "ok-out",
            direction: "outgoing",
            displayName: "OK Out",
            subtitle: "OK",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create() {
            return {
              async start() {},
              async stop() {},
              async ingest() {
                healthyOutIngestCount += 1;
              },
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: true }),
            };
          },
        },
      },
    });

    try {
      const state = host.getUiState();
      const boomInSlot = state.incoming.find((s) => s.manifest.id === "boom-in")!;
      const okInSlot = state.incoming.find((s) => s.manifest.id === "ok-in")!;
      const boomOutSlot = state.outgoing.find((s) => s.manifest.id === "boom-out")!;
      const okOutSlot = state.outgoing.find((s) => s.manifest.id === "ok-out")!;

      expect(boomInSlot.available).toBe(false);
      expect(boomInSlot.snapshot).toBeNull();
      expect(boomInSlot.unavailableReason).toBeTruthy();
      expect(okInSlot.available).toBe(true);
      expect(okInSlot.snapshot).not.toBeNull();

      expect(boomOutSlot.available).toBe(false);
      expect(boomOutSlot.snapshot).toBeNull();
      expect(boomOutSlot.unavailableReason).toBeTruthy();
      expect(okOutSlot.available).toBe(true);
      expect(okOutSlot.snapshot).not.toBeNull();

      expect(failedInCleanupStop).toBe(true);
      expect(failedOutCleanupStop).toBe(true);
      expect(failedInEmitter).toBeNull();

      const actionOnFailed = await host.invokeAction("incoming", "boom-in", "pause");
      expect(actionOnFailed).toMatchObject({ ok: false, errorCode: "connector_unavailable" });

      // Healthy source routes only to ok-out, never to failed boom-out
      await healthyInEmitter!([
        {
          sourceId: "ok-in",
          receivedAtIso: "2026-12-04T00:00:00.000Z",
          event: {
            sourceEventId: "evt-ok-1",
            kind: "message.created",
            occurredAt: "2026-12-04T00:00:00.000Z",
            mode: "live",
            conversation: { externalId: "c1", type: "direct" },
            direction: "inbound",
            sender: { externalId: "+15550000100", identifiers: [{ type: "phone_e164", value: "+15550000100" }] },
            message: { transport: "sms", contentType: "text", text: "hi" },
          },
        },
      ]);
      await new Promise((r) => setTimeout(r, 40));
      expect(healthyOutIngestCount).toBe(1);
      expect(failedOutIngestCalled).toBe(false);
    } finally {
      await host.stop();
    }
  });

  it("preserves empty type=number form drafts across onStateChanged and catches rejected bridge calls in renderer.ts", async () => {
    class MockClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    class MockElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new MockClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: MockNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: MockNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof MockDocumentFragment) {
            this.children.push(...n.children);
          } else {
            this.children.push(n);
          }
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      dispatchEvent(type: string) {
        for (const fn of this.listeners.get(type) ?? []) {
          fn({ preventDefault: () => {} });
        }
      }
      reportValidity() {
        return true;
      }
      focus() {
        mockDocument.activeElement = this;
      }
    }

    class MockInputElement extends MockElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class MockTextNode {
      constructor(public textContent: string) {}
    }

    class MockDocumentFragment {
      readonly children: MockNode[] = [];
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
    }

    type MockNode = MockElement | MockTextNode | MockDocumentFragment;

    const byId = new Map<string, MockElement>();
    const brandTitle = new MockElement("div");
    brandTitle.id = "brand-title";
    const sidebarMeta = new MockElement("div");
    sidebarMeta.id = "sidebar-meta";
    const navList = new MockElement("nav");
    navList.id = "nav-list";
    const globalErr = new MockElement("div");
    globalErr.id = "global-error-banner";
    const viewHost = new MockElement("div");
    viewHost.id = "view-host";
    for (const el of [brandTitle, sidebarMeta, navList, globalErr, viewHost]) {
      byId.set(el.id, el);
    }

    const collectAll = (root: MockNode, out: MockElement[] = []): MockElement[] => {
      if (root instanceof MockElement || root instanceof MockDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof MockElement) {
            out.push(child);
          }
          collectAll(child, out);
        }
      }
      return out;
    };

    const mockDocument = {
      activeElement: null as MockElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new MockInputElement() : new MockElement(tag),
      createDocumentFragment: () => new MockDocumentFragment(),
      createTextNode: (text: string) => new MockTextNode(text),
      getElementById: (id: string) => {
        if (byId.has(id)) return byId.get(id)!;
        return collectAll(viewHost).find((el) => el.id === id) ?? null;
      },
      querySelectorAll: (selector: string) => {
        if (selector === "[data-focus-key]") {
          return [...collectAll(navList), ...collectAll(viewHost)].filter(
            (el) => Boolean(el.dataset["focusKey"]),
          );
        }
        return [];
      },
    };

    const invokedActions: Array<{
      direction: string;
      connectorId: string;
      actionId: string;
      payload?: Record<string, unknown>;
    }> = [];
    let stateListener: ((state: AppUiState) => void) | null = null;
    let navListener: ((view: DesktopNavView) => void) | null = null;

    const sampleState: AppUiState = {
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: "macos",
      updaterStatus: { state: "idle" },
      incoming: [
        {
          manifest: {
            apiVersion: "1.0",
            id: "test-src",
            direction: "incoming",
            displayName: "Test Src",
            subtitle: "Sub",
            platforms: ["macos"],
            capabilities: { chatFilters: true, attachments: true },
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: {
              overviewCard: { metrics: [] },
              sections: [
                {
                  id: "sec1",
                  title: "Sync Window",
                  blocks: [
                    {
                      type: "form",
                      actionId: "save_cfg",
                      submitLabel: "Save",
                      fields: [
                        {
                          name: "backfillDays",
                          label: "Backfill Days",
                          type: "number",
                          value: 7,
                        },
                      ],
                    },
                  ],
                },
              ],
            },
          },
          filterState: {
            filterMode: "opt_out",
            includedCount: 1,
            excludedCount: 0,
            chats: [
              {
                externalId: "c-excl",
                displayName: "Excluded Chat",
                isGroup: false,
                excluded: true,
                attachmentsEnabled: false,
              },
            ],
          },
        },
      ],
      outgoing: [],
      routes: [{ incomingId: "test-src", outgoingId: "sink-1", enabled: true, queuedEvents: 0, droppedEvents: 0, deliveredEvents: 0, failedDeliveries: 0 }],
      lastError: null,
    };

    const mockBridge: MessagingConnectorBridge = {
      getState: async () => sampleState,
      onStateChanged: (listener) => {
        stateListener = listener;
        return () => {
          stateListener = null;
        };
      },
      onNavigateView: (listener) => {
        navListener = listener;
        return () => {
          navListener = null;
        };
      },
      invokeAction: async (direction, connectorId, actionId, payload) => {
        invokedActions.push({ direction, connectorId, actionId, payload });
        return { ok: true };
      },
      filters: {
        setMode: async () => sampleState,
        toggleExcluded: async () => sampleState,
        toggleAttachments: async () => {
          throw new Error("Cannot enable attachments for an excluded chat.");
        },
        refreshChats: async () => sampleState,
      },
      routes: {
        setEnabled: async () => {
          throw new Error("route_toggle_failed");
        },
      },
      checkForUpdates: async () => sampleState,
      downloadAndInstallUpdate: async () => sampleState,
      quitAndInstallUpdate: async () => {},
      exportDiagnostics: async () => {
        throw new Error("diag_failed");
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];
    const unhandledRejections: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandledRejections.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);

    try {
      vi.resetModules();
      g["HTMLElement"] = MockElement;
      g["HTMLInputElement"] = MockInputElement;
      g["document"] = mockDocument;
      g["window"] = { messagingConnector: mockBridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 10));

      // Navigate to connector detail and clear the type="number" field
      navListener!({ kind: "connector", direction: "incoming", id: "test-src" });
      const findNumberInput = () =>
        collectAll(viewHost).find(
          (el): el is MockInputElement =>
            el instanceof MockInputElement && el.type === "number",
        )!;
      const numInput1 = findNumberInput();
      expect(numInput1.value).toBe("7");
      numInput1.focus();
      numInput1.value = "";
      numInput1.dispatchEvent("input");

      // Simulate onStateChanged tick while field is empty: must remain "" (NOT "0"!)
      stateListener!(sampleState);
      const numInput2 = findNumberInput();
      expect(numInput2.value).toBe("");

      // Submit empty optional numeric field -> ignored cleanly; then type "14" and submit -> 14
      const form1 = collectAll(viewHost).find((el) => el.tagName === "form")!;
      form1.dispatchEvent("submit");
      await new Promise((r) => setTimeout(r, 10));
      expect(invokedActions[0]!.payload).toEqual({});

      const numInput3 = findNumberInput();
      numInput3.value = "14";
      numInput3.dispatchEvent("input");
      const form2 = collectAll(viewHost).find((el) => el.tagName === "form")!;
      form2.dispatchEvent("submit");
      await new Promise((r) => setTimeout(r, 10));
      expect(invokedActions[1]!.payload).toEqual({ backfillDays: 14 });

      // Trigger rejected route toggle -> caught and shown in global error banner
      navListener!({ kind: "overview" });
      const routeCheckbox = collectAll(viewHost).find(
        (el) => el.dataset["focusKey"] === "route:test-src:sink-1",
      ) as MockInputElement;
      routeCheckbox.checked = false;
      routeCheckbox.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 10));
      expect(globalErr.textContent).toContain("route_toggle_failed");
      expect(globalErr.classList.contains("hidden")).toBe(false);

      // Trigger rejected filters.toggleAttachments -> caught and shown in global error banner
      navListener!({ kind: "filters", id: "test-src" });
      const attCheckbox = collectAll(viewHost).find(
        (el) => el.dataset["focusKey"] === "filter-att:test-src:c-excl",
      ) as MockInputElement;
      attCheckbox.checked = true;
      attCheckbox.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 10));
      expect(globalErr.textContent).toContain("Cannot enable attachments for an excluded chat.");

      expect(unhandledRejections).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
    }
  });

  it("enforces hardened BrowserWindow sandbox preferences, CSP, and zero connector coupling in host/UI", () => {
    expect(CONTROL_WINDOW_WEB_PREFERENCES).toEqual({
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
      webviewTag: false,
      allowRunningInsecureContent: false,
    });

    const uiDir = fileURLToPath(new URL("../src/ui", import.meta.url));
    const runtimeDir = fileURLToPath(new URL("../src/runtime", import.meta.url));
    const appHtml = fs.readFileSync(path.join(uiDir, "app.html"), "utf8");
    expect(appHtml).toContain("<title>Messaging Connector</title>");
    expect(appHtml).toContain("Content-Security-Policy");
    expect(appHtml).toContain("default-src 'none'");
    expect(appHtml).toContain("script-src 'self'");
    expect(appHtml).toContain("connect-src 'none'");

    const genericFiles = [
      path.join(runtimeDir, "desktop-host-service.ts"),
      path.join(uiDir, "app.html"),
      path.join(uiDir, "renderer.ts"),
      path.join(uiDir, "preload.cts"),
      path.join(uiDir, "ipc-types.ts"),
      path.join(uiDir, "control-window.ts"),
    ];
    const forbiddenTokens = [
      "apple-messages",
      "whatsapp",
      "google-messages",
      "ingest.mnevie.com",
      "texting",
    ];
    for (const filePath of genericFiles) {
      const text = fs.readFileSync(filePath, "utf8");
      for (const token of forbiddenTokens) {
        expect(text.toLowerCase()).not.toContain(token);
      }
    }
  });

  it("renders Google Messages, Filters sub-item, and QR pairing UiBlocks automatically in schema-driven renderer.ts", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const controllers: Array<{ dispose(): void }> = [];

    const stubProtocol = createStubGoogleMessagesTransport({
      qrPayload: "https://g.co/messages/pair#c=renderer-smoke-qr",
    });

    const createInMemoryWorkerTransport = (): WorkerTransport => {
      const toWorker = new EventEmitter();
      const toMain = new EventEmitter();
      const queuedToMain: unknown[] = [];
      let mainSubscribed = false;

      const port: ParentPortLike = {
        postMessage: (msg) =>
          queueMicrotask(() => {
            if (!mainSubscribed) queuedToMain.push(msg);
            else toMain.emit("message", msg);
          }),
        on: (_ev, listener) => toWorker.on("message", listener),
        off: (_ev, listener) => toWorker.off("message", listener),
      };

      const controller = createGoogleMessagesWorkerController(port, {
        createProtocolClient: () => stubProtocol,
      });
      controllers.push(controller);

      return {
        postMessage: (msg) => queueMicrotask(() => toWorker.emit("message", { data: msg })),
        onMessage: (listener) => {
          mainSubscribed = true;
          toMain.on("message", listener);
          while (queuedToMain.length > 0) {
            const buffered = queuedToMain.shift();
            queueMicrotask(() => listener(buffered));
          }
          return () => toMain.off("message", listener);
        },
        onExit: (listener) => {
          toMain.on("exit", listener);
          return () => toMain.off("exit", listener);
        },
        kill: () => true,
      };
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginConfigOverrides: {
        "apple-messages": { autoStartSync: false, watchChatDb: false },
        whatsapp: { autoStartWorker: false },
        "google-messages": {
          autoStartWorker: false,
          autoConnect: false,
          createWorkerTransport: createInMemoryWorkerTransport,
        },
      },
    });

    class DomClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    class DomElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new DomClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: DomNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: DomNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: DomNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: DomNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof DomDocumentFragment) this.children.push(...n.children);
          else this.children.push(n);
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      reportValidity() {
        return true;
      }
      focus() {
        domDoc.activeElement = this;
      }
    }

    class DomInputElement extends DomElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class DomTextNode {
      constructor(public textContent: string) {}
    }

    class DomDocumentFragment {
      readonly children: DomNode[] = [];
      append(...nodes: DomNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: DomNode) {
        this.children.push(node);
        return node;
      }
    }

    type DomNode = DomElement | DomTextNode | DomDocumentFragment;

    const byId = new Map<string, DomElement>();
    const brandTitle = new DomElement("div");
    brandTitle.id = "brand-title";
    const sidebarMeta = new DomElement("div");
    sidebarMeta.id = "sidebar-meta";
    const navList = new DomElement("nav");
    navList.id = "nav-list";
    const globalErr = new DomElement("div");
    globalErr.id = "global-error-banner";
    const viewHost = new DomElement("div");
    viewHost.id = "view-host";
    for (const el of [brandTitle, sidebarMeta, navList, globalErr, viewHost]) {
      byId.set(el.id, el);
    }

    const collectAll = (root: DomNode, out: DomElement[] = []): DomElement[] => {
      if (root instanceof DomElement || root instanceof DomDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof DomElement) out.push(child);
          collectAll(child, out);
        }
      }
      return out;
    };

    const domDoc = {
      activeElement: null as DomElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new DomInputElement() : new DomElement(tag),
      createDocumentFragment: () => new DomDocumentFragment(),
      createTextNode: (text: string) => new DomTextNode(text),
      getElementById: (id: string) =>
        byId.get(id) ?? collectAll(viewHost).find((el) => el.id === id) ?? null,
      querySelectorAll: (selector: string) =>
        selector === "[data-focus-key]"
          ? [...collectAll(navList), ...collectAll(viewHost)].filter((el) =>
              Boolean(el.dataset["focusKey"]),
            )
          : [],
    };

    let navListener: ((view: DesktopNavView) => void) | null = null;
    const bridge: MessagingConnectorBridge = {
      getState: async () => host.getUiState(),
      onStateChanged: (listener) => host.onStateChanged(listener),
      onNavigateView: (listener) => {
        navListener = listener;
        return () => {
          navListener = null;
        };
      },
      invokeAction: (dir, id, actionId, payload) => host.invokeAction(dir, id, actionId, payload),
      filters: host.filters,
      routes: host.routes,
      checkForUpdates: () => host.checkForUpdates(),
      downloadAndInstallUpdate: () => host.downloadAndInstallUpdate(),
      quitAndInstallUpdate: async () => host.quitAndInstallUpdate(),
      exportDiagnostics: (scope) => host.exportDiagnostics(scope),
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = DomElement;
      g["HTMLInputElement"] = DomInputElement;
      g["document"] = domDoc;
      g["window"] = { messagingConnector: bridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 20));

      // Sidebar renders Google Messages and its Filters sub-item automatically
      const navButtons = collectAll(navList);
      expect(
        navButtons.some((el) => el.dataset["focusKey"] === "nav:incoming:google-messages"),
      ).toBe(true);
      expect(
        navButtons.some((el) => el.dataset["focusKey"] === "nav:filters:google-messages"),
      ).toBe(true);

      // Trigger QR pairing action and navigate to Google Messages detail view
      const pairRes = await host.invokeAction("incoming", "google-messages", "start_pairing");
      expect(pairRes.ok).toBe(true);
      navListener!({ kind: "connector", direction: "incoming", id: "google-messages" });
      await new Promise((r) => setTimeout(r, 20));

      const detailElements = collectAll(viewHost);
      const qrImg = detailElements.find((el) => el.tagName === "img");
      expect(qrImg).toBeDefined();
      expect(qrImg!.src).toMatch(/^data:image\/png;base64,/);
      expect(
        detailElements.some((el) => el.textContent.includes("Google Messages Device Pairing")),
      ).toBe(true);

      // Navigate to Google Messages Filters view
      navListener!({ kind: "filters", id: "google-messages" });
      await new Promise((r) => setTimeout(r, 10));
      const filterElements = collectAll(viewHost);
      expect(
        filterElements.some((el) => el.textContent.includes("Google Messages › Filters")),
      ).toBe(true);
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
      await host.stop();
      for (const c of controllers) {
        c.dispose();
      }
    }
  });

  it("boots google-messages from packaged connectors.config.json without overrides and makes zero unsolicited network calls on macOS and Windows", async () => {
    const networkCalls: Array<{ kind: string; url: string }> = [];
    const origFetch = globalThis.fetch;
    const origWebSocket = globalThis.WebSocket;

    globalThis.fetch = (async (input: Parameters<typeof fetch>[0]) => {
      networkCalls.push({ kind: "fetch", url: String(input) });
      throw new Error(`Unexpected fetch on boot: ${String(input)}`);
    }) as typeof fetch;

    globalThis.WebSocket = class SpyWebSocket {
      constructor(url: string | URL) {
        networkCalls.push({ kind: "WebSocket", url: String(url) });
        throw new Error(`Unexpected WebSocket on boot: ${String(url)}`);
      }
    } as unknown as typeof WebSocket;

    try {
      for (const platformKind of ["macos", "windows"] as const) {
        const dir = makeTempDir();
        const { adapters } = createTestHostAdapters(dir, platformKind);
        const host = await startDesktopHostService({
          userDataDir: dir,
          platformKind,
          adapters,
          secretStoreFactory: () => createInMemorySecretStore(),
          // Intentionally omit google-messages override to verify real defaultConfig (autoStartWorker: true, autoConnect: true)
          pluginConfigOverrides: {
            "apple-messages": { autoStartSync: false, watchChatDb: false },
            whatsapp: { autoStartWorker: false },
          },
        });

        try {
          const state = host.getUiState();
          const gmsg = state.incoming.find((s) => s.manifest.id === "google-messages");
          expect(gmsg?.available).toBe(true);
          expect(gmsg?.snapshot?.status).toBe("disconnected");
          expect(
            fs.existsSync(
              path.join(dir, "outgoing", "mnevie", "sources", "google-messages", "connector.db"),
            ),
          ).toBe(true);
        } finally {
          await host.stop();
        }
      }

      expect(networkCalls).toEqual([]);
    } finally {
      globalThis.fetch = origFetch;
      globalThis.WebSocket = origWebSocket;
    }
  });

  it("toggles live Google Messages chat exclusions, attachments, and filter mode through schema-driven renderer.ts", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const controllers: Array<{ dispose(): void }> = [];

    const stubProtocol = createStubGoogleMessagesTransport({
      qrPayload: "https://g.co/messages/pair#c=filter-toggle-qr",
    });

    const createInMemoryWorkerTransport = (): WorkerTransport => {
      const toWorker = new EventEmitter();
      const toMain = new EventEmitter();
      const queuedToMain: unknown[] = [];
      let mainSubscribed = false;

      const port: ParentPortLike = {
        postMessage: (msg) =>
          queueMicrotask(() => {
            if (!mainSubscribed) queuedToMain.push(msg);
            else toMain.emit("message", msg);
          }),
        on: (_ev, listener) => toWorker.on("message", listener),
        off: (_ev, listener) => toWorker.off("message", listener),
      };

      const controller = createGoogleMessagesWorkerController(port, {
        createProtocolClient: () => stubProtocol,
      });
      controllers.push(controller);

      return {
        postMessage: (msg) => queueMicrotask(() => toWorker.emit("message", { data: msg })),
        onMessage: (listener) => {
          mainSubscribed = true;
          toMain.on("message", listener);
          while (queuedToMain.length > 0) {
            const buffered = queuedToMain.shift();
            queueMicrotask(() => listener(buffered));
          }
          return () => toMain.off("message", listener);
        },
        onExit: (listener) => {
          toMain.on("exit", listener);
          return () => toMain.off("exit", listener);
        },
        kill: () => true,
      };
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginConfigOverrides: {
        "apple-messages": { autoStartSync: false, watchChatDb: false },
        whatsapp: { autoStartWorker: false },
        "google-messages": {
          autoStartWorker: false,
          autoConnect: false,
          createWorkerTransport: createInMemoryWorkerTransport,
        },
      },
    });

    class DomClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    class DomElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new DomClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: DomNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: DomNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: DomNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: DomNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof DomDocumentFragment) this.children.push(...n.children);
          else this.children.push(n);
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      dispatchEvent(type: string) {
        for (const fn of this.listeners.get(type) ?? []) {
          fn({ preventDefault: () => {} });
        }
      }
      reportValidity() {
        return true;
      }
      focus() {
        domDoc.activeElement = this;
      }
    }

    class DomInputElement extends DomElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class DomTextNode {
      constructor(public textContent: string) {}
    }

    class DomDocumentFragment {
      readonly children: DomNode[] = [];
      append(...nodes: DomNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: DomNode) {
        this.children.push(node);
        return node;
      }
    }

    type DomNode = DomElement | DomTextNode | DomDocumentFragment;

    const byId = new Map<string, DomElement>();
    const brandTitle = new DomElement("div");
    brandTitle.id = "brand-title";
    const sidebarMeta = new DomElement("div");
    sidebarMeta.id = "sidebar-meta";
    const navList = new DomElement("nav");
    navList.id = "nav-list";
    const globalErr = new DomElement("div");
    globalErr.id = "global-error-banner";
    const viewHost = new DomElement("div");
    viewHost.id = "view-host";
    for (const el of [brandTitle, sidebarMeta, navList, globalErr, viewHost]) {
      byId.set(el.id, el);
    }

    const collectAll = (root: DomNode, out: DomElement[] = []): DomElement[] => {
      if (root instanceof DomElement || root instanceof DomDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof DomElement) out.push(child);
          collectAll(child, out);
        }
      }
      return out;
    };

    const domDoc = {
      activeElement: null as DomElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new DomInputElement() : new DomElement(tag),
      createDocumentFragment: () => new DomDocumentFragment(),
      createTextNode: (text: string) => new DomTextNode(text),
      getElementById: (id: string) =>
        byId.get(id) ?? collectAll(viewHost).find((el) => el.id === id) ?? null,
      querySelectorAll: (selector: string) =>
        selector === "[data-focus-key]"
          ? [...collectAll(navList), ...collectAll(viewHost)].filter((el) =>
              Boolean(el.dataset["focusKey"]),
            )
          : [],
    };

    let navListener: ((view: DesktopNavView) => void) | null = null;
    const bridge: MessagingConnectorBridge = {
      getState: async () => host.getUiState(),
      onStateChanged: (listener) => host.onStateChanged(listener),
      onNavigateView: (listener) => {
        navListener = listener;
        return () => {
          navListener = null;
        };
      },
      invokeAction: (dir, id, actionId, payload) => host.invokeAction(dir, id, actionId, payload),
      filters: host.filters,
      routes: host.routes,
      checkForUpdates: () => host.checkForUpdates(),
      downloadAndInstallUpdate: () => host.downloadAndInstallUpdate(),
      quitAndInstallUpdate: async () => host.quitAndInstallUpdate(),
      exportDiagnostics: (scope) => host.exportDiagnostics(scope),
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = DomElement;
      g["HTMLInputElement"] = DomInputElement;
      g["document"] = domDoc;
      g["window"] = { messagingConnector: bridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 20));

      const pairRes = await host.invokeAction("incoming", "google-messages", "start_pairing");
      expect(pairRes.ok).toBe(true);

      await stubProtocol.emitPaired({
        pairKey: "filter-pair-key",
        sessionToken: "filter-session-tok",
        deviceId: "filter-dev-1",
        mobileId: "filter-mob-1",
        pairedAtIso: "2026-12-04T00:00:00.000Z",
        accountPhoneE164: "+15550007777",
        accountDisplayName: "Filter Phone",
      });
      await stubProtocol.emitConversations([
        {
          threadId: "thread-live-1",
          title: "Live Filter Chat",
          isGroup: false,
          isRcs: true,
          protocol: "rcs",
          lastMessageAtMs: Date.parse("2026-12-04T01:00:00.000Z"),
        },
      ]);
      await new Promise((r) => setTimeout(r, 20));

      navListener!({ kind: "filters", id: "google-messages" });
      await new Promise((r) => setTimeout(r, 20));

      const findByFocusKey = (key: string) =>
        collectAll(viewHost).find((el) => el.dataset["focusKey"] === key);

      const attToggle = findByFocusKey("filter-att:google-messages:gmsg:thread-live-1") as DomInputElement;
      expect(attToggle).toBeDefined();
      expect(attToggle.checked).toBe(false);
      attToggle.checked = true;
      attToggle.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 20));

      let filterState = host
        .getUiState()
        .incoming.find((s) => s.manifest.id === "google-messages")?.filterState;
      expect(filterState?.chats[0]?.attachmentsEnabled).toBe(true);

      const syncToggle = findByFocusKey("filter-sync:google-messages:gmsg:thread-live-1") as DomInputElement;
      expect(syncToggle).toBeDefined();
      expect(syncToggle.checked).toBe(true);
      syncToggle.checked = false;
      syncToggle.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 20));

      filterState = host
        .getUiState()
        .incoming.find((s) => s.manifest.id === "google-messages")?.filterState;
      expect(filterState?.excludedCount).toBe(1);
      expect(filterState?.includedCount).toBe(0);

      const modeSelect = findByFocusKey("filter-mode:google-messages")!;
      expect(modeSelect).toBeDefined();
      modeSelect.value = "opt_in";
      modeSelect.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 20));

      filterState = host
        .getUiState()
        .incoming.find((s) => s.manifest.id === "google-messages")?.filterState;
      expect(filterState?.filterMode).toBe("opt_in");
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
      await host.stop();
      for (const c of controllers) {
        c.dispose();
      }
    }
  });

  it("persists per-route enablement overrides in routes.json across restarts and recovers safely from corrupt JSON", async () => {
    const dir = makeTempDir();
    const connectorsConfig: ConnectorAppConfig = {
      incoming: [
        { id: "src-a", package: "@mnevie/fake-src-a", enabled: true, config: {} },
        { id: "src-b", package: "@mnevie/fake-src-b", enabled: true, config: {} },
      ],
      outgoing: [
        { id: "out-1", package: "@mnevie/fake-out-1", enabled: true, config: {} },
        { id: "out-2", package: "@mnevie/fake-out-2", enabled: true, config: {} },
      ],
      routes: [
        { incomingId: "src-a", outgoingId: "out-1", enabled: true },
        // Omit (src-a, out-2), (src-b, out-1), (src-b, out-2) to verify ensureRouteMatrix defaults them to false
      ],
    };

    const pluginOverrides = {
      "@mnevie/fake-src-a": createFakeIncomingPlugin({ id: "src-a", displayName: "Source A" }),
      "@mnevie/fake-src-b": createFakeIncomingPlugin({ id: "src-b", displayName: "Source B" }),
      "@mnevie/fake-out-1": createFakeOutgoingPlugin({ id: "out-1", displayName: "Out 1" }),
      "@mnevie/fake-out-2": createFakeOutgoingPlugin({ id: "out-2", displayName: "Out 2" }),
    };

    const host1 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createTestHostAdapters(dir, "macos").adapters,
      connectorsConfig,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides,
    });

    try {
      const initialRoutes = host1.getUiState().routes;
      expect(initialRoutes).toHaveLength(4);
      expect(initialRoutes.find((r) => r.incomingId === "src-a" && r.outgoingId === "out-1")?.enabled).toBe(
        true,
      );
      expect(initialRoutes.find((r) => r.incomingId === "src-b" && r.outgoingId === "out-2")?.enabled).toBe(
        false,
      );

      await host1.routes.setEnabled("src-a", "out-1", false);
      await host1.routes.setEnabled("src-b", "out-2", true);

      const routesJsonPath = path.join(dir, "routes.json");
      expect(fs.existsSync(routesJsonPath)).toBe(true);
      const saved = JSON.parse(fs.readFileSync(routesJsonPath, "utf8")) as {
        version: number;
        routes: Array<{ incomingId: string; outgoingId: string; enabled: boolean }>;
      };
      expect(saved.version).toBe(1);
      expect(saved.routes).toContainEqual({ incomingId: "src-a", outgoingId: "out-1", enabled: false });
      expect(saved.routes).toContainEqual({ incomingId: "src-b", outgoingId: "out-2", enabled: true });
    } finally {
      await host1.stop();
    }

    // Restart on the same userDataDir and verify overrides survived
    const host2 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createTestHostAdapters(dir, "macos").adapters,
      connectorsConfig,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides,
    });

    try {
      const restored = host2.getUiState().routes;
      expect(restored.find((r) => r.incomingId === "src-a" && r.outgoingId === "out-1")?.enabled).toBe(
        false,
      );
      expect(restored.find((r) => r.incomingId === "src-b" && r.outgoingId === "out-2")?.enabled).toBe(
        true,
      );
      expect(restored.find((r) => r.incomingId === "src-a" && r.outgoingId === "out-2")?.enabled).toBe(
        false,
      );
    } finally {
      await host2.stop();
    }

    // Corrupt routes.json and verify startup recovers safely to base connectorsConfig.routes
    fs.writeFileSync(path.join(dir, "routes.json"), "{corrupt-json", "utf8");
    const recoveredErrors: unknown[] = [];
    const host3 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createTestHostAdapters(dir, "macos").adapters,
      connectorsConfig,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides,
      onError: (err) => recoveredErrors.push(err),
    });

    try {
      expect(recoveredErrors.length).toBeGreaterThanOrEqual(1);
      const fallbackRoutes = host3.getUiState().routes;
      expect(
        fallbackRoutes.find((r) => r.incomingId === "src-a" && r.outgoingId === "out-1")?.enabled,
      ).toBe(true);
      expect(
        fallbackRoutes.find((r) => r.incomingId === "src-b" && r.outgoingId === "out-2")?.enabled,
      ).toBe(false);
    } finally {
      await host3.stop();
    }
  });

  it("renders Overview Routing Matrix and Outgoing destination Routing card with status, queue/drop/fail telemetry, and toggle dispatch", async () => {
    class MockClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    class MockElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new MockClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: MockNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: MockNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof MockDocumentFragment) this.children.push(...n.children);
          else this.children.push(n);
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      dispatchEvent(type: string) {
        for (const fn of this.listeners.get(type) ?? []) {
          fn({ preventDefault: () => {} });
        }
      }
      reportValidity() {
        return true;
      }
      focus() {
        mockDocument.activeElement = this;
      }
    }

    class MockInputElement extends MockElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class MockTextNode {
      constructor(public textContent: string) {}
    }

    class MockDocumentFragment {
      readonly children: MockNode[] = [];
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
    }

    type MockNode = MockElement | MockTextNode | MockDocumentFragment;

    const byId = new Map<string, MockElement>();
    const brandTitle = new MockElement("div");
    brandTitle.id = "brand-title";
    const sidebarMeta = new MockElement("div");
    sidebarMeta.id = "sidebar-meta";
    const navList = new MockElement("nav");
    navList.id = "nav-list";
    const globalErr = new MockElement("div");
    globalErr.id = "global-error-banner";
    const viewHost = new MockElement("div");
    viewHost.id = "view-host";
    for (const el of [brandTitle, sidebarMeta, navList, globalErr, viewHost]) {
      byId.set(el.id, el);
    }

    const collectAll = (root: MockNode, out: MockElement[] = []): MockElement[] => {
      if (root instanceof MockElement || root instanceof MockDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof MockElement) out.push(child);
          collectAll(child, out);
        }
      }
      return out;
    };

    const mockDocument = {
      activeElement: null as MockElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new MockInputElement() : new MockElement(tag),
      createDocumentFragment: () => new MockDocumentFragment(),
      createTextNode: (text: string) => new MockTextNode(text),
      getElementById: (id: string) =>
        byId.get(id) ?? collectAll(viewHost).find((el) => el.id === id) ?? null,
      querySelectorAll: (selector: string) =>
        selector === "[data-focus-key]"
          ? [...collectAll(navList), ...collectAll(viewHost)].filter((el) =>
              Boolean(el.dataset["focusKey"]),
            )
          : [],
    };

    const routeCalls: Array<{ incomingId: string; outgoingId: string; enabled: boolean }> = [];
    let navListener: ((view: DesktopNavView) => void) | null = null;

    let currentMockState: AppUiState = {
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: "macos",
      updaterStatus: { state: "idle" },
      incoming: [
        {
          manifest: {
            apiVersion: "1.0",
            id: "src-1",
            direction: "incoming",
            displayName: "Source One",
            subtitle: "First source",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          },
        },
        {
          manifest: {
            apiVersion: "1.0",
            id: "src-2",
            direction: "incoming",
            displayName: "Source Two",
            subtitle: "Second source",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          },
        },
      ],
      outgoing: [
        {
          manifest: {
            apiVersion: "1.0",
            id: "out-1",
            direction: "outgoing",
            displayName: "Primary Sink",
            subtitle: "Fast sink",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          },
        },
        {
          manifest: {
            apiVersion: "1.0",
            id: "out-2",
            direction: "outgoing",
            displayName: "Secondary Sink",
            subtitle: "Slow sink",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          },
        },
      ],
      routes: [
        {
          incomingId: "src-1",
          outgoingId: "out-1",
          enabled: true,
          queuedEvents: 0,
          droppedEvents: 0,
          deliveredEvents: 12,
          failedDeliveries: 0,
          lastError: null,
          lastDeliveredAtIso: "2026-12-04T10:15:30.000Z",
        },
        {
          incomingId: "src-1",
          outgoingId: "out-2",
          enabled: false,
          queuedEvents: 0,
          droppedEvents: 0,
          deliveredEvents: 0,
          failedDeliveries: 0,
          lastError: null,
          lastDeliveredAtIso: null,
        },
        {
          incomingId: "src-2",
          outgoingId: "out-2",
          enabled: true,
          queuedEvents: 4,
          droppedEvents: 2,
          deliveredEvents: 3,
          failedDeliveries: 1,
          lastError: "slow_sink_timeout",
          lastDeliveredAtIso: "2026-12-04T10:14:00.000Z",
        },
      ],
      lastError: null,
    };

    const mockBridge: MessagingConnectorBridge = {
      getState: async () => currentMockState,
      onStateChanged: () => () => {},
      onNavigateView: (listener) => {
        navListener = listener;
        return () => {
          navListener = null;
        };
      },
      invokeAction: async () => ({ ok: true }),
      filters: {
        setMode: async () => currentMockState,
        toggleExcluded: async () => currentMockState,
        toggleAttachments: async () => currentMockState,
        refreshChats: async () => currentMockState,
      },
      routes: {
        setEnabled: async (incomingId, outgoingId, enabled) => {
          routeCalls.push({ incomingId, outgoingId, enabled });
          currentMockState = {
            ...currentMockState,
            routes: currentMockState.routes.map((r) =>
              r.incomingId === incomingId && r.outgoingId === outgoingId
                ? { ...r, enabled }
                : r,
            ),
          };
          return currentMockState;
        },
      },
      checkForUpdates: async () => currentMockState,
      downloadAndInstallUpdate: async () => currentMockState,
      quitAndInstallUpdate: async () => {},
      exportDiagnostics: async () => {
        throw new Error("unused");
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = MockElement;
      g["HTMLInputElement"] = MockInputElement;
      g["document"] = mockDocument;
      g["window"] = { messagingConnector: mockBridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 15));

      const overviewEls = collectAll(viewHost);
      const overviewTexts = overviewEls.map((el) => el.textContent);
      expect(overviewTexts).toContain("Active");
      expect(overviewTexts).toContain("Paused");
      expect(overviewTexts).toContain("Degraded");
      expect(overviewTexts).toContain("2 dropped · 1 failed");
      expect(overviewTexts).toContain("slow_sink_timeout");
      expect(overviewTexts).toContain("Last: 10:15:30 UTC");

      const ovToggle = overviewEls.find(
        (el) => el.dataset["focusKey"] === "route:src-1:out-1",
      ) as MockInputElement;
      expect(ovToggle).toBeDefined();
      const ovRouteKeys = overviewEls
        .map((el) => el.dataset["focusKey"])
        .filter((k): k is string => Boolean(k?.startsWith("route:")));
      expect(new Set(ovRouteKeys).size).toBe(ovRouteKeys.length);
      ovToggle.focus();
      expect(ovToggle.checked).toBe(true);
      ovToggle.checked = false;
      ovToggle.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 15));
      expect(routeCalls[0]).toEqual({ incomingId: "src-1", outgoingId: "out-1", enabled: false });
      expect(mockDocument.activeElement?.dataset["focusKey"]).toBe("route:src-1:out-1");

      // Navigate to Outgoing -> Secondary Sink (out-2) and verify per-destination Routing card
      navListener!({ kind: "connector", direction: "outgoing", id: "out-2" });
      await new Promise((r) => setTimeout(r, 15));

      const destEls = collectAll(viewHost);
      const destTexts = destEls.map((el) => el.textContent);
      expect(destTexts).toContain("Routing");
      expect(destTexts).toContain("Source One");
      expect(destTexts).toContain("Source Two");
      expect(destTexts).toContain("Degraded");
      // Primary Sink (out-1) route should NOT appear in Secondary Sink (out-2) table
      expect(
        destEls.some((el) => el.dataset["focusKey"] === "dest-route:src-1:out-1"),
      ).toBe(false);

      const destFocusKeys = destEls
        .map((el) => el.dataset["focusKey"])
        .filter((k): k is string => Boolean(k));
      expect(new Set(destFocusKeys).size).toBe(destFocusKeys.length);

      const destToggle = destEls.find(
        (el) => el.dataset["focusKey"] === "dest-route:src-1:out-2",
      ) as MockInputElement;
      expect(destToggle).toBeDefined();
      destToggle.focus();
      expect(destToggle.checked).toBe(false);
      destToggle.checked = true;
      destToggle.dispatchEvent("change");
      await new Promise((r) => setTimeout(r, 15));
      expect(routeCalls[1]).toEqual({ incomingId: "src-1", outgoingId: "out-2", enabled: true });
      expect(mockDocument.activeElement?.dataset["focusKey"]).toBe("dest-route:src-1:out-2");
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
    }
  });

  it("handles concurrent routes.setEnabled calls without losing routes.json updates or leaving temp files", async () => {
    const dir = makeTempDir();
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createTestHostAdapters(dir, "macos").adapters,
      connectorsConfig: {
        incoming: [
          { id: "in1", package: "@mnevie/fake-in1", enabled: true, config: {} },
          { id: "in2", package: "@mnevie/fake-in2", enabled: true, config: {} },
        ],
        outgoing: [
          { id: "out1", package: "@mnevie/fake-out1", enabled: true, config: {} },
          { id: "out2", package: "@mnevie/fake-out2", enabled: true, config: {} },
        ],
        routes: [
          { incomingId: "in1", outgoingId: "out1", enabled: true },
          { incomingId: "in2", outgoingId: "out1", enabled: false },
        ],
      },
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/fake-in1": createFakeIncomingPlugin({ id: "in1", displayName: "In 1" }),
        "@mnevie/fake-in2": createFakeIncomingPlugin({ id: "in2", displayName: "In 2" }),
        "@mnevie/fake-out1": createFakeOutgoingPlugin({ id: "out1", displayName: "Out 1" }),
        "@mnevie/fake-out2": createFakeOutgoingPlugin({ id: "out2", displayName: "Out 2" }),
      },
    });

    try {
      await Promise.all([
        host.routes.setEnabled("in1", "out1", false),
        host.routes.setEnabled("in2", "out1", true),
        host.routes.setEnabled("in1", "out2", true),
        host.routes.setEnabled("in2", "out2", true),
        host.routes.setEnabled("in2", "out2", false),
      ]);

      const leftoverTmp = fs.readdirSync(dir).filter((name) => name.includes(".tmp-"));
      expect(leftoverTmp).toEqual([]);

      const saved = JSON.parse(fs.readFileSync(path.join(dir, "routes.json"), "utf8")) as {
        version: number;
        routes: Array<{ incomingId: string; outgoingId: string; enabled: boolean }>;
      };
      const byKey = new Map(
        saved.routes.map((r) => [`${r.incomingId}=>${r.outgoingId}`, r.enabled]),
      );
      expect(byKey.get("in1=>out1")).toBe(false);
      expect(byKey.get("in2=>out1")).toBe(true);
      expect(byKey.get("in1=>out2")).toBe(true);
      expect(byKey.get("in2=>out2")).toBe(false);
    } finally {
      await host.stop();
    }
  });

  it("ignores post-stop emitState, ctx.onError, in-flight invokeAction completion, and routes.setEnabled without throwing destroyed-tray errors", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    let trayDestroyed = false;
    adapters.tray = {
      setTooltip: () => {
        if (trayDestroyed) {
          throw new Error("Tray has been destroyed (setTooltip)");
        }
      },
      setTitle: () => {
        if (trayDestroyed) {
          throw new Error("Tray has been destroyed (setTitle)");
        }
      },
      setContextMenu: () => {
        if (trayDestroyed) {
          throw new Error("Tray has been destroyed (setContextMenu)");
        }
      },
      onActivate: () => {},
      getBounds: () => null,
      destroy: () => {
        trayDestroyed = true;
      },
    };

    let releaseAction!: () => void;
    const actionGate = new Promise<void>((resolve) => {
      releaseAction = resolve;
    });
    let capturedOnError: ((err: unknown) => void) | null = null;

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      connectorsConfig: {
        incoming: [{ id: "late-in", package: "@mnevie/fake-late-in", enabled: true, config: {} }],
        outgoing: [{ id: "late-out", package: "@mnevie/fake-late-out", enabled: true, config: {} }],
        routes: [{ incomingId: "late-in", outgoingId: "late-out", enabled: true }],
      },
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/fake-late-in": {
          manifest: {
            apiVersion: "1.0",
            id: "late-in",
            direction: "incoming",
            displayName: "Late In",
            subtitle: "In",
            platforms: ["macos"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          async create(ctx: ConnectorPluginContext) {
            capturedOnError = ctx.onError;
            return {
              async start() {},
              async stop() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              onEvents: () => () => {},
              async invokeAction() {
                await actionGate;
                return { ok: true };
              },
            };
          },
        },
        "@mnevie/fake-late-out": createFakeOutgoingPlugin({ id: "late-out", displayName: "Late Out" }),
      },
    });

    const unhandledRejections: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandledRejections.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);

    const postStopStates: AppUiState[] = [];
    let stoppedFlag = false;
    const unsubState = host.onStateChanged((state) => {
      if (stoppedFlag) {
        postStopStates.push(state);
      }
    });

    try {
      const inFlightAction = host.invokeAction("incoming", "late-in", "slow_action");
      await Promise.resolve();

      stoppedFlag = true;
      await host.stop();
      expect(trayDestroyed).toBe(true);

      // Resolve in-flight invokeAction, trigger ctx.onError, and attempt routes.setEnabled/invokeAction post-stop
      releaseAction();
      const lateActionResult = await inFlightAction;
      expect(lateActionResult).toEqual({ ok: true });

      capturedOnError!(new Error("late_plugin_error"));
      await host.routes.setEnabled("late-in", "late-out", false);
      const postStopInvoke = await host.invokeAction("incoming", "late-in", "slow_action");
      expect(postStopInvoke).toMatchObject({ ok: false, errorCode: "host_stopped" });

      await new Promise((r) => setTimeout(r, 25));

      expect(postStopStates).toEqual([]);
      expect(fs.existsSync(path.join(dir, "routes.json"))).toBe(false);
      expect(unhandledRejections).toEqual([]);
    } finally {
      unsubState();
      process.off("unhandledRejection", onUnhandled);
      releaseAction();
    }
  });

  it("validates destinations.addDestination, rolls back connectors.user.json and SecretStore on hot-load failure, and validates IPC handlers", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "windows");
    let failStart = true;
    let stoppedOnRollback = false;

    const secretStores = new Map<string, ReturnType<typeof createInMemorySecretStore>>();
    const secretStoreFactory = (direction: string, id: string) => {
      const key = `${direction}:${id}`;
      let store = secretStores.get(key);
      if (!store) {
        store = createInMemorySecretStore();
        secretStores.set(key, store);
      }
      return store;
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "windows",
      adapters,
      secretStoreFactory,
      connectorsConfig: {
        incoming: [{ id: "src-1", package: "@mnevie/fake-src-1", enabled: true, config: {} }],
        outgoing: [
          { id: "out-active", package: "@mnevie/fake-out-active", enabled: true, config: {} },
          { id: "out-mac-only", package: "@mnevie/fake-out-mac", enabled: false, config: {} },
          { id: "out-custom", package: "@mnevie/fake-out-custom", enabled: false, config: {} },
        ],
        routes: [{ incomingId: "src-1", outgoingId: "out-active", enabled: true }],
      },
      pluginOverrides: {
        "@mnevie/fake-src-1": createFakeIncomingPlugin({ id: "src-1", displayName: "Source 1" }),
        "@mnevie/fake-out-active": createFakeOutgoingPlugin({
          id: "out-active",
          displayName: "Active Sink",
        }),
        "@mnevie/fake-out-mac": {
          ...createFakeOutgoingPlugin({
            id: "out-mac-only",
            displayName: "Mac Only Sink",
          }),
          manifest: {
            ...createFakeOutgoingPlugin({
              id: "out-mac-only",
              displayName: "Mac Only Sink",
            }).manifest,
            platforms: ["macos"],
          },
        },
        "@mnevie/fake-out-custom": {
          manifest: {
            apiVersion: "1.0",
            id: "out-custom",
            direction: "outgoing",
            displayName: "Custom Sink",
            subtitle: "Config-driven sink",
            platforms: ["macos", "windows"],
            capabilities: { diagnostics: true },
            configSchema: {
              type: "object",
              properties: {
                endpointUrl: { type: "string", title: "Endpoint URL" },
                apiKey: { type: "password", title: "API Key" },
              },
              required: ["endpointUrl", "apiKey"],
              additionalProperties: false,
            },
          },
          async create() {
            return {
              async start() {
                if (failStart) {
                  throw new Error("destination_start_failed");
                }
              },
              async stop() {
                stoppedOnRollback = true;
              },
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
              exportDiagnostics: async () =>
                buildSanitizedDiagnosticsSnapshot({
                  appId: "test-out-custom",
                  clientVersion: "0.1.0",
                  status: "connected",
                  counters: {},
                }),
            };
          },
        },
      },
    });

    // Override platforms for out-mac-only via pluginOverrides after checking? No, createFakeOutgoingPlugin sets macos+windows.
    // Let's verify catalog + validation + rollback + IPC handlers cleanly:
    try {
      const catalog = await host.destinations.listCatalog();
      expect(catalog.map((c) => c.id)).toEqual(["out-mac-only", "out-custom"]);

      // Validation error: missing required API Key
      const invalidRes = await host.destinations.addDestination({
        id: "out-custom",
        config: { endpointUrl: "https://sink.example.invalid" },
      });
      expect(invalidRes.ok).toBe(false);
      expect(invalidRes.errorCode).toBe("invalid_destination_config");
      expect(invalidRes.errorMessage).toContain("API Key");
      expect(fs.existsSync(path.join(dir, "connectors.user.json"))).toBe(false);

      // Already enabled destination rejected
      const dupRes = await host.destinations.addDestination({ id: "out-active", config: {} });
      expect(dupRes.ok).toBe(false);
      expect(dupRes.errorCode).toBe("destination_already_enabled");

      // Unknown destination rejected
      const missingRes = await host.destinations.addDestination({ id: "nonexistent", config: {} });
      expect(missingRes.ok).toBe(false);
      expect(missingRes.errorCode).toBe("destination_not_found");

      // Unavailable platform destination rejected
      const unavailRes = await host.destinations.addDestination({ id: "out-mac-only", config: {} });
      expect(unavailRes.ok).toBe(false);
      expect(unavailRes.errorCode).toBe("destination_unavailable");

      // Rollback when start() throws
      const failRes = await host.destinations.addDestination({
        id: "out-custom",
        config: {
          endpointUrl: "https://sink.example.invalid",
          apiKey: "rollback-secret-123",
        },
      });
      expect(failRes.ok).toBe(false);
      expect(failRes.errorMessage).toContain("destination_start_failed");
      expect(stoppedOnRollback).toBe(true);
      expect(fs.existsSync(path.join(dir, "connectors.user.json"))).toBe(false);
      expect(fs.existsSync(path.join(dir, "routes.json"))).toBe(false);
      expect(await secretStores.get("outgoing:out-custom")?.getSecret("config:apiKey")).toBeNull();
      expect((await host.destinations.listCatalog()).map((c) => c.id)).toContain("out-custom");

      // Retry after start() recovers via IPC handlers
      failStart = false;
      const handlers = new Map<string, (event: unknown, ...args: unknown[]) => unknown>();
      const fakeIpc: IpcMainLike = {
        handle: (channel, listener) => {
          handlers.set(channel, listener);
        },
        removeHandler: (channel) => {
          handlers.delete(channel);
        },
      };
      const disposeIpc = registerControlWindowIpcHandlers(host, fakeIpc);
      try {
        const ipcCatalog = (await handlers.get("mc:destinations:list-catalog")!({})) as Array<{
          id: string;
        }>;
        expect(ipcCatalog.map((c) => c.id)).toEqual(["out-mac-only", "out-custom"]);

        await expect(handlers.get("mc:destinations:add")!({}, "not-an-object")).rejects.toThrow(
          /Invalid IPC argument "input"/,
        );
        await expect(handlers.get("mc:destinations:add")!({}, { id: "  " })).rejects.toThrow(
          /Invalid IPC argument "id"/,
        );
        await expect(
          handlers.get("mc:destinations:add")!({}, { id: "out-custom", config: ["bad"] }),
        ).rejects.toThrow(/Invalid IPC argument "config"/);

        const ipcAddRes = (await handlers.get("mc:destinations:add")!(
          {},
          {
            id: "out-custom",
            config: {
              endpointUrl: "https://sink.example.invalid",
              apiKey: "valid-secret-456",
            },
          },
        )) as { ok: boolean };
        expect(ipcAddRes.ok).toBe(true);
        expect(await secretStores.get("outgoing:out-custom")?.getSecret("config:apiKey")).toBe(
          "valid-secret-456",
        );
      } finally {
        disposeIpc();
      }
    } finally {
      await host.stop();
    }
  });

  it("renders + Add destination catalog, empty state, masked password inputs, and navigates to newly added destination in renderer.ts", async () => {
    class MockClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    class MockElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new MockClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: MockNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: MockNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof MockDocumentFragment) this.children.push(...n.children);
          else this.children.push(n);
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      dispatchEvent(type: string) {
        for (const fn of this.listeners.get(type) ?? []) {
          fn({ preventDefault: () => {} });
        }
      }
      reportValidity() {
        return true;
      }
      focus() {
        mockDocument.activeElement = this;
      }
    }

    class MockInputElement extends MockElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class MockTextNode {
      constructor(public textContent: string) {}
    }

    class MockDocumentFragment {
      readonly children: MockNode[] = [];
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
    }

    type MockNode = MockElement | MockTextNode | MockDocumentFragment;

    const byId = new Map<string, MockElement>();
    const brandTitle = new MockElement("div");
    brandTitle.id = "brand-title";
    const sidebarMeta = new MockElement("div");
    sidebarMeta.id = "sidebar-meta";
    const navList = new MockElement("nav");
    navList.id = "nav-list";
    const globalErr = new MockElement("div");
    globalErr.id = "global-error-banner";
    const viewHost = new MockElement("div");
    viewHost.id = "view-host";
    for (const el of [brandTitle, sidebarMeta, navList, globalErr, viewHost]) {
      byId.set(el.id, el);
    }

    const collectAll = (root: MockNode, out: MockElement[] = []): MockElement[] => {
      if (root instanceof MockElement || root instanceof MockDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof MockElement) out.push(child);
          collectAll(child, out);
        }
      }
      return out;
    };

    const mockDocument = {
      activeElement: null as MockElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new MockInputElement() : new MockElement(tag),
      createDocumentFragment: () => new MockDocumentFragment(),
      createTextNode: (text: string) => new MockTextNode(text),
      getElementById: (id: string) =>
        byId.get(id) ?? collectAll(viewHost).find((el) => el.id === id) ?? null,
      querySelectorAll: (selector: string) =>
        selector === "[data-focus-key]"
          ? [...collectAll(navList), ...collectAll(viewHost)].filter((el) =>
              Boolean(el.dataset["focusKey"]),
            )
          : [],
    };

    let catalogItems: Array<{
      id: string;
      package: string;
      displayName: string;
      subtitle: string;
      platforms: readonly ["macos", "windows"];
      available: boolean;
      unavailableReason: string | null;
      configSchema: Record<string, unknown>;
      defaultConfig: Record<string, unknown>;
      currentConfig: Record<string, unknown>;
    }> = [];

    let currentMockState: AppUiState = {
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: "macos",
      updaterStatus: { state: "idle" },
      incoming: [],
      outgoing: [
        {
          manifest: {
            apiVersion: "1.0",
            id: "mnevie",
            direction: "outgoing",
            displayName: "Mnevie",
            subtitle: "Mnevie cloud",
            platforms: ["macos", "windows"],
            capabilities: {},
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          },
        },
      ],
      routes: [],
      lastError: null,
    };

    const addCalls: Array<{ id: string; config?: Record<string, unknown> }> = [];
    let rejectNextAdd = true;

    const mockBridge: MessagingConnectorBridge = {
      getState: async () => currentMockState,
      onStateChanged: () => () => {},
      onNavigateView: () => () => {},
      invokeAction: async () => ({ ok: true }),
      filters: {
        setMode: async () => currentMockState,
        toggleExcluded: async () => currentMockState,
        toggleAttachments: async () => currentMockState,
        refreshChats: async () => currentMockState,
      },
      routes: {
        setEnabled: async () => currentMockState,
      },
      destinations: {
        listCatalog: async () => catalogItems,
        addDestination: async (input) => {
          addCalls.push(input);
          if (rejectNextAdd) {
            rejectNextAdd = false;
            return {
              ok: false,
              state: currentMockState,
              errorCode: "invalid_destination_config",
              errorMessage: "Simulated validation rejection",
            };
          }
          currentMockState = {
            ...currentMockState,
            outgoing: [
              ...currentMockState.outgoing,
              {
                manifest: {
                  apiVersion: "1.0",
                  id: input.id,
                  direction: "outgoing",
                  displayName: "Muse",
                  subtitle: "Muse memory sink",
                  platforms: ["macos", "windows"],
                  capabilities: {},
                  configSchema: { type: "object" },
                },
                enabled: true,
                available: true,
                unavailableReason: null,
                snapshot: {
                  status: "connected",
                  statusLabel: "Connected",
                  uiView: {
                    overviewCard: { metrics: [{ label: "Mode", value: "live" }] },
                    sections: [],
                  },
                },
              },
            ],
          };
          catalogItems = [];
          return { ok: true, state: currentMockState };
        },
      },
      checkForUpdates: async () => currentMockState,
      downloadAndInstallUpdate: async () => currentMockState,
      quitAndInstallUpdate: async () => {},
      exportDiagnostics: async () => {
        throw new Error("unused");
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = MockElement;
      g["HTMLInputElement"] = MockInputElement;
      g["document"] = mockDocument;
      g["window"] = { messagingConnector: mockBridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 15));

      // Verify "+ Add destination" buttons exist in both sidebar and overview
      const navAddBtn = collectAll(navList).find(
        (el) => el.dataset["focusKey"] === "nav:add-destination",
      );
      expect(navAddBtn).toBeDefined();
      const ovAddBtn = collectAll(viewHost).find(
        (el) => el.dataset["focusKey"] === "ov:add-destination",
      );
      expect(ovAddBtn).toBeDefined();

      // Open with empty catalog -> config-driven empty state
      navAddBtn!.dispatchEvent("click");
      await new Promise((r) => setTimeout(r, 15));
      expect(collectAll(viewHost).map((el) => el.textContent)).toContain(
        "No Additional Destinations Available",
      );

      // Populate catalog with a Muse template and click Refresh
      catalogItems = [
        {
          id: "muse",
          package: "@mnevie/outgoing-muse",
          displayName: "Muse",
          subtitle: "Muse memory sink",
          platforms: ["macos", "windows"],
          available: true,
          unavailableReason: null,
          configSchema: {
            type: "object",
            properties: {
              endpointUrl: {
                type: "string",
                title: "Endpoint URL",
                default: "https://muse.example.invalid/ingest",
              },
              apiKey: {
                type: "password",
                title: "API Key",
              },
              batchSize: {
                type: "integer",
                title: "Batch Size",
                default: 25,
                minimum: 1,
              },
            },
            required: ["endpointUrl", "apiKey"],
          },
          defaultConfig: { endpointUrl: "https://muse.example.invalid/ingest", batchSize: 25 },
          currentConfig: { endpointUrl: "https://muse.example.invalid/ingest", batchSize: 25 },
        },
      ];

      const refreshBtn = collectAll(viewHost).find(
        (el) => el.dataset["focusKey"] === "add-dest:refresh",
      )!;
      refreshBtn.dispatchEvent("click");
      await new Promise((r) => setTimeout(r, 15));

      const viewEls = collectAll(viewHost);
      const apiKeyInput = viewEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:muse:apiKey",
      ) as MockInputElement;
      expect(apiKeyInput).toBeDefined();
      expect(apiKeyInput.type).toBe("password");
      expect(apiKeyInput.required).toBe(true);

      apiKeyInput.value = "ui-secret-token";
      apiKeyInput.dispatchEvent("input");

      const batchInput = viewEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:muse:batchSize",
      ) as MockInputElement;
      expect(batchInput.type).toBe("number");
      batchInput.value = "50";
      batchInput.dispatchEvent("input");

      const formEl = viewEls.find((el) => el.tagName === "form")!;
      // First submit rejects -> shows error banner and preserves draft
      formEl.dispatchEvent("submit");
      await new Promise((r) => setTimeout(r, 15));
      expect(collectAll(viewHost).map((el) => el.textContent)).toContain(
        "Simulated validation rejection",
      );

      // Second submit succeeds -> navigates to outgoing:muse with highlight banner
      const formEl2 = collectAll(viewHost).find((el) => el.tagName === "form")!;
      formEl2.dispatchEvent("submit");
      await new Promise((r) => setTimeout(r, 15));

      expect(addCalls[1]).toEqual({
        id: "muse",
        config: {
          endpointUrl: "https://muse.example.invalid/ingest",
          apiKey: "ui-secret-token",
          batchSize: 50,
        },
      });
      const afterTexts = collectAll(viewHost).map((el) => el.textContent);
      expect(afterTexts).toContain("Muse");
      expect(afterTexts).toContain("Muse added and active.");
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
    }
  });

  it("handles format:password secrets, pre-existing config/secret rollback on create/registerSource/start failures, concurrent addDestination calls, and stopped host", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const secretStores = new Map<string, SecretStore>();
    const secretStoreFactory = (direction: string, id: string): SecretStore => {
      const key = `${direction}:${id}`;
      let store = secretStores.get(key);
      if (!store) {
        store = createInMemorySecretStore();
        secretStores.set(key, store);
      }
      return store;
    };

    const priorUserConfig =
      JSON.stringify({ incoming: [{ id: "src-1", config: { customFlag: true } }] }, null, 2) +
      "\n";
    const priorRoutes =
      JSON.stringify(
        { version: 1, routes: [{ incomingId: "src-1", outgoingId: "out-base", enabled: false }] },
        null,
        2,
      ) + "\n";
    fs.writeFileSync(path.join(dir, "connectors.user.json"), priorUserConfig);
    fs.writeFileSync(path.join(dir, "routes.json"), priorRoutes);

    const destAStore = secretStoreFactory("outgoing", "dest-a");
    await destAStore.setSecret(getDestinationConfigSecretKey("apiKey"), "prior-secret-a");

    let failMode: "none" | "create" | "registerSource" | "start" = "create";
    let stopCountA = 0;
    let startCountB = 0;
    const seenConfigsA: Array<Record<string, unknown>> = [];

    const makeCustomDest = (
      id: string,
      opts: {
        onCreate?: (ctx: ConnectorPluginContext) => void;
        shouldFailCreate?: () => boolean;
        onRegisterSource?: () => Promise<void>;
        onStart?: () => Promise<void>;
        onStop?: () => Promise<void>;
      },
    ): OutgoingConnectorPlugin => ({
      manifest: {
        apiVersion: "1.0",
        id,
        direction: "outgoing",
        displayName: `Dest ${id}`,
        subtitle: "Custom sink",
        platforms: ["macos", "windows"],
        capabilities: { diagnostics: true, perSourceInstallations: true },
        configSchema: {
          type: "object",
          properties: {
            endpointUrl: { type: "string", title: "Endpoint URL" },
            apiKey: { type: "password", title: "API Key" },
            webhookSecret: { type: "string", format: "password", title: "Webhook Secret" },
          },
          required: ["endpointUrl", "apiKey", "webhookSecret"],
          additionalProperties: false,
        },
      },
      async create(ctx) {
        opts.onCreate?.(ctx);
        if (opts.shouldFailCreate?.()) {
          throw new Error("dest_create_failed");
        }
        return {
          async start() {
            if (opts.onStart) await opts.onStart();
          },
          async stop() {
            if (opts.onStop) await opts.onStop();
          },
          async registerSource() {
            if (opts.onRegisterSource) await opts.onRegisterSource();
          },
          async ingest() {},
          getSnapshot: () => ({
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          }),
          onStateChanged: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
          exportDiagnostics: async () =>
            buildSanitizedDiagnosticsSnapshot({
              appId: `test-${id}`,
              clientVersion: "0.1.0",
              status: "connected",
              counters: {},
            }),
        };
      },
    });

    const connectorsConfig: ConnectorAppConfig = {
      incoming: [{ id: "src-1", package: "@mnevie/fake-src-1", enabled: true, config: {} }],
      outgoing: [
        { id: "out-base", package: "@mnevie/fake-out-base", enabled: true, config: {} },
        { id: "dest-a", package: "@mnevie/fake-dest-a", enabled: false, config: {} },
        { id: "dest-b", package: "@mnevie/fake-dest-b", enabled: false, config: {} },
      ],
      routes: [],
    };

    const pluginOverrides = {
      "@mnevie/fake-src-1": {
        manifest: {
          apiVersion: "1.0",
          id: "src-1",
          direction: "incoming",
          displayName: "Src 1",
          subtitle: "Src",
          platforms: ["macos", "windows"],
          capabilities: {},
          configSchema: { type: "object" },
        },
        async create() {
          return {
            async start() {},
            async stop() {},
            getSnapshot: () => ({
              status: "connected",
              statusLabel: "Connected",
              uiView: { overviewCard: { metrics: [] }, sections: [] },
            }),
            onStateChanged: () => () => {},
            onEvents: () => () => {},
            invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
          };
        },
      },
      "@mnevie/fake-out-base": makeCustomDest("out-base", {}),
      "@mnevie/fake-dest-a": makeCustomDest("dest-a", {
        onCreate: (ctx) => seenConfigsA.push({ ...ctx.config }),
        shouldFailCreate: () => failMode === "create",
        onRegisterSource: async () => {
          if (failMode === "registerSource") {
            throw new Error("dest_register_source_failed");
          }
        },
        onStart: async () => {
          if (failMode === "start") {
            throw new Error("dest_start_failed");
          }
        },
        onStop: async () => {
          stopCountA += 1;
        },
      }),
      "@mnevie/fake-dest-b": makeCustomDest("dest-b", {
        onStart: async () => {
          await new Promise((r) => setTimeout(r, 25));
          startCountB += 1;
        },
      }),
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      connectorsConfig,
      secretStoreFactory,
      pluginOverrides,
    });

    try {
      for (const mode of ["create", "registerSource", "start"] as const) {
        failMode = mode;
        const failRes = await host.destinations.addDestination({
          id: "dest-a",
          config: {
            endpointUrl: "https://fail.example.invalid",
            apiKey: "new-secret-a",
            webhookSecret: "new-wh-secret",
          },
        });
        expect(failRes.ok).toBe(false);
        expect(fs.readFileSync(path.join(dir, "connectors.user.json"), "utf8")).toBe(priorUserConfig);
        expect(fs.readFileSync(path.join(dir, "routes.json"), "utf8")).toBe(priorRoutes);
        expect(await destAStore.getSecret(getDestinationConfigSecretKey("apiKey"))).toBe(
          "prior-secret-a",
        );
        expect(await destAStore.getSecret(getDestinationConfigSecretKey("webhookSecret"))).toBeNull();
        expect(host.getUiState().routes.some((r) => r.outgoingId === "dest-a")).toBe(false);
      }
      expect(stopCountA).toBe(2);

      // Concurrent Promise.all on same ID + succeeding A vs concurrent B
      failMode = "none";
      const [resB1, resB2, resA] = await Promise.all([
        host.destinations.addDestination({
          id: "dest-b",
          config: {
            endpointUrl: "https://b1.example.invalid",
            apiKey: "b1-key",
            webhookSecret: "b1-wh",
          },
        }),
        host.destinations.addDestination({
          id: "dest-b",
          config: {
            endpointUrl: "https://b2.example.invalid",
            apiKey: "b2-key",
            webhookSecret: "b2-wh",
          },
        }),
        host.destinations.addDestination({
          id: "dest-a",
          config: {
            endpointUrl: "https://a.example.invalid",
            apiKey: "a-key-final",
            webhookSecret: "a-wh-final",
          },
        }),
      ]);

      expect(resB1.ok).toBe(true);
      expect(resB2.ok).toBe(false);
      expect(resB2.errorCode).toBe("destination_already_enabled");
      expect(resA.ok).toBe(true);
      expect(startCountB).toBe(1);

      const userConfigRaw = fs.readFileSync(path.join(dir, "connectors.user.json"), "utf8");
      expect(userConfigRaw).not.toContain("b1-key");
      expect(userConfigRaw).not.toContain("b1-wh");
      expect(userConfigRaw).not.toContain("b2-key");
      expect(userConfigRaw).not.toContain("a-key-final");
      expect(userConfigRaw).not.toContain("a-wh-final");
      expect(await secretStores.get("outgoing:dest-b")?.getSecret("config:apiKey")).toBe("b1-key");
      expect(await secretStores.get("outgoing:dest-b")?.getSecret("config:webhookSecret")).toBe(
        "b1-wh",
      );
      expect(await destAStore.getSecret("config:webhookSecret")).toBe("a-wh-final");
    } finally {
      await host.stop();
    }

    const stoppedAdd = await host.destinations.addDestination({
      id: "dest-a",
      config: {
        endpointUrl: "https://stopped.example.invalid",
        apiKey: "stopped-key",
        webhookSecret: "stopped-wh",
      },
    });
    expect(stoppedAdd.ok).toBe(false);
    expect(stoppedAdd.errorCode).toBe("host_stopped");

    // Cold restart hydrates both type:password and format:password secrets
    const { adapters: adapters2 } = createTestHostAdapters(dir, "macos");
    const host2 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: adapters2,
      connectorsConfig,
      secretStoreFactory,
      pluginOverrides,
    });
    try {
      const lastSeen = seenConfigsA[seenConfigsA.length - 1];
      expect(lastSeen).toMatchObject({
        endpointUrl: "https://a.example.invalid",
        apiKey: "a-key-final",
        webhookSecret: "a-wh-final",
      });
    } finally {
      await host2.stop();
    }
  });

  it("rolls back connectors.user.json and SecretStore when host.stop() aborts an in-flight addDestination()", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const secretStores = new Map<string, SecretStore>();
    const secretStoreFactory = (direction: string, id: string): SecretStore => {
      const key = `${direction}:${id}`;
      let store = secretStores.get(key);
      if (!store) {
        store = createInMemorySecretStore();
        secretStores.set(key, store);
      }
      return store;
    };

    let enteredStart!: () => void;
    const enteredStartPromise = new Promise<void>((resolve) => {
      enteredStart = resolve;
    });
    let releaseStart!: () => void;
    const startGate = new Promise<void>((resolve) => {
      releaseStart = resolve;
    });

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory,
      connectorsConfig: {
        incoming: [],
        outgoing: [{ id: "inflight-dest", package: "@mnevie/fake-inflight", enabled: false, config: {} }],
        routes: [],
      },
      pluginOverrides: {
        "@mnevie/fake-inflight": {
          manifest: {
            apiVersion: "1.0",
            id: "inflight-dest",
            direction: "outgoing",
            displayName: "Inflight Dest",
            subtitle: "Inflight",
            platforms: ["macos", "windows"],
            capabilities: {},
            configSchema: {
              type: "object",
              properties: {
                endpointUrl: { type: "string" },
                apiKey: { type: "password" },
              },
              required: ["endpointUrl", "apiKey"],
            },
          },
          async create() {
            return {
              async start() {
                enteredStart();
                await startGate;
              },
              async stop() {},
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
      },
    });

    const addPromise = host.destinations.addDestination({
      id: "inflight-dest",
      config: {
        endpointUrl: "https://inflight.example.invalid",
        apiKey: "inflight-secret-1",
      },
    });
    await enteredStartPromise;
    const stopPromise = host.stop();
    releaseStart();
    const [addRes] = await Promise.all([addPromise, stopPromise]);

    expect(addRes.ok).toBe(false);
    expect(addRes.errorCode).toBe("host_stopped");
    expect(fs.existsSync(path.join(dir, "connectors.user.json"))).toBe(false);
    expect(await secretStores.get("outgoing:inflight-dest")?.getSecret("config:apiKey")).toBeNull();
  });

  it("preserves + Add destination typed drafts and focus across live onStateChanged ticks, disables submit in flight, blocks invalid submit, and escapes XSS strings", async () => {
    class MockClassList {
      private readonly set = new Set<string>();
      add(...tokens: string[]) {
        for (const t of tokens) this.set.add(t);
      }
      remove(...tokens: string[]) {
        for (const t of tokens) this.set.delete(t);
      }
      toggle(token: string, force?: boolean) {
        if (force === undefined) {
          if (this.set.has(token)) this.set.delete(token);
          else this.set.add(token);
        } else if (force) {
          this.set.add(token);
        } else {
          this.set.delete(token);
        }
      }
      contains(token: string) {
        return this.set.has(token);
      }
    }

    let forceInvalidReportValidity = false;
    class MockElement {
      readonly tagName: string;
      id = "";
      className = "";
      readonly classList = new MockClassList();
      readonly dataset: Record<string, string> = {};
      readonly style: Record<string, string> = {};
      readonly attributes = new Map<string, string>();
      readonly children: MockNode[] = [];
      readonly listeners = new Map<string, Array<(ev: unknown) => void>>();
      textContent = "";
      disabled = false;
      htmlFor = "";
      type = "";
      value = "";
      checked = false;
      placeholder = "";
      required = false;
      min = "";
      max = "";
      alt = "";
      src = "";

      constructor(tagName: string) {
        this.tagName = tagName.toLowerCase();
        Object.defineProperty(this, "innerHTML", {
          set() {
            throw new Error("innerHTML_forbidden");
          },
          get() {
            return "";
          },
        });
      }
      setAttribute(name: string, val: string) {
        this.attributes.set(name, val);
      }
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
      replaceChildren(...nodes: MockNode[]) {
        this.children.length = 0;
        for (const n of nodes) {
          if (n instanceof MockDocumentFragment) this.children.push(...n.children);
          else this.children.push(n);
        }
      }
      addEventListener(type: string, fn: (ev: unknown) => void) {
        const list = this.listeners.get(type) ?? [];
        list.push(fn);
        this.listeners.set(type, list);
      }
      dispatchEvent(type: string) {
        for (const fn of this.listeners.get(type) ?? []) {
          fn({ preventDefault: () => {} });
        }
      }
      reportValidity() {
        return !forceInvalidReportValidity;
      }
      focus() {
        mockDocument.activeElement = this;
      }
    }

    class MockInputElement extends MockElement {
      selectionStart: number | null = null;
      selectionEnd: number | null = null;
      constructor() {
        super("input");
      }
      setSelectionRange(start: number, end: number) {
        this.selectionStart = start;
        this.selectionEnd = end;
      }
    }

    class MockTextNode {
      constructor(public textContent: string) {}
    }

    class MockDocumentFragment {
      readonly children: MockNode[] = [];
      append(...nodes: MockNode[]) {
        this.children.push(...nodes);
      }
      appendChild(node: MockNode) {
        this.children.push(node);
        return node;
      }
    }

    type MockNode = MockElement | MockTextNode | MockDocumentFragment;

    const byId = new Map<string, MockElement>();
    for (const [tag, id] of [
      ["div", "brand-title"],
      ["div", "sidebar-meta"],
      ["nav", "nav-list"],
      ["div", "global-error-banner"],
      ["div", "view-host"],
    ] as const) {
      const el = new MockElement(tag);
      el.id = id;
      byId.set(id, el);
    }
    const navList = byId.get("nav-list")!;
    const viewHost = byId.get("view-host")!;

    const collectAll = (root: MockNode, out: MockElement[] = []): MockElement[] => {
      if (root instanceof MockElement || root instanceof MockDocumentFragment) {
        for (const child of root.children) {
          if (child instanceof MockElement) out.push(child);
          collectAll(child, out);
        }
      }
      return out;
    };

    const mockDocument = {
      activeElement: null as MockElement | null,
      createElement: (tag: string) =>
        tag.toLowerCase() === "input" ? new MockInputElement() : new MockElement(tag),
      createDocumentFragment: () => new MockDocumentFragment(),
      createTextNode: (text: string) => new MockTextNode(text),
      getElementById: (id: string) =>
        byId.get(id) ?? collectAll(viewHost).find((el) => el.id === id) ?? null,
      querySelectorAll: (selector: string) =>
        selector === "[data-focus-key]"
          ? [...collectAll(navList), ...collectAll(viewHost)].filter((el) =>
              Boolean(el.dataset["focusKey"]),
            )
          : [],
    };

    const xssTitle = '<script>window.__xss=1</script><img src=x onerror="alert(1)">';
    const xssSubtitle = '<img src=x onerror=alert(2)>';
    let stateListener: ((state: AppUiState) => void) | null = null;
    const currentMockState: AppUiState = {
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: "macos",
      updaterStatus: { state: "idle" },
      incoming: [],
      outgoing: [],
      routes: [],
      lastError: null,
    };

    let releaseAdd!: () => void;
    const addGate = new Promise<void>((resolve) => {
      releaseAdd = resolve;
    });
    let addCallCount = 0;

    const mockBridge = {
      getState: async () => currentMockState,
      onStateChanged: (fn: (state: AppUiState) => void) => {
        stateListener = fn;
        return () => {
          stateListener = null;
        };
      },
      onNavigateView: () => () => {},
      invokeAction: async () => ({ ok: true }),
      filters: {
        setMode: async () => currentMockState,
        toggleExcluded: async () => currentMockState,
        toggleAttachments: async () => currentMockState,
        refreshChats: async () => currentMockState,
      },
      routes: {
        setEnabled: async () => currentMockState,
      },
      destinations: {
        listCatalog: async () => [
          {
            id: "xss-sink",
            package: "@mnevie/xss-sink",
            displayName: xssTitle,
            subtitle: xssSubtitle,
            platforms: ["macos", "windows"] as const,
            available: true,
            unavailableReason: null,
            configSchema: {
              type: "object",
              properties: {
                endpointUrl: { type: "string", title: "Endpoint <script>alert(3)</script>" },
                webhookSecret: { type: "string", format: "password", title: "Webhook Secret" },
              },
              required: ["endpointUrl", "webhookSecret"],
            },
            defaultConfig: {},
            currentConfig: {},
          },
        ],
        addDestination: async () => {
          addCallCount += 1;
          await addGate;
          return {
            ok: false,
            state: currentMockState,
            errorCode: "invalid_destination_config",
            errorMessage: '<img src=x onerror=alert("err")> rejected',
          };
        },
      },
      checkForUpdates: async () => currentMockState,
      downloadAndInstallUpdate: async () => currentMockState,
      quitAndInstallUpdate: async () => {},
      exportDiagnostics: async () => {
        throw new Error("unused");
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = MockElement;
      g["HTMLInputElement"] = MockInputElement;
      g["document"] = mockDocument;
      g["window"] = { messagingConnector: mockBridge };

      const rendererModulePath = "../src/ui/renderer.js";
      await import(rendererModulePath);
      await new Promise((r) => setTimeout(r, 15));

      collectAll(navList)
        .find((el) => el.dataset["focusKey"] === "nav:add-destination")!
        .dispatchEvent("click");
      await new Promise((r) => setTimeout(r, 15));

      const initialEls = collectAll(viewHost);
      expect(initialEls.some((el) => el.tagName === "script" || el.tagName === "img")).toBe(false);
      expect(initialEls.some((el) => el.textContent === xssTitle)).toBe(true);
      expect(initialEls.some((el) => el.textContent === xssSubtitle)).toBe(true);

      const urlInput = initialEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:xss-sink:endpointUrl",
      ) as MockInputElement;
      const pwInput = initialEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:xss-sink:webhookSecret",
      ) as MockInputElement;
      expect(pwInput.type).toBe("password");

      urlInput.value = "https://typed.example.invalid";
      urlInput.dispatchEvent("input");

      pwInput.focus();
      pwInput.value = "typed-secret-pw";
      pwInput.setSelectionRange(4, 12);
      pwInput.dispatchEvent("input");

      // Fire live onStateChanged ticks mid-typing
      stateListener!({ ...currentMockState, updaterStatus: { state: "checking" } });
      stateListener!({ ...currentMockState, updaterStatus: { state: "idle" } });

      const afterTickEls = collectAll(viewHost);
      const urlAfter = afterTickEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:xss-sink:endpointUrl",
      ) as MockInputElement;
      const pwAfter = afterTickEls.find(
        (el) => el.dataset["focusKey"] === "form:add-destination:xss-sink:webhookSecret",
      ) as MockInputElement;
      expect(urlAfter.value).toBe("https://typed.example.invalid");
      expect(pwAfter.value).toBe("typed-secret-pw");
      expect(mockDocument.activeElement).toBe(pwAfter);
      expect(pwAfter.selectionStart).toBe(4);
      expect(pwAfter.selectionEnd).toBe(12);

      // Invalid form blocks submit
      forceInvalidReportValidity = true;
      afterTickEls.find((el) => el.tagName === "form")!.dispatchEvent("submit");
      expect(addCallCount).toBe(0);

      // Valid submit disables button across state updates while in-flight
      forceInvalidReportValidity = false;
      afterTickEls.find((el) => el.tagName === "form")!.dispatchEvent("submit");
      expect(addCallCount).toBe(1);

      stateListener!({ ...currentMockState });
      const submitInFlight = collectAll(viewHost).find(
        (el) => el.dataset["focusKey"] === "add-dest:submit:xss-sink",
      )!;
      expect(submitInFlight.disabled).toBe(true);
      expect(submitInFlight.textContent).toBe("Adding…");

      releaseAdd();
      await new Promise((r) => setTimeout(r, 15));

      const afterErrEls = collectAll(viewHost);
      expect(afterErrEls.some((el) => el.textContent === '<img src=x onerror=alert("err")> rejected')).toBe(
        true,
      );
      expect(
        afterErrEls.find((el) => el.dataset["focusKey"] === "add-dest:submit:xss-sink")!.disabled,
      ).toBe(false);
      expect(
        (
          afterErrEls.find(
            (el) => el.dataset["focusKey"] === "form:add-destination:xss-sink:webhookSecret",
          ) as MockInputElement
        ).value,
      ).toBe("typed-secret-pw");
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
    }
  });

  it("cleans up newly created RouteState entries and rolls back instance/config/secrets when savePersistedRoutes() throws during addDestination()", async () => {
    const dir = makeTempDir();
    const { adapters } = createTestHostAdapters(dir, "macos");
    const secretStores = new Map<string, SecretStore>();
    const secretStoreFactory = (direction: string, id: string): SecretStore => {
      const key = `${direction}:${id}`;
      let store = secretStores.get(key);
      if (!store) {
        store = createInMemorySecretStore();
        secretStores.set(key, store);
      }
      return store;
    };

    let destStopped = false;
    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters,
      secretStoreFactory,
      connectorsConfig: {
        incoming: [{ id: "src-1", package: "@mnevie/fake-src-1", enabled: true, config: {} }],
        outgoing: [
          { id: "out-base", package: "@mnevie/fake-out-base", enabled: true, config: {} },
          { id: "dest-routes-fail", package: "@mnevie/fake-dest-rf", enabled: false, config: {} },
        ],
        routes: [{ incomingId: "src-1", outgoingId: "out-base", enabled: true }],
      },
      pluginOverrides: {
        "@mnevie/fake-src-1": createFakeIncomingPlugin({ id: "src-1", displayName: "Src 1" }),
        "@mnevie/fake-out-base": createFakeOutgoingPlugin({ id: "out-base", displayName: "Base" }),
        "@mnevie/fake-dest-rf": {
          manifest: {
            apiVersion: "1.0",
            id: "dest-routes-fail",
            direction: "outgoing",
            displayName: "Routes Fail",
            subtitle: "Sink",
            platforms: ["macos", "windows"],
            capabilities: {},
            configSchema: {
              type: "object",
              properties: {
                endpointUrl: { type: "string" },
                apiKey: { type: "password" },
              },
              required: ["endpointUrl", "apiKey"],
            },
          },
          async create() {
            return {
              async start() {
                // Simulate routes.json becoming unwritable/a directory right before savePersistedRoutes()
                fs.mkdirSync(path.join(dir, "routes.json"));
              },
              async stop() {
                destStopped = true;
              },
              async ingest() {},
              getSnapshot: () => ({
                status: "connected",
                statusLabel: "Connected",
                uiView: { overviewCard: { metrics: [] }, sections: [] },
              }),
              onStateChanged: () => () => {},
              invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
            };
          },
        },
      },
    });

    try {
      const res = await host.destinations.addDestination({
        id: "dest-routes-fail",
        config: {
          endpointUrl: "https://rf.example.invalid",
          apiKey: "rf-secret-1",
        },
      });
      expect(res.ok).toBe(false);
      expect(destStopped).toBe(true);
      expect(fs.existsSync(path.join(dir, "connectors.user.json"))).toBe(false);
      expect(
        await secretStores.get("outgoing:dest-routes-fail")?.getSecret("config:apiKey"),
      ).toBeNull();
      expect(res.state.routes.some((r) => r.outgoingId === "dest-routes-fail")).toBe(false);
      expect(host.getUiState().routes.some((r) => r.outgoingId === "dest-routes-fail")).toBe(
        false,
      );
      expect(host.getUiState().outgoing.find((s) => s.manifest.id === "dest-routes-fail")?.available).toBe(
        false,
      );
    } finally {
      await host.stop();
    }
  });
});
