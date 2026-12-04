import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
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
import { runOutgoingPluginConformance } from "@mnevie/connector-core/testing";
import type { ConnectorSnapshot, ConnectorStatus } from "@mnevie/connector-core/ui";
import { buildSanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformInfo,
  type PlatformAdapters,
  type SecretStore,
} from "@mnevie/connector-kit/platform";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import mnevieOutgoingPlugin from "@mnevie/outgoing-mnevie";
import { afterEach, describe, expect, it } from "vitest";
import {
  getDestinationConfigSecretKey,
  startDesktopHostService,
} from "../src/runtime/desktop-host-service.js";
import type { AppUiState } from "../src/ui/ipc-types.js";

function createHostAdapters(baseDir: string): PlatformAdapters {
  const info = { ...getPlatformInfo(), platform: "macos" as const, kind: "macos" as const };
  return {
    info,
    paths: createDirectoryAppPaths(baseDir),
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
    updater: {
      checkForUpdates: async () => null,
      downloadAndInstall: async () => {},
      quitAndInstall: () => {},
      onStatus: () => () => {},
    },
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

function createEmitterIncomingPlugin(
  id: string,
  displayName: string,
  emitters: Map<string, (events: readonly NormalizedIncomingEvent[]) => void>,
): IncomingConnectorPlugin {
  return {
    manifest: {
      apiVersion: "1.0",
      id,
      direction: "incoming",
      displayName,
      subtitle: `${displayName} emitter`,
      platforms: ["macos", "windows"],
      capabilities: { diagnostics: true },
      configSchema: { type: "object" },
    },
    async create(): Promise<IncomingConnectorInstance> {
      const eventListeners = new Set<
        (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>
      >();
      const stateListeners = new Set<(snap: ConnectorSnapshot) => void>();
      const snapshot: ConnectorSnapshot = {
        status: "connected",
        statusLabel: "Connected",
        queuedEvents: 0,
        uiView: { overviewCard: { metrics: [] }, sections: [] },
      };

      emitters.set(id, (events) => {
        for (const listener of eventListeners) {
          void listener(events);
        }
      });

      return {
        async start() {},
        async stop() {
          emitters.delete(id);
        },
        getSnapshot: () => snapshot,
        onStateChanged(listener) {
          stateListeners.add(listener);
          return () => stateListeners.delete(listener);
        },
        onEvents(listener) {
          eventListeners.add(listener);
          return () => eventListeners.delete(listener);
        },
        async invokeAction() {
          return { ok: false, errorCode: "unsupported_action" };
        },
        async exportDiagnostics() {
          return buildSanitizedDiagnosticsSnapshot({
            appId: `test-${id}`,
            clientVersion: "0.1.0",
            status: "connected",
            counters: {},
          });
        },
      };
    },
  };
}

interface MuseSinkConfig {
  endpointUrl?: string;
  apiKey?: string;
  batchSize?: number;
}

interface MuseSinkObservation {
  registeredSources: OutgoingSourceRegistration[];
  delivered: Array<{ sourceId: string; sourceEventId: string; text?: string }>;
  resolvedConfigs: MuseSinkConfig[];
  secretValuesSeen: Array<string | null>;
  startCount: number;
  stopCount: number;
}

function createMuseReadySinkPlugin(options?: {
  observation?: MuseSinkObservation;
  beforeIngest?: (sourceId: string, events: readonly NormalizedIncomingEvent[]) => Promise<void>;
}): OutgoingConnectorPlugin<MuseSinkConfig> {
  const obs: MuseSinkObservation = options?.observation ?? {
    registeredSources: [],
    delivered: [],
    resolvedConfigs: [],
    secretValuesSeen: [],
    startCount: 0,
    stopCount: 0,
  };

  return {
    manifest: {
      apiVersion: "1.0",
      id: "muse",
      direction: "outgoing",
      displayName: "Muse",
      subtitle: "Muse memory sink",
      platforms: ["macos", "windows", "linux"],
      capabilities: {
        diagnostics: true,
        perSourceInstallations: true,
      },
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
            minimum: 1,
            maximum: 200,
            default: 25,
          },
        },
        required: ["endpointUrl", "apiKey"],
        additionalProperties: false,
      },
      defaultConfig: {
        endpointUrl: "https://muse.example.invalid/ingest",
        batchSize: 25,
      },
    },

    async create(ctx: ConnectorPluginContext<MuseSinkConfig>): Promise<OutgoingConnectorInstance> {
      const stateListeners = new Set<(snap: ConnectorSnapshot) => void>();
      const sources = new Map<string, OutgoingSourceRegistration>();
      let status: ConnectorStatus = "disconnected";
      let statusLabel = "Disconnected";
      let stopped = false;

      const secretFromStore = await ctx.secretStore.getSecret(
        getDestinationConfigSecretKey("apiKey"),
      );
      obs.secretValuesSeen.push(secretFromStore);
      obs.resolvedConfigs.push({ ...ctx.config });

      const buildSnapshot = (): ConnectorSnapshot => ({
        status,
        statusLabel,
        queuedEvents: 0,
        uiView: {
          overviewCard: {
            metrics: [
              { label: "Endpoint", value: ctx.config.endpointUrl ?? "unset" },
              { label: "Delivered", value: String(obs.delivered.length) },
            ],
          },
          sections: [
            {
              id: "muse-status",
              title: "Muse Destination",
              blocks: [
                {
                  type: "metrics",
                  items: [
                    { label: "Endpoint", value: ctx.config.endpointUrl ?? "unset" },
                    { label: "Batch Size", value: String(ctx.config.batchSize ?? 25) },
                    { label: "Sources", value: String(sources.size) },
                  ],
                },
              ],
            },
          ],
        },
      });

      const emit = () => {
        const snap = buildSnapshot();
        for (const listener of stateListeners) {
          listener(snap);
        }
      };

      return {
        async start() {
          if (stopped) return;
          obs.startCount += 1;
          status = "connected";
          statusLabel = "Connected";
          emit();
        },
        async stop() {
          if (stopped) return;
          stopped = true;
          obs.stopCount += 1;
          status = "disconnected";
          statusLabel = "Disconnected";
          emit();
        },
        async registerSource(source) {
          if (!sources.has(source.id)) {
            obs.registeredSources.push(source);
          }
          sources.set(source.id, source);
        },
        async ingest(sourceId, events) {
          if (stopped || events.length === 0) return;
          if (options?.beforeIngest) {
            await options.beforeIngest(sourceId, events);
          }
          for (const item of events) {
            if (item.attachments?.length) {
              for (const att of item.attachments) {
                try {
                  await att.readBytes();
                } catch {
                  // Isolate attachment read failure
                }
              }
            }
            const text =
              item.event.kind === "message.created" ? item.event.message.text : undefined;
            obs.delivered.push({
              sourceId,
              sourceEventId: item.event.sourceEventId,
              text,
            });
          }
          emit();
        },
        getSnapshot: buildSnapshot,
        onStateChanged(listener) {
          stateListeners.add(listener);
          return () => stateListeners.delete(listener);
        },
        async invokeAction(actionId) {
          if (actionId === "refresh") {
            return { ok: true };
          }
          return { ok: false, errorCode: "unknown_action" };
        },
        async exportDiagnostics() {
          return buildSanitizedDiagnosticsSnapshot({
            appId: `test-${ctx.connectorId}`,
            clientVersion: ctx.appVersion,
            status: status === "connected" ? "connected" : "disconnected",
            counters: {
              uploadedEvents: obs.delivered.length,
              queuedEvents: 0,
            },
          });
        },
      };
    },
  };
}

function makeSampleIncomingEvent(
  sourceId: string,
  sourceEventId: string,
  text: string,
): NormalizedIncomingEvent {
  const nowIso = "2026-12-04T10:00:00.000Z";
  return {
    sourceId,
    receivedAtIso: nowIso,
    event: {
      sourceEventId,
      kind: "message.created",
      occurredAt: nowIso,
      mode: "live",
      conversation: { externalId: "fanout-chat-1", type: "direct", title: "Fanout Contact" },
      direction: "inbound",
      sender: {
        externalId: "+15550000777",
        identifiers: [{ type: "phone_e164", value: "+15550000777" }],
      },
      message: {
        transport: "sms",
        contentType: "text",
        text,
      },
    },
  };
}

async function waitForCondition(predicate: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe("Multi-outgoing fan-out & hot-added destination", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    while (tempDirs.length > 0) {
      fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
    }
  });

  function makeTempDir(): string {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-multi-fanout-"));
    tempDirs.push(dir);
    return dir;
  }

  it("validates Muse-ready OutgoingConnectorPlugin against @mnevie/connector-core/testing conformance", async () => {
    const musePlugin = createMuseReadySinkPlugin();
    await runOutgoingPluginConformance({
      plugin: musePlugin,
      config: {
        endpointUrl: "https://muse.example.invalid/ingest",
        apiKey: "conformance-secret-key",
        batchSize: 10,
      },
      sampleAction: { actionId: "refresh" },
      forbiddenDiagnosticSubstrings: ["conformance-secret-key"],
    });
  });

  it("fans out concurrently from an incoming source to @mnevie/outgoing-mnevie and Muse with independent backpressure and fault isolation", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_fanout_1";
    const bearer = ["test", "fanout", "tok01"].join("_");

    server.seedInstallation({
      installationId,
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: bearer,
      installationId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const mockFetch: typeof fetch = async (input, init) => {
      const url = String(input);
      if (url.includes("storage.googleapis.com") || url.includes("/upload/")) {
        return new Response("", { status: 200 });
      }
      return await server.handleRequest(new Request(input, init));
    };

    let releaseMuseGate!: () => void;
    const museGate = new Promise<void>((resolve) => {
      releaseMuseGate = resolve;
    });
    let failFirstMuseBatch = true;
    const museObs: MuseSinkObservation = {
      registeredSources: [],
      delivered: [],
      resolvedConfigs: [],
      secretValuesSeen: [],
      startCount: 0,
      stopCount: 0,
    };

    const musePlugin = createMuseReadySinkPlugin({
      observation: museObs,
      beforeIngest: async () => {
        await museGate;
        if (failFirstMuseBatch) {
          failFirstMuseBatch = false;
          throw new Error("muse_temporarily_unavailable");
        }
      },
    });

    const emitters = new Map<string, (events: readonly NormalizedIncomingEvent[]) => void>();
    const config: ConnectorAppConfig = {
      incoming: [
        { id: "google-messages", package: "@mnevie/test-gmsg", enabled: true, config: {} },
      ],
      outgoing: [
        {
          id: "mnevie",
          package: "@mnevie/outgoing-mnevie",
          enabled: true,
          config: {
            baseUrl: "https://ingest.mnevie.test/v1",
            personalToken: bearer,
            fetchImpl: mockFetch,
            policyPollIntervalMs: 60_000,
            drainIntervalMs: 60_000,
            heartbeatIntervalMs: 60_000,
            commandPollIntervalMs: 60_000,
          },
        },
        {
          id: "muse",
          package: "@mnevie/test-muse",
          enabled: true,
          config: {
            endpointUrl: "https://muse.example.invalid/ingest",
            apiKey: "muse-fanout-secret",
            batchSize: 15,
          },
        },
      ],
      routes: [
        { incomingId: "google-messages", outgoingId: "mnevie", enabled: true },
        { incomingId: "google-messages", outgoingId: "muse", enabled: true },
      ],
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/test-gmsg": createEmitterIncomingPlugin("google-messages", "Google Messages", emitters),
        "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
        "@mnevie/test-muse": musePlugin,
      },
    });

    try {
      expect(museObs.registeredSources.map((s) => s.id)).toEqual(["google-messages"]);
      expect(museObs.startCount).toBe(1);

      // Emit batch 1 while Muse is blocked and will fail on first delivery
      emitters.get("google-messages")!([
        makeSampleIncomingEvent("google-messages", "fanout-evt-1", "First message"),
      ]);

      // Mnevie MUST receive batch 1 immediately even though Muse is blocked
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 1;
      });
      expect(museObs.delivered).toHaveLength(0);

      // Unblock Muse: batch 1 fails independently without affecting Mnevie
      releaseMuseGate();
      await waitForCondition(() => {
        const route = host
          .getUiState()
          .routes.find((r) => r.incomingId === "google-messages" && r.outgoingId === "muse");
        return (route?.failedDeliveries ?? 0) === 1;
      });

      // Emit batch 2: BOTH Mnevie and recovered Muse receive batch 2 simultaneously
      emitters.get("google-messages")!([
        makeSampleIncomingEvent("google-messages", "fanout-evt-2", "Second message"),
      ]);

      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 2 && museObs.delivered.length === 1;
      });

      expect(museObs.delivered).toEqual([
        {
          sourceId: "google-messages",
          sourceEventId: "fanout-evt-2",
          text: "Second message",
        },
      ]);

      const drainRes = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(drainRes.ok).toBe(true);
      expect(drainRes.data).toEqual({ drained: 2, quarantined: 0 });
      expect(server.getStoredEvents(installationId).map((e) => e.sourceEventId)).toEqual([
        "fanout-evt-1",
        "fanout-evt-2",
      ]);
    } finally {
      await host.stop();
    }
    expect(museObs.stopCount).toBe(1);
  });

  it("hot-adds a disabled catalog destination via addDestination(), encrypts password fields in SecretStore, persists non-secret config, and delivers events immediately and across restarts", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_hotadd_1";
    const bearer = ["test", "hotadd", "tok01"].join("_");

    server.seedInstallation({
      installationId,
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: bearer,
      installationId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const mockFetch: typeof fetch = async (input, init) => {
      const url = String(input);
      if (url.includes("storage.googleapis.com") || url.includes("/upload/")) {
        return new Response("", { status: 200 });
      }
      return await server.handleRequest(new Request(input, init));
    };

    const persistedSecretStores = new Map<string, SecretStore>();
    const secretStoreFactory = (direction: string, id: string): SecretStore => {
      const key = `${direction}:${id}`;
      let store = persistedSecretStores.get(key);
      if (!store) {
        store = createInMemorySecretStore();
        persistedSecretStores.set(key, store);
      }
      return store;
    };

    const museObs: MuseSinkObservation = {
      registeredSources: [],
      delivered: [],
      resolvedConfigs: [],
      secretValuesSeen: [],
      startCount: 0,
      stopCount: 0,
    };

    const emitters = new Map<string, (events: readonly NormalizedIncomingEvent[]) => void>();
    const config: ConnectorAppConfig = {
      incoming: [
        { id: "google-messages", package: "@mnevie/test-gmsg", enabled: true, config: {} },
      ],
      outgoing: [
        {
          id: "mnevie",
          package: "@mnevie/outgoing-mnevie",
          enabled: true,
          config: {
            baseUrl: "https://ingest.mnevie.test/v1",
            personalToken: bearer,
            fetchImpl: mockFetch,
            policyPollIntervalMs: 60_000,
            drainIntervalMs: 60_000,
            heartbeatIntervalMs: 60_000,
            commandPollIntervalMs: 60_000,
          },
        },
        {
          id: "muse",
          package: "@mnevie/test-muse",
          enabled: false,
          config: {},
        },
      ],
      routes: [
        { incomingId: "google-messages", outgoingId: "mnevie", enabled: true },
      ],
    };

    const pluginOverrides = {
      "@mnevie/test-gmsg": createEmitterIncomingPlugin("google-messages", "Google Messages", emitters),
      "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
      "@mnevie/test-muse": createMuseReadySinkPlugin({ observation: museObs }),
    };

    const host1 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory,
      pluginOverrides,
    });

    const stateUpdates: AppUiState[] = [];
    const unsubState = host1.onStateChanged((s) => stateUpdates.push(s));

    try {
      // Initially Muse is disabled & discovered via listCatalog()
      const catalogBefore = await host1.destinations.listCatalog();
      expect(catalogBefore).toHaveLength(1);
      expect(catalogBefore[0]).toMatchObject({
        id: "muse",
        displayName: "Muse",
        available: true,
        unavailableReason: null,
      });
      expect(museObs.startCount).toBe(0);
      expect(
        host1.getUiState().outgoing.find((s) => s.manifest.id === "muse")?.available,
      ).toBe(false);

      const secretApiKey = "muse-super-secret-api-key-123";
      const addRes = await host1.destinations.addDestination({
        id: "muse",
        config: {
          endpointUrl: "https://muse.example.invalid/v2/ingest",
          apiKey: secretApiKey,
          batchSize: 40,
        },
      });

      expect(addRes.ok).toBe(true);
      expect(museObs.startCount).toBe(1);
      expect(museObs.registeredSources.map((s) => s.id)).toEqual(["google-messages"]);
      expect(museObs.secretValuesSeen).toEqual([secretApiKey]);
      expect(museObs.resolvedConfigs[0]).toMatchObject({
        endpointUrl: "https://muse.example.invalid/v2/ingest",
        apiKey: secretApiKey,
        batchSize: 40,
      });

      // Verify password field is stored in SecretStore and NEVER in connectors.user.json
      const museSecretStore = persistedSecretStores.get("outgoing:muse");
      expect(museSecretStore).toBeDefined();
      expect(await museSecretStore!.getSecret(getDestinationConfigSecretKey("apiKey"))).toBe(
        secretApiKey,
      );

      const userConfigPath = path.join(dir, "connectors.user.json");
      expect(fs.existsSync(userConfigPath)).toBe(true);
      const userConfigRaw = fs.readFileSync(userConfigPath, "utf8");
      expect(userConfigRaw).not.toContain(secretApiKey);
      expect(userConfigRaw).not.toContain("apiKey");
      const userConfigParsed = JSON.parse(userConfigRaw) as {
        outgoing: Array<{ id: string; enabled: boolean; config: Record<string, unknown> }>;
      };
      expect(userConfigParsed.outgoing).toContainEqual({
        id: "muse",
        enabled: true,
        config: {
          endpointUrl: "https://muse.example.invalid/v2/ingest",
          batchSize: 40,
        },
      });

      // Catalog should now be empty and state update should show Muse active + route enabled
      expect(await host1.destinations.listCatalog()).toEqual([]);
      const latestState = stateUpdates[stateUpdates.length - 1] ?? host1.getUiState();
      const museSlot = latestState.outgoing.find((s) => s.manifest.id === "muse");
      expect(museSlot?.enabled).toBe(true);
      expect(museSlot?.available).toBe(true);
      expect(museSlot?.snapshot?.status).toBe("connected");
      expect(latestState.routes).toContainEqual(
        expect.objectContaining({
          incomingId: "google-messages",
          outgoingId: "muse",
          enabled: true,
        }),
      );

      // Emit an incoming event and verify BOTH Mnevie and hot-added Muse receive it immediately
      emitters.get("google-messages")!([
        makeSampleIncomingEvent("google-messages", "hotadd-evt-1", "Hello after hot add"),
      ]);

      await waitForCondition(() => {
        const mnevieSlot = host1.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 1 && museObs.delivered.length === 1;
      });

      expect(museObs.delivered).toEqual([
        {
          sourceId: "google-messages",
          sourceEventId: "hotadd-evt-1",
          text: "Hello after hot add",
        },
      ]);

      const drainRes = await host1.invokeAction("outgoing", "mnevie", "drain_now");
      expect(drainRes.ok).toBe(true);
      expect(server.getStoredEvents(installationId).map((e) => e.sourceEventId)).toEqual([
        "hotadd-evt-1",
      ]);
    } finally {
      unsubState();
      await host1.stop();
    }

    // Restart host on same userDataDir and verify Muse starts enabled with SecretStore-hydrated apiKey
    const host2 = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory,
      pluginOverrides,
    });

    try {
      expect(await host2.destinations.listCatalog()).toEqual([]);
      expect(museObs.startCount).toBe(2);
      expect(museObs.resolvedConfigs[1]).toMatchObject({
        endpointUrl: "https://muse.example.invalid/v2/ingest",
        apiKey: "muse-super-secret-api-key-123",
        batchSize: 40,
      });

      emitters.get("google-messages")!([
        makeSampleIncomingEvent("google-messages", "hotadd-evt-after-restart", "After restart"),
      ]);
      await waitForCondition(() => museObs.delivered.length === 2);
      expect(museObs.delivered[1]?.sourceEventId).toBe("hotadd-evt-after-restart");
    } finally {
      await host2.stop();
    }
  });

  it("stops cleanly within bounded timeout and releases SQLite handles for immediate rmSync when a second destination hangs in ingest()", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_stop_hung_dest";
    const bearer = ["test", "stop", "tok01"].join("_");

    server.seedInstallation({
      installationId,
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: bearer,
      installationId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const mockFetch: typeof fetch = async (input, init) =>
      await server.handleRequest(new Request(input, init));

    let releaseBlockedMuse!: () => void;
    const blockedMuseGate = new Promise<void>((resolve) => {
      releaseBlockedMuse = resolve;
    });
    const emitters = new Map<string, (events: readonly NormalizedIncomingEvent[]) => void>();

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      shutdownTimeoutMs: 120,
      adapters: createHostAdapters(dir),
      connectorsConfig: {
        incoming: [
          { id: "google-messages", package: "@mnevie/test-gmsg", enabled: true, config: {} },
        ],
        outgoing: [
          {
            id: "mnevie",
            package: "@mnevie/outgoing-mnevie",
            enabled: true,
            config: {
              baseUrl: "https://ingest.mnevie.test/v1",
              personalToken: bearer,
              fetchImpl: mockFetch,
              policyPollIntervalMs: 60_000,
              drainIntervalMs: 60_000,
              heartbeatIntervalMs: 60_000,
              commandPollIntervalMs: 60_000,
            },
          },
          {
            id: "muse",
            package: "@mnevie/test-muse",
            enabled: true,
            config: {
              endpointUrl: "https://muse.example.invalid/ingest",
              apiKey: "muse-stop-secret",
            },
          },
        ],
        routes: [
          { incomingId: "google-messages", outgoingId: "mnevie", enabled: true },
          { incomingId: "google-messages", outgoingId: "muse", enabled: true },
        ],
      },
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/test-gmsg": createEmitterIncomingPlugin("google-messages", "Google Messages", emitters),
        "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
        "@mnevie/test-muse": createMuseReadySinkPlugin({
          beforeIngest: async () => {
            await blockedMuseGate;
            throw new Error("muse_rejected_after_stop");
          },
        }),
      },
    });

    emitters.get("google-messages")!([
      makeSampleIncomingEvent("google-messages", "stop-hung-evt-1", "Fanout before stop"),
    ]);

    await waitForCondition(() => {
      const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
      return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 1;
    });

    const t0 = Date.now();
    await host.stop();
    expect(Date.now() - t0).toBeLessThan(1_000);

    releaseBlockedMuse();
    await new Promise((resolve) => setTimeout(resolve, 25));

    // Verify zero lingering SQLite locks or open file handles prevent immediate directory removal
    fs.rmSync(dir, { recursive: true, force: true });
    expect(fs.existsSync(dir)).toBe(false);
  });
});
