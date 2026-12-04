import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type {
  ConnectorAppConfig,
  IncomingConnectorInstance,
  IncomingConnectorPlugin,
  NormalizedIncomingEvent,
  OutgoingConnectorInstance,
  OutgoingConnectorPlugin,
} from "@mnevie/connector-core";
import type { ConnectorSnapshot, RouteStatusView } from "@mnevie/connector-core/ui";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformInfo,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import mnevieOutgoingPlugin from "@mnevie/outgoing-mnevie";
import googleMessagesIncomingPlugin, {
  createGoogleMessagesWorkerController,
  createStubGoogleMessagesTransport,
  type ParentPortLike,
  type WorkerTransport,
} from "@mnevie/incoming-google-messages";
import { afterEach, describe, expect, it, vi } from "vitest";
import { startDesktopHostService } from "../src/runtime/desktop-host-service.js";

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
      const eventListeners = new Set<(events: readonly NormalizedIncomingEvent[]) => void | Promise<void>>();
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
      };
    },
  };
}

async function waitForCondition(
  predicate: () => boolean,
  timeoutMs = 3_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe("DesktopHostService + ConnectorRouter + MnevieOutgoing E2E", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    while (tempDirs.length > 0) {
      fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
    }
  });

  function makeTempDir(): string {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-e2e-router-"));
    tempDirs.push(dir);
    return dir;
  }

  it("delivers D22 events across multiple sources, enforces D15 attachment opt-in, T09 exclusion purge, and stale_generation takeover", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_e2e_router_1";
    const bearer = ["test", "e2e", "router", "tok01"].join("_");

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
      attachmentsEnabledConversationIds: ["chat-opted"],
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

    const emitters = new Map<string, (events: readonly NormalizedIncomingEvent[]) => void>();
    const config: ConnectorAppConfig = {
      incoming: [
        { id: "apple-messages", package: "@mnevie/test-am", enabled: true, config: {} },
        { id: "whatsapp", package: "@mnevie/test-wa", enabled: true, config: {} },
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
      ],
      routes: [
        { incomingId: "apple-messages", outgoingId: "mnevie", enabled: true },
        { incomingId: "whatsapp", outgoingId: "mnevie", enabled: true },
      ],
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/test-am": createEmitterIncomingPlugin("apple-messages", "Apple Messages", emitters),
        "@mnevie/test-wa": createEmitterIncomingPlugin("whatsapp", "WhatsApp", emitters),
        "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
      },
    });

    try {
      // Per-source isolated stores created under outgoing/mnevie/sources/
      expect(
        fs.existsSync(path.join(dir, "outgoing", "mnevie", "sources", "apple-messages", "connector.db")),
      ).toBe(true);
      expect(
        fs.existsSync(path.join(dir, "outgoing", "mnevie", "sources", "whatsapp", "connector.db")),
      ).toBe(true);

      const unoptedReadSpy = vi.fn(async () =>
        Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
      );
      const optedPngBytes = Buffer.concat([
        Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
        Buffer.from("opted-png-payload", "utf8"),
      ]);
      const optedReadSpy = vi.fn(async () => optedPngBytes);

      const nowIso = "2026-12-01T12:00:00.000Z";
      emitters.get("apple-messages")!([
        {
          sourceId: "apple-messages",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "am-msg-unopted",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "chat-unopted", type: "direct", title: "Unopted" },
            direction: "inbound",
            sender: {
              externalId: "+15550000101",
              identifiers: [{ type: "phone_e164", value: "+15550000101" }],
            },
            message: {
              transport: "imessage",
              contentType: "image",
              text: "Photo in unopted chat",
              attachments: [
                {
                  kind: "image",
                  uploaded: false,
                  mimeType: "image/png",
                  sizeBytes: 8,
                },
              ],
            },
          },
          attachments: [
            {
              attachmentId: "att-unopted",
              mimeType: "image/png",
              sizeBytes: 8,
              readBytes: unoptedReadSpy,
            },
          ],
        },
        {
          sourceId: "apple-messages",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "am-msg-opted",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "chat-opted", type: "direct", title: "Opted" },
            direction: "inbound",
            sender: {
              externalId: "+15550000102",
              identifiers: [{ type: "phone_e164", value: "+15550000102" }],
            },
            message: {
              transport: "imessage",
              contentType: "image",
              text: "Photo in opted chat",
              attachments: [
                {
                  kind: "image",
                  uploaded: false,
                  mimeType: "image/png",
                  sizeBytes: optedPngBytes.length,
                },
              ],
            },
          },
          attachments: [
            {
              attachmentId: "att-opted",
              mimeType: "image/png",
              sizeBytes: optedPngBytes.length,
              readBytes: optedReadSpy,
            },
          ],
        },
      ]);

      emitters.get("whatsapp")!([
        {
          sourceId: "whatsapp",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "wa-msg-1",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "wa-chat-1", type: "direct", title: "WA Chat" },
            direction: "inbound",
            sender: {
              externalId: "+15550000103",
              identifiers: [{ type: "phone_e164", value: "+15550000103" }],
            },
            message: {
              transport: "whatsapp",
              contentType: "text",
              text: "Hello from WhatsApp",
            },
          },
        },
      ]);

      // Wait for ConnectorRouter to deliver batches into MnevieOutgoingInstance
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 3;
      });

      // D15: unopted chat NEVER invoked readBytes(); opted chat DID invoke readBytes()
      expect(unoptedReadSpy).not.toHaveBeenCalled();
      expect(optedReadSpy).toHaveBeenCalledTimes(1);

      // Drain to InMemoryIngestionMockServer
      const drainRes = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(drainRes.ok).toBe(true);
      expect(drainRes.data).toEqual({ drained: 3, quarantined: 0 });

      const stored = server.getStoredEvents(installationId);
      expect(stored.map((e) => e.sourceEventId)).toEqual([
        "am-msg-unopted",
        "am-msg-opted",
        "wa-msg-1",
      ]);

      // T09: conversation.upserted with excluded: true purges spooled events for that chat
      emitters.get("whatsapp")!([
        {
          sourceId: "whatsapp",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "wa-msg-to-purge",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "wa-chat-purge", type: "direct", title: "Purge Me" },
            direction: "inbound",
            sender: {
              externalId: "+15550000104",
              identifiers: [{ type: "phone_e164", value: "+15550000104" }],
            },
            message: {
              transport: "whatsapp",
              contentType: "text",
              text: "Should be purged",
            },
          },
        },
      ]);
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 1;
      });

      emitters.get("whatsapp")!([
        {
          sourceId: "whatsapp",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "wa-conv-exclude",
            kind: "conversation.upserted",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "wa-chat-purge", type: "direct", title: "Purge Me" },
            excluded: true,
          },
        },
      ]);
      // Wait for Router delivery + T09 purge (message event purged; scrubbed tombstone remains spooled)
      await waitForCondition(() => {
        const routes = host.getUiState().routes;
        const waRoute = routes.find((r) => r.incomingId === "whatsapp" && r.outgoingId === "mnevie");
        return (waRoute?.deliveredEvents ?? 0) >= 3;
      });

      const purgeDrainRes = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(purgeDrainRes.ok).toBe(true);
      const storedIdsAfterPurge = server.getStoredEvents(installationId).map((e) => e.sourceEventId);
      expect(storedIdsAfterPurge).not.toContain("wa-msg-to-purge");
      expect(storedIdsAfterPurge).toContain("wa-conv-exclude");

      // Stale generation takeover: advancing generation on server causes 409 takeover_displaced on drain
      emitters.get("apple-messages")!([
        {
          sourceId: "apple-messages",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "am-msg-stale",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "chat-opted", type: "direct" },
            direction: "inbound",
            sender: {
              externalId: "+15550000102",
              identifiers: [{ type: "phone_e164", value: "+15550000102" }],
            },
            message: {
              transport: "imessage",
              contentType: "text",
              text: "Before takeover",
            },
          },
        },
      ]);
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 1;
      });

      server.advanceGeneration(installationId);
      const staleDrain = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(staleDrain.ok).toBe(true);
      expect(staleDrain.data).toEqual({ drained: 0, quarantined: 0 });

      const displacedSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie")!;
      expect(displacedSlot.snapshot?.status).toBe("takeover_displaced");
    } finally {
      await host.stop();
    }
  });

  it("delivers sms and rcs events from @mnevie/incoming-google-messages through ConnectorRouter to @mnevie/outgoing-mnevie and InMemoryIngestionMockServer", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_e2e_gmsg_1";
    const bearer = ["test", "e2e", "gmsg", "tok01"].join("_");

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

    const stubProtocol = createStubGoogleMessagesTransport({
      qrPayload: "https://g.co/messages/pair#c=e2e-gmsg-qr",
    });
    const controllers: Array<{ dispose(): void }> = [];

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

    const config: ConnectorAppConfig = {
      incoming: [
        {
          id: "google-messages",
          package: "@mnevie/incoming-google-messages",
          enabled: true,
          config: {
            autoStartWorker: false,
            autoConnect: false,
            syncWindow: {
              mode: "live",
              connectedAt: new Date("2026-12-01T00:00:00.000Z"),
            },
            createWorkerTransport: createInMemoryWorkerTransport,
          },
        },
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
      ],
      routes: [
        {
          incomingId: "google-messages",
          outgoingId: "mnevie",
          enabled: true,
        },
      ],
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/incoming-google-messages": googleMessagesIncomingPlugin,
        "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
      },
    });

    try {
      expect(
        fs.existsSync(path.join(dir, "outgoing", "mnevie", "sources", "google-messages", "connector.db")),
      ).toBe(true);

      const pairAction = await host.invokeAction("incoming", "google-messages", "start_pairing");
      expect(pairAction.ok).toBe(true);

      await stubProtocol.emitPaired({
        pairKey: "e2e-pair-key",
        sessionToken: "e2e-session-tok",
        deviceId: "e2e-dev-1",
        mobileId: "e2e-mob-1",
        pairedAtIso: "2026-12-01T10:00:00.000Z",
        accountPhoneE164: "+15550009001",
        accountDisplayName: "Android Device",
      });

      const tsBase = Date.parse("2026-12-01T12:00:00.000Z");
      await stubProtocol.emitConversations([
        {
          threadId: "thread-sms-1",
          title: "SMS Contact",
          isGroup: false,
          isRcs: false,
          protocol: "sms",
          lastMessageAtMs: tsBase,
        },
        {
          threadId: "thread-rcs-1",
          title: "RCS Contact",
          isGroup: false,
          isRcs: true,
          protocol: "rcs",
          lastMessageAtMs: tsBase + 1_000,
        },
      ]);

      await stubProtocol.emitMessages([
        {
          messageId: "msg-sms-1",
          threadId: "thread-sms-1",
          conversationType: "direct",
          senderId: "sender-sms",
          senderPhoneE164: "+15550009002",
          senderDisplayName: "SMS Contact",
          isFromSelf: false,
          text: "Hello over SMS",
          timestampMs: tsBase,
          protocol: "sms",
          isRcs: false,
        },
        {
          messageId: "msg-rcs-1",
          threadId: "thread-rcs-1",
          conversationType: "direct",
          senderId: "sender-rcs",
          senderPhoneE164: "+15550009003",
          senderDisplayName: "RCS Contact",
          isFromSelf: false,
          text: "Hello over RCS",
          timestampMs: tsBase + 1_000,
          protocol: "rcs",
          isRcs: true,
        },
      ]);

      // Wait for account.profile (2 from stub emitPaired + connected) + 2 conversations + 2 messages = 6 events
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) >= 6;
      });

      const drainRes = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(drainRes.ok).toBe(true);
      expect(drainRes.data).toEqual({ drained: 6, quarantined: 0 });

      const stored = server.getStoredEvents(installationId);
      const messageEvents = stored
        .map((item) => item.event)
        .filter((e) => e.kind === "message.created");
      expect(messageEvents).toHaveLength(2);
      expect(messageEvents.map((e) => e.message.transport)).toEqual(["sms", "rcs"]);
      expect(messageEvents.map((e) => e.message.text)).toEqual([
        "Hello over SMS",
        "Hello over RCS",
      ]);

      const routeStatus = host
        .getUiState()
        .routes.find((r) => r.incomingId === "google-messages" && r.outgoingId === "mnevie");
      expect(routeStatus?.enabled).toBe(true);
      expect(routeStatus?.deliveredEvents).toBeGreaterThanOrEqual(3);
    } finally {
      await host.stop();
      for (const c of controllers) {
        c.dispose();
      }
    }
  });

  it("isolates failing/slow second sink from @mnevie/outgoing-mnevie, enforces per-route enablement, and emits live route state updates", async () => {
    const dir = makeTempDir();
    const server = new InMemoryIngestionMockServer();
    const installationId = "inst_e2e_multi_out_1";
    const bearer = ["test", "e2e", "multi", "tok01"].join("_");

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

    let releaseSlowGate!: () => void;
    const slowGate = new Promise<void>((resolve) => {
      releaseSlowGate = resolve;
    });
    let failFirstSlow = true;
    const slowSinkDelivered: Array<{ sourceId: string; id: string }> = [];

    const slowSinkPlugin: OutgoingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "slow-sink",
        direction: "outgoing",
        displayName: "Slow Sink",
        subtitle: "Slow/failing secondary destination",
        platforms: ["macos", "windows"],
        capabilities: { diagnostics: true },
        configSchema: { type: "object" },
      },
      async create(): Promise<OutgoingConnectorInstance> {
        return {
          async start() {},
          async stop() {},
          async ingest(sourceId, events) {
            await slowGate;
            if (failFirstSlow) {
              failFirstSlow = false;
              throw new Error("slow_sink_unavailable");
            }
            for (const ev of events) {
              slowSinkDelivered.push({ sourceId, id: ev.event.sourceEventId });
            }
          },
          getSnapshot: () => ({
            status: "connected",
            statusLabel: "Connected",
            uiView: { overviewCard: { metrics: [] }, sections: [] },
          }),
          onStateChanged: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unsupported_action" }),
        };
      },
    };

    const emitters = new Map<string, (events: readonly NormalizedIncomingEvent[]) => void>();
    const config: ConnectorAppConfig = {
      incoming: [
        { id: "apple-messages", package: "@mnevie/test-am", enabled: true, config: {} },
        { id: "whatsapp", package: "@mnevie/test-wa", enabled: true, config: {} },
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
          id: "slow-sink",
          package: "@mnevie/test-slow-sink",
          enabled: true,
          config: {},
        },
      ],
      routes: [
        { incomingId: "apple-messages", outgoingId: "mnevie", enabled: true },
        { incomingId: "apple-messages", outgoingId: "slow-sink", enabled: true },
        { incomingId: "whatsapp", outgoingId: "mnevie", enabled: true },
        { incomingId: "whatsapp", outgoingId: "slow-sink", enabled: true },
      ],
    };

    const host = await startDesktopHostService({
      userDataDir: dir,
      platformKind: "macos",
      adapters: createHostAdapters(dir),
      connectorsConfig: config,
      secretStoreFactory: () => createInMemorySecretStore(),
      pluginOverrides: {
        "@mnevie/test-am": createEmitterIncomingPlugin("apple-messages", "Apple Messages", emitters),
        "@mnevie/test-wa": createEmitterIncomingPlugin("whatsapp", "WhatsApp", emitters),
        "@mnevie/outgoing-mnevie": mnevieOutgoingPlugin,
        "@mnevie/test-slow-sink": slowSinkPlugin,
      },
    });

    const routeSnapshots: Array<readonly RouteStatusView[]> = [];
    const unsubState = host.onStateChanged((state) => {
      routeSnapshots.push(state.routes.map((r) => ({ ...r })));
    });

    try {
      // Disable (whatsapp, slow-sink) while leaving (whatsapp, mnevie) and (apple-messages, slow-sink) enabled
      await host.routes.setEnabled("whatsapp", "slow-sink", false);

      const nowIso = "2026-12-04T09:00:00.000Z";
      // First apple-messages event enters slow-sink and blocks on slowGate
      emitters.get("apple-messages")!([
        {
          sourceId: "apple-messages",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "am-slow-1",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "c1", type: "direct" },
            direction: "inbound",
            sender: {
              externalId: "+15550000201",
              identifiers: [{ type: "phone_e164", value: "+15550000201" }],
            },
            message: { transport: "imessage", contentType: "text", text: "First" },
          },
        },
      ]);
      await new Promise((r) => setTimeout(r, 20));

      // Second apple-messages event queues behind am-slow-1 on slow-sink, plus whatsapp event for mnevie only
      emitters.get("apple-messages")!([
        {
          sourceId: "apple-messages",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "am-slow-2",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "c1", type: "direct" },
            direction: "inbound",
            sender: {
              externalId: "+15550000201",
              identifiers: [{ type: "phone_e164", value: "+15550000201" }],
            },
            message: { transport: "imessage", contentType: "text", text: "Second" },
          },
        },
      ]);
      emitters.get("whatsapp")!([
        {
          sourceId: "whatsapp",
          receivedAtIso: nowIso,
          event: {
            sourceEventId: "wa-fast-1",
            kind: "message.created",
            occurredAt: nowIso,
            mode: "live",
            conversation: { externalId: "wa-c1", type: "direct" },
            direction: "inbound",
            sender: {
              externalId: "+15550000202",
              identifiers: [{ type: "phone_e164", value: "+15550000202" }],
            },
            message: { transport: "whatsapp", contentType: "text", text: "Fast WA" },
          },
        },
      ]);

      // mnevie receives all 3 events immediately with zero delay while slow-sink is still blocked!
      await waitForCondition(() => {
        const mnevieSlot = host.getUiState().outgoing.find((s) => s.manifest.id === "mnevie");
        return (mnevieSlot?.snapshot?.queuedEvents ?? 0) === 3;
      });

      const midRoutes = host.getUiState().routes;
      expect(
        midRoutes.find((r) => r.incomingId === "apple-messages" && r.outgoingId === "mnevie"),
      ).toMatchObject({
        enabled: true,
        queuedEvents: 0,
        deliveredEvents: 2,
        failedDeliveries: 0,
        lastError: null,
      });
      expect(
        midRoutes.find((r) => r.incomingId === "whatsapp" && r.outgoingId === "mnevie"),
      ).toMatchObject({
        enabled: true,
        queuedEvents: 0,
        deliveredEvents: 1,
        failedDeliveries: 0,
        lastError: null,
      });
      expect(
        midRoutes.find((r) => r.incomingId === "apple-messages" && r.outgoingId === "slow-sink"),
      ).toMatchObject({
        enabled: true,
        queuedEvents: 1,
        deliveredEvents: 0,
      });
      expect(
        midRoutes.find((r) => r.incomingId === "whatsapp" && r.outgoingId === "slow-sink"),
      ).toMatchObject({
        enabled: false,
        queuedEvents: 0,
        deliveredEvents: 0,
      });

      // Live onStateChanged emitted queuedEvents > 0 for slow-sink
      expect(
        routeSnapshots.some((snap) =>
          snap.some(
            (r) =>
              r.incomingId === "apple-messages" &&
              r.outgoingId === "slow-sink" &&
              r.queuedEvents === 1,
          ),
        ),
      ).toBe(true);

      // Drain mnevie -> verify all 3 events reached mock server while slow-sink is still blocked
      const drainRes = await host.invokeAction("outgoing", "mnevie", "drain_now");
      expect(drainRes.ok).toBe(true);
      expect(drainRes.data).toEqual({ drained: 3, quarantined: 0 });

      // Release slow-sink: am-slow-1 fails (increments failedDeliveries), am-slow-2 succeeds (clears lastError)
      releaseSlowGate();
      await waitForCondition(() => {
        const r = host
          .getUiState()
          .routes.find((x) => x.incomingId === "apple-messages" && x.outgoingId === "slow-sink");
        return (r?.failedDeliveries ?? 0) === 1 && (r?.deliveredEvents ?? 0) === 1;
      });

      const finalSlowRoute = host
        .getUiState()
        .routes.find((r) => r.incomingId === "apple-messages" && r.outgoingId === "slow-sink");
      expect(finalSlowRoute).toMatchObject({
        enabled: true,
        queuedEvents: 0,
        deliveredEvents: 1,
        failedDeliveries: 1,
        lastError: null,
      });
      expect(slowSinkDelivered).toEqual([{ sourceId: "apple-messages", id: "am-slow-2" }]);
    } finally {
      unsubState();
      releaseSlowGate();
      await host.stop();
    }
  });
});
