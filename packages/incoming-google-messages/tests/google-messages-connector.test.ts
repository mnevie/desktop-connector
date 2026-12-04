import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type {
  ConnectorPluginContext,
  NormalizedIncomingEvent,
} from "@mnevie/connector-core";
import {
  assertValidConnectorSnapshot,
  createTestPluginContext,
  runIncomingPluginConformance,
} from "@mnevie/connector-core/testing";
import { SanitizedDiagnosticsSnapshotSchema } from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPermissionSettingsUrl,
  getPlatformInfo,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import {
  MessageCreatedEventSchema,
  ReactionSetEventSchema,
} from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it, vi } from "vitest";
import googleMessagesIncomingPlugin, {
  EncryptedGoogleMessagesSessionStore,
  GoogleMessagesIncomingInstance,
  buildNormalizedIncomingEvents,
  createGoogleMessagesWorkerController,
  createStubGoogleMessagesTransport,
  type GoogleMessagesIncomingConfig,
  type ParentPortLike,
  type WorkerTransport,
} from "../src/index.js";

const tempDirs: string[] = [];
const activeCleanups: Array<() => Promise<void> | void> = [];

function createPortPair(): {
  port: ParentPortLike;
  transport: WorkerTransport;
} {
  const toWorker = new EventEmitter();
  const toMain = new EventEmitter();
  const queuedToMain: unknown[] = [];
  let mainSubscribed = false;

  return {
    port: {
      postMessage: (msg) =>
        queueMicrotask(() => {
          if (!mainSubscribed) {
            queuedToMain.push(msg);
          } else {
            toMain.emit("message", msg);
          }
        }),
      on: (_ev, listener) => toWorker.on("message", listener),
      off: (_ev, listener) => toWorker.off("message", listener),
    },
    transport: {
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
    },
  };
}

function createPluginTestContext(config: GoogleMessagesIncomingConfig): {
  ctx: ConnectorPluginContext<GoogleMessagesIncomingConfig>;
  baseDir: string;
} {
  const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-gmsg-plugin-"));
  tempDirs.push(baseDir);
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  const platformInfo = getPlatformInfo();
  return {
    baseDir,
    ctx: {
      connectorId: "google-messages",
      appName: "Messaging Connector",
      appVersion: "0.1.0-test",
      platform: platformInfo.kind,
      platformInfo,
      config,
      paths,
      secretStore: createInMemorySecretStore(),
      permissions: {
        getSettingsUrl: (kind) => getPermissionSettingsUrl(kind, platformInfo.kind),
        openSettings: async () => false,
      },
      notifications: createNoopNotificationAdapter(),
      updater: createNoopUpdaterAdapter(),
      openExternalUrl: async () => {},
      logger: {
        info: () => {},
        warn: () => {},
        error: () => {},
      },
      onError: () => {},
    },
  };
}

afterEach(async () => {
  while (activeCleanups.length > 0) {
    await Promise.resolve(activeCleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("Google Messages Incoming Connector Plugin", () => {
  it("passes runIncomingPluginConformance from @mnevie/connector-core/testing", async () => {
    await runIncomingPluginConformance({
      plugin: googleMessagesIncomingPlugin,
      sampleAction: { actionId: "set_sync_settings", payload: { mode: "backfill", backfillDays: 3 } },
    });

    const customHandle = createTestPluginContext<GoogleMessagesIncomingConfig>({
      connectorId: "google-messages",
      config: { autoStartWorker: false, autoConnect: false },
    });
    activeCleanups.push(() => customHandle.cleanup());
    await runIncomingPluginConformance({
      plugin: googleMessagesIncomingPlugin,
      context: customHandle.context,
      sampleAction: { actionId: "pause" },
    });
  });

  it("opens zero external network connections on boot when unpaired or autoStartWorker/autoConnect is false", async () => {
    const transportFactorySpy = vi.fn(() => {
      throw new Error("Should not spawn worker transport on unpaired boot");
    });

    // 1. Unpaired boot with autoStartWorker=true must NOT spawn worker or open network.
    const { ctx: unpairedCtx } = createPluginTestContext({
      autoStartWorker: true,
      createWorkerTransport: transportFactorySpy,
    });
    const unpairedInstance = await googleMessagesIncomingPlugin.create(unpairedCtx);
    activeCleanups.push(() => unpairedInstance.stop());
    await unpairedInstance.start();
    expect(transportFactorySpy).not.toHaveBeenCalled();

    // 2. Paired boot with autoConnect=false must NOT spawn worker or open network.
    const { ctx: pairedCtx } = createPluginTestContext({
      autoStartWorker: true,
      autoConnect: false,
      createWorkerTransport: transportFactorySpy,
    });
    const preStore = await EncryptedConnectorStore.open({
      dbPath: pairedCtx.paths.dbPath,
      secretStore: pairedCtx.secretStore,
    });
    try {
      const preSessionStore = await EncryptedGoogleMessagesSessionStore.open({
        store: preStore,
        secretStore: pairedCtx.secretStore,
      });
      try {
        preSessionStore.saveSession({
          pairKey: "pk-saved",
          sessionToken: "tok-saved",
          deviceId: "dev-saved",
          mobileId: "mob-saved",
          pairedAtIso: "2026-12-01T12:00:00.000Z",
        });
      } finally {
        preSessionStore.close();
      }
    } finally {
      preStore.close();
    }

    const pairedInstance = await googleMessagesIncomingPlugin.create(pairedCtx);
    activeCleanups.push(() => pairedInstance.stop());
    await pairedInstance.start();
    expect(transportFactorySpy).not.toHaveBeenCalled();
  });

  it("handles QR pairing, sms/rcs event mapping, lazy attachment read-time guards, filters, diagnostics, and unlink", async () => {
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");
    const { port, transport } = createPortPair();
    const mediaSpy = vi.fn(async () => new Uint8Array([9, 8, 7, 6]));

    const stub = createStubGoogleMessagesTransport({
      qrPayload: "https://g.co/messages/pair#c=smoke-qr",
      mediaBytesById: { "att-rcs-1": new Uint8Array([9, 8, 7, 6]) },
    });
    const originalDownload = stub.downloadMedia.bind(stub);
    stub.downloadMedia = async (desc, opts) => {
      await mediaSpy();
      return await originalDownload(desc, opts);
    };

    const controller = createGoogleMessagesWorkerController(port, {
      createProtocolClient: () => stub,
    });

    const qrPayloads: string[] = [];
    const { ctx, baseDir } = createPluginTestContext({
      autoStartWorker: true,
      now: () => fixedNow,
      createWorkerTransport: () => transport,
      onQr: (qr) => qrPayloads.push(qr),
    });

    const instance = (await googleMessagesIncomingPlugin.create(
      ctx,
    )) as GoogleMessagesIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      controller.dispose();
    });

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((batch) => {
      emitted.push(...batch);
    });

    await instance.start();
    expect(assertValidConnectorSnapshot(instance.getSnapshot()).status).toBe("disconnected");

    // Start QR pairing -> emits qr block with safe data:image/png;base64 URL.
    expect((await instance.invokeAction("start_pairing")).ok).toBe(true);
    await vi.waitFor(
      () => {
        const snap = assertValidConnectorSnapshot(instance.getSnapshot());
        const qrBlock = snap.uiView.sections[0]?.blocks.find((b) => b.type === "qr");
        expect(qrBlock).toBeDefined();
        expect(qrBlock?.type === "qr" ? qrBlock.dataUrl : "").toMatch(/^data:image\/png;base64,/);
      },
      { timeout: 5_000 },
    );
    expect(qrPayloads).toContain("https://g.co/messages/pair#c=smoke-qr");

    // Complete pairing.
    await stub.emitPaired({
      pairKey: "pair-1",
      sessionToken: "sess-1",
      deviceId: "dev-1",
      mobileId: "mob-1",
      pairedAtIso: "2026-12-01T15:00:00.000Z",
      accountPhoneE164: "+15550001000",
      accountDisplayName: "Pat Android",
    });

    await vi.waitFor(
      () => {
        expect(assertValidConnectorSnapshot(instance.getSnapshot()).status).toBe("connected");
      },
      { timeout: 5_000 },
    );

    // Emit conversations, enable attachments on thread-rcs, and emit messages.
    await stub.emitConversations([
      { threadId: "thread-sms", title: "Bank Alert", isGroup: false, protocol: "sms" },
      { threadId: "thread-rcs", title: "Alex", isGroup: false, isRcs: true },
    ]);
    await vi.waitFor(() => {
      expect(instance.filters.getFilterState().chats.length).toBe(2);
    });

    await instance.filters.toggleChatExcluded("thread-sms", true);
    await instance.filters.toggleChatAttachments("thread-rcs", true);

    await stub.emitMessages([
      {
        messageId: "m-excluded",
        threadId: "thread-sms",
        isFromSelf: false,
        text: "Excluded SMS body",
        timestampMs: fixedNow,
        protocol: "sms",
      },
      {
        messageId: "m-rcs-att",
        threadId: "thread-rcs",
        senderPhoneE164: "+15550002222",
        isFromSelf: false,
        text: "Photo via RCS",
        timestampMs: fixedNow,
        isRcs: true,
        attachments: [
          {
            mediaId: "att-rcs-1",
            mimeType: "image/png",
            fileName: "snap.png",
            sizeBytes: 4,
          },
        ],
      },
    ]);

    await vi.waitFor(
      () => {
        expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:m-rcs-att")).toBe(true);
      },
      { timeout: 5_000 },
    );

    // Excluded SMS thread message body MUST NOT be emitted.
    expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:m-excluded")).toBe(false);
    expect(
      emitted.some(
        (e) =>
          e.event.kind === "conversation.upserted" &&
          e.event.conversation.externalId === "gmsg:thread-sms" &&
          e.event.excluded === true,
      ),
    ).toBe(true);

    // Attachment download must be strictly lazy (not called until readBytes()).
    expect(mediaSpy).not.toHaveBeenCalled();
    const attEvent = emitted.find((e) => e.event.sourceEventId === "gmsg_msg:m-rcs-att")!;
    expect(attEvent.attachments).toHaveLength(1);
    const handle = attEvent.attachments![0]!;

    // While paused, readBytes() must reject cleanly without calling downloadMedia.
    await instance.invokeAction("pause");
    expect(assertValidConnectorSnapshot(instance.getSnapshot()).status).toBe("paused");
    await expect(handle.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_download_paused",
    });
    expect(mediaSpy).not.toHaveBeenCalled();

    // Resume -> readBytes() downloads bytes lazily.
    await instance.invokeAction("resume");
    const bytes = await handle.readBytes();
    expect(Array.from(bytes)).toEqual([9, 8, 7, 6]);
    expect(mediaSpy).toHaveBeenCalledTimes(1);

    // Disabling attachments for chat blocks future readBytes() calls.
    await instance.filters.toggleChatAttachments("thread-rcs", false);
    await expect(handle.readBytes()).rejects.toMatchObject({
      code: "gmessages_attachments_disabled",
    });

    // Export sanitized diagnostics.
    const diag = await instance.exportDiagnostics();
    SanitizedDiagnosticsSnapshotSchema.parse(diag);
    expect(diag.appId).toBe("incoming:google-messages");
    expect(diag.counters.uploadedEvents).toBeGreaterThan(0);

    // Session expiry transitions to requires_reconnect.
    await stub.emitSessionExpired();
    await vi.waitFor(
      () => {
        const snap = assertValidConnectorSnapshot(instance.getSnapshot());
        expect(snap.status).toBe("requires_reconnect");
        expect(snap.statusLabel).toBe("Reconnect required");
      },
      { timeout: 5_000 },
    );

    // Disconnect wipes local DB & session state cleanly.
    expect((await instance.invokeAction("disconnect")).ok).toBe(true);
    const disconnectedSnap = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(disconnectedSnap.status).toBe("disconnected");
    expect(fs.existsSync(path.join(baseDir, "connector.db"))).toBe(false);
  });

  it("handles paired autoStartWorker=false, unpaired fetch/WS zero-network, cancel_pairing, relink, bounded stop on throwing IPC, and dynamic readBytes guards", async () => {
    // 1. Unpaired start() with no createWorkerTransport makes zero fetch/WebSocket calls.
    const fetchSpy = vi.fn(async () => {
      throw new Error("Unexpected network fetch on unpaired start()");
    });
    const wsSpy = vi.fn(() => {
      throw new Error("Unexpected WebSocket on unpaired start()");
    });
    vi.stubGlobal("fetch", fetchSpy);
    vi.stubGlobal("WebSocket", wsSpy);
    try {
      const { ctx: noTransportCtx } = createPluginTestContext({
        autoStartWorker: true,
        autoConnect: true,
      });
      const inst = await googleMessagesIncomingPlugin.create(noTransportCtx);
      activeCleanups.push(() => inst.stop());
      await inst.start();
      expect(fetchSpy).not.toHaveBeenCalled();
      expect(wsSpy).not.toHaveBeenCalled();
    } finally {
      vi.unstubAllGlobals();
    }

    // 2. Paired start() with autoStartWorker=false must NOT spawn worker.
    const transportFactorySpy = vi.fn(() => {
      throw new Error("Should not spawn worker when autoStartWorker is false");
    });
    const { ctx: pairedNoWorkerCtx } = createPluginTestContext({
      autoStartWorker: false,
      autoConnect: true,
      createWorkerTransport: transportFactorySpy,
    });
    const preStore = await EncryptedConnectorStore.open({
      dbPath: pairedNoWorkerCtx.paths.dbPath,
      secretStore: pairedNoWorkerCtx.secretStore,
    });
    try {
      const preSession = await EncryptedGoogleMessagesSessionStore.open({
        store: preStore,
        secretStore: pairedNoWorkerCtx.secretStore,
      });
      try {
        preSession.saveSession({
          pairKey: "pk-no-worker",
          sessionToken: "tok-no-worker",
          deviceId: "dev-no-worker",
          mobileId: "mob-no-worker",
          pairedAtIso: "2026-12-01T12:00:00.000Z",
        });
      } finally {
        preSession.close();
      }
    } finally {
      preStore.close();
    }

    const pairedNoWorkerInst = await googleMessagesIncomingPlugin.create(pairedNoWorkerCtx);
    activeCleanups.push(() => pairedNoWorkerInst.stop());
    await pairedNoWorkerInst.start();
    expect(transportFactorySpy).not.toHaveBeenCalled();

    // 3. start_pairing -> cancel_pairing -> start_pairing -> paired -> relink (preserves catalog/filters) -> bounded stop when IPC throws.
    let activeStub = createStubGoogleMessagesTransport({
      mediaBytesById: {
        "m-ok": new Uint8Array([1, 2, 3]),
        "m-oversize-actual": new Uint8Array(32),
      },
    });
    const spawnedControllers: Array<{ dispose(): void }> = [];
    const spawnTransport = (): WorkerTransport => {
      const { port, transport } = createPortPair();
      activeStub = createStubGoogleMessagesTransport({
        mediaBytesById: {
          "m-ok": new Uint8Array([1, 2, 3]),
          "m-oversize-actual": new Uint8Array(32),
        },
      });
      const ctrl = createGoogleMessagesWorkerController(port, {
        createProtocolClient: () => activeStub,
      });
      spawnedControllers.push(ctrl);
      return transport;
    };
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");
    const { ctx } = createPluginTestContext({
      autoStartWorker: true,
      now: () => fixedNow,
      maxAttachmentBytes: 8,
      workerShutdownTimeoutMs: 100,
      createWorkerTransport: spawnTransport,
    });

    const instance = (await googleMessagesIncomingPlugin.create(
      ctx,
    )) as GoogleMessagesIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      for (const ctrl of spawnedControllers) {
        ctrl.dispose();
      }
    });

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((batch) => {
      emitted.push(...batch);
    });
    await instance.start();

    expect((await instance.invokeAction("start_pairing")).ok).toBe(true);
    expect(assertValidConnectorSnapshot(instance.getSnapshot()).status).toBe("connecting");
    expect((await instance.invokeAction("cancel_pairing")).ok).toBe(true);
    const afterCancel = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(afterCancel.status).toBe("disconnected");
    expect(afterCancel.uiView.sections[0]?.blocks.some((b) => b.type === "qr")).toBe(false);

    // Pair and populate chat catalog + opt_in filter policy.
    expect((await instance.invokeAction("start_pairing")).ok).toBe(true);
    await activeStub.emitPaired();
    await vi.waitFor(() => {
      expect(instance.getSnapshot().status).toBe("connected");
    });

    await activeStub.emitConversations([
      { threadId: "t-opt-in", title: "Opted In", isGroup: false, isRcs: true },
      { threadId: "t-unlisted", title: "Unlisted", isGroup: false, isRcs: true },
    ]);
    await vi.waitFor(() => {
      expect(instance.filters.getFilterState().chats).toHaveLength(2);
    });
    await instance.filters.setFilterMode("opt_in");
    await instance.filters.toggleChatExcluded("t-opt-in", false);
    await instance.filters.toggleChatAttachments("t-opt-in", true);

    await activeStub.emitMessages([
      {
        messageId: "m-unlisted",
        threadId: "t-unlisted",
        isFromSelf: false,
        text: "Should be blocked in opt_in mode",
        timestampMs: fixedNow,
        isRcs: true,
      },
      {
        messageId: "m-ok-att",
        threadId: "t-opt-in",
        isFromSelf: false,
        text: "Allowed",
        timestampMs: fixedNow,
        isRcs: true,
        attachments: [{ mediaId: "m-ok", mimeType: "image/png", sizeBytes: 3 }],
      },
      {
        messageId: "m-oversize-declared",
        threadId: "t-opt-in",
        isFromSelf: false,
        text: "Declared oversize",
        timestampMs: fixedNow,
        isRcs: true,
        attachments: [{ mediaId: "m-ok", mimeType: "image/png", sizeBytes: 100 }],
      },
      {
        messageId: "m-oversize-actual",
        threadId: "t-opt-in",
        isFromSelf: false,
        text: "Actual oversize",
        timestampMs: fixedNow,
        isRcs: true,
        attachments: [{ mediaId: "m-oversize-actual", mimeType: "image/png" }],
      },
    ]);

    await vi.waitFor(() => {
      expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:m-oversize-actual")).toBe(true);
    });
    expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:m-unlisted")).toBe(false);

    const declaredOversizeHandle = emitted.find(
      (e) => e.event.sourceEventId === "gmsg_msg:m-oversize-declared",
    )!.attachments![0]!;
    await expect(declaredOversizeHandle.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_payload_too_large",
    });

    const actualOversizeHandle = emitted.find(
      (e) => e.event.sourceEventId === "gmsg_msg:m-oversize-actual",
    )!.attachments![0]!;
    await expect(actualOversizeHandle.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_payload_too_large",
    });

    const validHandle = emitted.find(
      (e) => e.event.sourceEventId === "gmsg_msg:m-ok-att",
    )!.attachments![0]!;

    // Relink clears session while preserving prefs/catalog AND halts prior attachment handles.
    expect((await instance.invokeAction("relink")).ok).toBe(true);
    expect(instance.getSessionStore()?.hasSession()).toBe(false);
    expect(instance.filters.getFilterState().filterMode).toBe("opt_in");
    expect(instance.filters.getFilterState().chats).toHaveLength(2);
    await expect(validHandle.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_download_halted",
    });

    // Bounded stop() when worker stop RPC throws synchronously and transport.kill() throws.
    const toMainBroken = new EventEmitter();
    const brokenTransport: WorkerTransport = {
      postMessage(msg: unknown) {
        const typed = msg as { type?: string; requestId?: string };
        if (typed.type === "init") {
          queueMicrotask(() =>
            toMainBroken.emit("message", { type: "rpc_result", requestId: typed.requestId, ok: true }),
          );
        } else if (typed.type === "start_pairing") {
          queueMicrotask(() =>
            toMainBroken.emit("message", {
              type: "rpc_result",
              requestId: typed.requestId,
              ok: true,
              data: { qrPayload: "https://g.co/messages/pair#c=broken" },
            }),
          );
        } else if (typed.type === "stop") {
          throw new Error("IPC channel closed synchronously");
        }
      },
      onMessage(listener) {
        toMainBroken.on("message", listener);
        queueMicrotask(() => toMainBroken.emit("message", { type: "ready", pid: 999 }));
        return () => toMainBroken.off("message", listener);
      },
      onExit(listener) {
        toMainBroken.on("exit", listener);
        return () => toMainBroken.off("exit", listener);
      },
      kill() {
        throw new Error("kill failed");
      },
    };
    const { ctx: brokenCtx } = createPluginTestContext({
      autoStartWorker: true,
      workerShutdownTimeoutMs: 100,
      createWorkerTransport: () => brokenTransport,
    });
    const brokenInst = await googleMessagesIncomingPlugin.create(brokenCtx);
    activeCleanups.push(() => brokenInst.stop());
    await brokenInst.start();
    await brokenInst.invokeAction("start_pairing");
    await expect(brokenInst.stop()).resolves.toBeUndefined();

    // Direct local-attachments check: isHalted takes precedence over isPaused and isConversationAttachmentsEnabled.
    let halted = true;
    const directNorm = buildNormalizedIncomingEvents(
      [
        {
          sourceEventId: "gmsg_msg:direct-1",
          kind: "message.created",
          occurredAt: "2026-12-01T15:00:00.000Z",
          mode: "live",
          conversation: { externalId: "gmsg:c1", type: "direct" },
          direction: "inbound",
          sender: {
            externalId: "+15550001111",
            identifiers: [{ type: "phone_e164", value: "+15550001111" }],
          },
          message: {
            transport: "rcs",
            contentType: "image",
            attachments: [{ kind: "image", uploaded: false, mimeType: "image/png" }],
          },
        },
      ],
      [
        {
          eventKind: "message.created",
          conversationExternalId: "gmsg:c1",
          targetSourceEventId: "gmsg_msg:direct-1",
          attachmentIndex: 0,
          mediaDescriptor: { mediaId: "att-1", mimeType: "image/png" },
        },
      ],
      {
        sourceId: "google-messages",
        receivedAtIso: "2026-12-01T15:00:00.000Z",
        isConversationExcluded: () => false,
        isConversationAttachmentsEnabled: () => true,
        isPaused: () => true,
        isHalted: () => halted,
        downloadMedia: async () => new Uint8Array([1]),
      },
    );
    await expect(directNorm[0]!.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_download_halted",
    });
    halted = false;
    await expect(directNorm[0]!.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_download_paused",
    });
  });

  it("preserves group type across message batches, resolves standalone reactions & exclusions, prevents pairing/cancel & concurrent-bridge races, supports start() after disconnect, and aligns sparse attachment handles (Bugs 1-4, 7)", async () => {
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");
    const makeStub = () => {
      const s = createStubGoogleMessagesTransport({
        mediaBytesById: {
          "att-0": new Uint8Array([10]),
          "att-2": new Uint8Array([20]),
        },
      });
      const origStartPairing = s.startPairing.bind(s);
      s.startPairing = async () => {
        await new Promise((r) => setTimeout(r, 30));
        return await origStartPairing();
      };
      return s;
    };

    let stub = makeStub();
    const controllers: Array<{ dispose(): void }> = [];
    const spawnTransport = (): WorkerTransport => {
      const { port, transport } = createPortPair();
      stub = makeStub();
      const ctrl = createGoogleMessagesWorkerController(port, {
        createProtocolClient: () => stub,
      });
      controllers.push(ctrl);
      return transport;
    };

    const { ctx } = createPluginTestContext({
      autoStartWorker: true,
      now: () => fixedNow,
      createWorkerTransport: spawnTransport,
    });
    const instance = (await googleMessagesIncomingPlugin.create(
      ctx,
    )) as GoogleMessagesIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      for (const ctrl of controllers) {
        ctrl.dispose();
      }
    });

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((batch) => {
      emitted.push(...batch);
    });
    await instance.start();

    // Bug 3: start_pairing -> immediate cancel_pairing leaves zero stale QR block.
    const pStart = instance.invokeAction("start_pairing");
    await new Promise((r) => setTimeout(r, 5));
    const pCancel = instance.invokeAction("cancel_pairing");
    const [resStart, resCancel] = await Promise.all([pStart, pCancel]);
    expect(resStart.ok).toBe(true);
    expect(resCancel.ok).toBe(true);
    const snapAfterCancel = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(snapAfterCancel.status).toBe("disconnected");
    expect(snapAfterCancel.uiView.sections[0]?.blocks.some((b) => b.type === "qr")).toBe(false);

    // Pair normally now.
    expect((await instance.invokeAction("start_pairing")).ok).toBe(true);
    await stub.emitPaired({
      pairKey: "pk-1",
      sessionToken: "st-1",
      deviceId: "dev-1",
      mobileId: "mob-1",
      pairedAtIso: "2026-12-01T15:00:00.000Z",
      accountPhoneE164: "+15550001000",
      accountDisplayName: "Pat Old",
    });
    await vi.waitFor(() => {
      expect(instance.getSnapshot().status).toBe("connected");
    });

    // Bug 1 + Bug 2: group chat type preserved & standalone reaction exclusion + resolution.
    await stub.emitConversations([
      { threadId: "grp-1", title: "Family Group", isGroup: true, isRcs: true, lastMessageAtMs: fixedNow - 5_000 },
      { threadId: "chat-excl", title: "Excluded Chat", isGroup: false, isRcs: true, lastMessageAtMs: fixedNow - 2_000 },
      { threadId: "chat-other", title: "Other Chat", isGroup: false, isRcs: true, lastMessageAtMs: fixedNow },
    ]);
    await vi.waitFor(() => {
      expect(instance.filters.getFilterState().chats).toHaveLength(3);
    });
    await instance.filters.toggleChatExcluded("chat-excl", true);
    await instance.filters.toggleChatAttachments("grp-1", true);

    await stub.emitMessages([
      {
        messageId: "msg-in-excl",
        threadId: "chat-excl",
        isFromSelf: false,
        text: "Excluded msg",
        timestampMs: fixedNow,
        isRcs: true,
      },
      {
        messageId: "msg-in-grp",
        threadId: "grp-1",
        isFromSelf: false,
        text: "Group msg with sparse attachments",
        timestampMs: fixedNow,
        isRcs: true,
        attachments: [
          { mediaId: "att-0", mimeType: "image/png", sizeBytes: 1 },
          { mediaId: "", mimeType: "image/png", sizeBytes: 1 },
          { mediaId: "att-2", mimeType: "image/png", sizeBytes: 1 },
        ],
      },
    ]);

    await vi.waitFor(() => {
      expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:msg-in-grp")).toBe(true);
    });

    // Bug 1: group chat remains isGroup=true in catalog and message event has type="group".
    const grpChat = instance.filters.getFilterState().chats.find((c) => c.externalId === "gmsg:grp-1");
    expect(grpChat?.isGroup).toBe(true);
    const grpMsgRaw = emitted.find((e) => e.event.sourceEventId === "gmsg_msg:msg-in-grp")!;
    const grpMsgParsed = MessageCreatedEventSchema.parse(grpMsgRaw.event);
    expect(grpMsgParsed.conversation.type).toBe("group");

    // Bug 7.4: sparse attachment handle positional alignment (length 3, index 2 reads att-2, index 1 rejects).
    expect(grpMsgRaw.attachments).toHaveLength(3);
    expect(Array.from(await grpMsgRaw.attachments![0]!.readBytes())).toEqual([10]);
    await expect(grpMsgRaw.attachments![1]!.readBytes()).rejects.toMatchObject({
      code: "gmessages_media_download_unavailable",
    });
    expect(Array.from(await grpMsgRaw.attachments![2]!.readBytes())).toEqual([20]);

    // Bug 2: standalone reaction targeting excluded message is dropped (NOT routed to chat-other!).
    const countBeforeRx = emitted.length;
    await stub.emitReaction({
      targetMessageId: "msg-in-excl",
      actorId: "p1",
      emoji: "❤️",
      reactedAtMs: fixedNow + 1_000,
    });
    // Also reaction targeting unknown message without threadId is dropped cleanly.
    await stub.emitReaction({
      targetMessageId: "msg-unknown-999",
      actorId: "p1",
      emoji: "🔥",
      reactedAtMs: fixedNow + 1_500,
    });
    // Reaction targeting group message resolves to gmsg:grp-1 and type="group".
    await stub.emitReaction({
      targetMessageId: "msg-in-grp",
      actorId: "p1",
      emoji: "🎉",
      reactedAtMs: fixedNow + 2_000,
    });
    await vi.waitFor(() => {
      expect(emitted.some((e) => e.event.kind === "reaction.set")).toBe(true);
    });
    expect(emitted.slice(countBeforeRx).filter((e) => e.event.kind === "reaction.set")).toHaveLength(1);
    const rxEmitted = ReactionSetEventSchema.parse(
      emitted.find((e) => e.event.kind === "reaction.set")!.event,
    );
    expect(rxEmitted.conversation.externalId).toBe("gmsg:grp-1");
    expect(rxEmitted.conversation.type).toBe("group");

    // Bug 7.3: relink clears mapper selfAccount so subsequent outbound messages don't inherit old displayName.
    expect((await instance.invokeAction("relink")).ok).toBe(true);
    await stub.emitPaired({
      pairKey: "pk-2",
      sessionToken: "st-2",
      deviceId: "dev-2",
      mobileId: "mob-2",
      pairedAtIso: "2026-12-01T15:05:00.000Z",
    });
    await vi.waitFor(() => {
      expect(instance.getSnapshot().status).toBe("connected");
    });
    await stub.emitMessages([
      {
        messageId: "msg-after-relink",
        threadId: "grp-1",
        isFromSelf: true,
        text: "After relink",
        timestampMs: fixedNow + 5_000,
        isRcs: true,
      },
    ]);
    await vi.waitFor(() => {
      expect(emitted.some((e) => e.event.sourceEventId === "gmsg_msg:msg-after-relink")).toBe(true);
    });
    const relinkedOut = MessageCreatedEventSchema.parse(
      emitted.find((e) => e.event.sourceEventId === "gmsg_msg:msg-after-relink")!.event,
    );
    expect(relinkedOut.sender.displayName).toBeUndefined();
    expect(relinkedOut.sender.externalId).not.toBe("+15550001000");

    // Bug 7.2: disconnect followed by start() without stop() reopens stores cleanly.
    expect((await instance.invokeAction("disconnect")).ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("disconnected");
    await instance.start();
    expect(instance.getConnectorStore()?.isClosed()).toBe(false);

    // Bug 4: concurrent ensureBridgeReady() calls serialize waitUntilReady() + init() before start_pairing.
    const sentToWorker: string[] = [];
    const toMainConcurrent = new EventEmitter();
    const concurrentTransport: WorkerTransport = {
      postMessage(msg: unknown) {
        const typed = msg as { type?: string; requestId?: string };
        if (typed.type) {
          sentToWorker.push(typed.type);
        }
        if (typed.type === "init") {
          queueMicrotask(() =>
            toMainConcurrent.emit("message", { type: "rpc_result", requestId: typed.requestId, ok: true }),
          );
        } else if (typed.type === "start_pairing") {
          queueMicrotask(() =>
            toMainConcurrent.emit("message", {
              type: "rpc_result",
              requestId: typed.requestId,
              ok: true,
              data: { qrPayload: "https://g.co/messages/pair#c=conc" },
            }),
          );
        } else if (typed.type === "stop") {
          queueMicrotask(() =>
            toMainConcurrent.emit("message", { type: "rpc_result", requestId: typed.requestId, ok: true }),
          );
        }
      },
      onMessage(listener) {
        toMainConcurrent.on("message", listener);
        setTimeout(() => toMainConcurrent.emit("message", { type: "ready", pid: 777 }), 30);
        return () => toMainConcurrent.off("message", listener);
      },
      onExit(listener) {
        toMainConcurrent.on("exit", listener);
        return () => toMainConcurrent.off("exit", listener);
      },
      kill: () => true,
    };

    const { ctx: concCtx } = createPluginTestContext({
      autoStartWorker: true,
      createWorkerTransport: () => concurrentTransport,
    });
    const concInst = await googleMessagesIncomingPlugin.create(concCtx);
    activeCleanups.push(() => concInst.stop());
    await concInst.start();
    await Promise.all([
      concInst.invokeAction("start_pairing"),
      concInst.invokeAction("start_pairing"),
    ]);
    expect(sentToWorker).toEqual(["init", "start_pairing"]);
    expect(concInst.getSnapshot().status).toBe("connecting");
  });
});
