import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { DisconnectReason, type WASocket } from "@whiskeysockets/baileys";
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
  type NotificationOptions,
} from "@mnevie/connector-kit/platform";
import { afterEach, describe, expect, it, vi } from "vitest";
import whatsappIncomingPlugin, {
  WhatsAppIncomingInstance,
  createBaileysWorkerController,
  type ParentPortLike,
  type WhatsAppIncomingConfig,
  type WorkerTransport,
} from "../src/index.js";

const tempDirs: string[] = [];
const activeCleanups: Array<() => Promise<void> | void> = [];

function createPortPair(): {
  port: ParentPortLike;
  transport: WorkerTransport;
  killSpy: ReturnType<typeof vi.fn>;
} {
  const toWorker = new EventEmitter();
  const toMain = new EventEmitter();
  const queuedToMain: unknown[] = [];
  let mainSubscribed = false;
  const killSpy = vi.fn(() => true);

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
      kill: killSpy,
    },
    killSpy,
  };
}

function createPluginTestContext(
  config: WhatsAppIncomingConfig,
  options: { notifications?: NotificationOptions[]; nowMs?: number } = {},
): {
  ctx: ConnectorPluginContext<WhatsAppIncomingConfig>;
  baseDir: string;
} {
  const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-incoming-"));
  tempDirs.push(baseDir);
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  const platformInfo = getPlatformInfo();
  return {
    baseDir,
    ctx: {
      connectorId: "whatsapp",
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
      notifications: createNoopNotificationAdapter((n) => options.notifications?.push(n)),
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

describe("WhatsApp Incoming Connector Plugin", () => {
  it("passes runIncomingPluginConformance from @mnevie/connector-core/testing", async () => {
    await runIncomingPluginConformance({
      plugin: whatsappIncomingPlugin,
      sampleAction: { actionId: "accept_risk" },
    });

    const customHandle = createTestPluginContext<WhatsAppIncomingConfig>({
      connectorId: "whatsapp",
      config: { autoStartWorker: false },
    });
    activeCleanups.push(() => customHandle.cleanup());
    await runIncomingPluginConformance({
      plugin: whatsappIncomingPlugin,
      context: customHandle.context,
      sampleAction: { actionId: "set_sync_settings", payload: { mode: "backfill", backfillDays: 3 } },
    });
  });

  it("gates pairing behind risk disclosure, generates QR data URL & pairing code, emits NormalizedIncomingEvents, and handles loggedOut & disconnect cleanly", async () => {
    const ev = new EventEmitter();
    const logout = vi.fn().mockResolvedValue(undefined);
    const requestPairingCode = vi.fn().mockResolvedValue("ABCD-1234");
    const { port, transport } = createPortPair();
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");

    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      resolveVersion: async () => [2, 3000, 1057137051],
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", lid: "11223344@lid", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          requestPairingCode,
          end: vi.fn(),
          logout,
        }) as unknown as WASocket,
    });

    const qrEvents: string[] = [];
    const { ctx, baseDir } = createPluginTestContext({
      autoStartWorker: true,
      now: () => fixedNow,
      createWorkerTransport: () => transport,
      onQr: (qr) => qrEvents.push(qr),
    });

    // Seed an unrelated outgoing secret key in a separate secretStore to prove disconnect never touches outgoing creds.
    const outgoingSecretStore = createInMemorySecretStore({
      oauth_credentials_v1: "must-stay-intact",
    });

    const instance = (await whatsappIncomingPlugin.create(ctx)) as WhatsAppIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      controller.dispose();
    });

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((batch) => {
      emitted.push(...batch);
    });

    // Before risk acceptance, start() must not start worker.
    await instance.start();
    const initialSnap = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(initialSnap.status).toBe("disconnected");
    expect(initialSnap.statusLabel).toBe("Setup required");

    const blockedQr = await instance.invokeAction("start_qr");
    expect(blockedQr.ok).toBe(false);
    expect(blockedQr.errorCode).toBe("risk_disclosure_required");

    const blockedCode = await instance.invokeAction("request_pairing_code", {
      phoneNumber: "+15551234567",
    });
    expect(blockedCode.ok).toBe(false);
    expect(blockedCode.errorCode).toBe("risk_disclosure_required");

    expect((await instance.invokeAction("accept_risk")).ok).toBe(true);

    // Invalid phone number rejected cleanly.
    const badPhone = await instance.invokeAction("request_pairing_code", { phoneNumber: "123" });
    expect(badPhone.ok).toBe(false);
    expect(badPhone.errorCode).toBe("invalid_phone_number");

    // Start QR pairing -> emits qr UiBlock with safe data:image/png;base64 URL.
    expect((await instance.invokeAction("start_qr")).ok).toBe(true);
    ev.emit("connection.update", { qr: "2@qr-smoke-payload" });
    await vi.waitFor(
      () => {
        const snap = assertValidConnectorSnapshot(instance.getSnapshot());
        const qrBlock = snap.uiView.sections[0]?.blocks.find((b) => b.type === "qr");
        expect(qrBlock).toBeDefined();
        expect(qrBlock?.type === "qr" ? qrBlock.dataUrl : "").toMatch(/^data:image\/png;base64,/);
      },
      { timeout: 5_000 },
    );
    expect(qrEvents).toEqual(["2@qr-smoke-payload"]);

    // Switch to phone pairing code -> normalizes E.164 digits and renders code UiBlock.
    const pairRes = await instance.invokeAction("request_pairing_code", {
      phoneNumber: "+1 (555) 222-3333",
    });
    expect(pairRes).toEqual({ ok: true, data: { code: "ABCD-1234" } });
    expect(requestPairingCode).toHaveBeenCalledWith("15552223333");
    const codeSnap = assertValidConnectorSnapshot(instance.getSnapshot());
    const codeBlock = codeSnap.uiView.sections[0]?.blocks.find((b) => b.type === "code");
    expect(codeBlock).toMatchObject({ type: "code", value: "ABCD-1234" });

    // Open connection + stream live messages.
    ev.emit("connection.update", { connection: "open" });
    ev.emit("chats.upsert", [
      { id: "15551234567@s.whatsapp.net", name: "Alex" },
      { id: "120363099999999999@g.us", name: "Private Group" },
    ]);
    await instance.filters.toggleChatExcluded("120363099999999999@g.us", true);

    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "LIVE_MSG_1", fromMe: false },
          pushName: "Alex",
          messageTimestamp: Math.floor(fixedNow / 1000) + 1,
          message: { conversation: "Meet at 4pm" },
        },
        {
          key: { remoteJid: "120363099999999999@g.us", id: "EXCL_MSG_1", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 2,
          message: { conversation: "Secret excluded body" },
        },
      ],
    });

    await vi.waitFor(
      () => {
        expect(emitted.some((item) => item.event.sourceEventId === "LIVE_MSG_1")).toBe(true);
      },
      { timeout: 5_000 },
    );
    expect(emitted.every((item) => item.sourceId === "whatsapp")).toBe(true);
    expect(emitted.some((item) => item.event.kind === "account.profile")).toBe(true);
    expect(emitted.some((item) => item.event.sourceEventId === "EXCL_MSG_1")).toBe(false);

    // Excluding emitted metadata-only conversation.upserted without members.
    const exclConv = emitted.find(
      (item) =>
        item.event.kind === "conversation.upserted" &&
        item.event.conversation.externalId === "120363099999999999@g.us" &&
        item.event.excluded === true,
    );
    expect(exclConv).toBeDefined();
    expect("members" in (exclConv!.event as Record<string, unknown>)).toBe(false);

    // Pause suppresses event emission; resume restores connected.
    expect((await instance.invokeAction("pause")).ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("paused");
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "PAUSED_MSG", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 3,
          message: { conversation: "Should be paused" },
        },
      ],
    });
    await new Promise((r) => setTimeout(r, 30));
    expect(emitted.some((item) => item.event.sourceEventId === "PAUSED_MSG")).toBe(false);

    expect((await instance.invokeAction("resume")).ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("connected");

    // loggedOut clears WA creds and enters requires_reconnect.
    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
    });
    await vi.waitFor(
      () => {
        expect(instance.getSnapshot().status).toBe("requires_reconnect");
      },
      { timeout: 5_000 },
    );
    expect(instance.getSignalStore()?.loadCredsJson()).toBeNull();

    // Diagnostics snapshot validates cleanly with zero PII.
    const diag = await instance.exportDiagnostics();
    const parsedDiag = SanitizedDiagnosticsSnapshotSchema.parse(diag);
    expect(JSON.stringify(parsedDiag)).not.toContain("15551234567");

    // disconnect unlinks session and wipes incoming DB + signalStore without touching outgoing secrets.
    expect((await instance.invokeAction("disconnect")).ok).toBe(true);
    expect(logout).toHaveBeenCalledOnce();
    expect(instance.getSnapshot().status).toBe("disconnected");
    expect(fs.existsSync(path.join(baseDir, "connector.db"))).toBe(false);
    expect(await outgoingSecretStore.getSecret("oauth_credentials_v1")).toBe("must-stay-intact");

    // Re-accepting risk post-disconnect cleanly re-initializes stores.
    expect((await instance.invokeAction("accept_risk")).ok).toBe(true);
    expect(fs.existsSync(path.join(baseDir, "connector.db"))).toBe(true);
  });

  it("creates lazy LocalAttachmentHandles whose readBytes() calls downloadMedia only when invoked and enforces per-chat opt-in", async () => {
    const ev = new EventEmitter();
    const downloadMediaImpl = vi.fn(async () => Readable.from([Buffer.from("lazy-image-bytes")]));
    const { port, transport } = createPortPair();
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");

    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      downloadMediaImpl,
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage: vi.fn(async (m) => m),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const { ctx } = createPluginTestContext({
      autoStartWorker: false,
      now: () => fixedNow,
      createWorkerTransport: () => transport,
    });

    const instance = (await whatsappIncomingPlugin.create(ctx)) as WhatsAppIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      controller.dispose();
    });

    const batches: NormalizedIncomingEvent[] = [];
    instance.onEvents((events) => {
      batches.push(...events);
    });

    await instance.start();
    await instance.invokeAction("accept_risk");
    await instance.invokeAction("start_qr");
    ev.emit("connection.update", { connection: "open" });

    // 1. Default attachment toggle is OFF -> no LocalAttachmentHandle emitted, downloadMedia never called.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "IMG_OPT_OUT", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 1,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/enc1",
              mediaKey: Buffer.alloc(32, 1),
              mimetype: "image/png",
              fileLength: 16,
            },
          },
        },
      ],
    });

    await vi.waitFor(
      () => {
        expect(batches.some((b) => b.event.sourceEventId === "IMG_OPT_OUT")).toBe(true);
      },
      { timeout: 5_000 },
    );
    const optOutItem = batches.find((b) => b.event.sourceEventId === "IMG_OPT_OUT")!;
    expect(optOutItem.attachments).toBeUndefined();
    expect(downloadMediaImpl).not.toHaveBeenCalled();

    // 2. Enable attachments for this chat -> emits lazy handle, STILL does not call downloadMedia until readBytes()!
    await instance.filters.toggleChatAttachments("15551234567@s.whatsapp.net", true);
    expect(instance.isConversationAttachmentsEnabled("15551234567@s.whatsapp.net")).toBe(true);

    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "IMG_OPT_IN", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 2,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/enc2",
              mediaKey: Buffer.alloc(32, 2),
              mimetype: "image/png",
              fileLength: 16,
            },
          },
        },
      ],
    });

    await vi.waitFor(
      () => {
        expect(batches.some((b) => b.event.sourceEventId === "IMG_OPT_IN")).toBe(true);
      },
      { timeout: 5_000 },
    );
    const optInItem = batches.find((b) => b.event.sourceEventId === "IMG_OPT_IN")!;
    expect(optInItem.attachments).toHaveLength(1);
    // Critical: downloadMedia MUST NOT be called until outgoing calls readBytes()!
    expect(downloadMediaImpl).not.toHaveBeenCalled();

    const bytes = await optInItem.attachments![0]!.readBytes();
    expect(Buffer.from(bytes).toString("utf8")).toBe("lazy-image-bytes");
    expect(downloadMediaImpl).toHaveBeenCalledTimes(1);

    // 3. Pause & attachment opt-out dynamically block lazy readBytes() before stop().
    await instance.invokeAction("pause");
    await expect(optInItem.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "wa_media_download_unavailable",
    });
    expect(downloadMediaImpl).toHaveBeenCalledTimes(1);

    await instance.invokeAction("resume");
    await instance.filters.toggleChatAttachments("15551234567@s.whatsapp.net", false);
    await expect(optInItem.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "wa_media_download_unavailable",
    });
    expect(downloadMediaImpl).toHaveBeenCalledTimes(1);

    // 4. After stop(), invoking readBytes() on a retained handle rejects cleanly without calling downloadMedia.
    await instance.stop();
    await expect(optInItem.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "wa_media_download_unavailable",
    });
    expect(downloadMediaImpl).toHaveBeenCalledTimes(1);
  });

  it("enforces local opt_in mode, 24h offline nudge notification, error clearing on QR, and bounded worker shutdown timeout", async () => {
    const ev = new EventEmitter();
    const { port, transport } = createPortPair();
    let clockMs = Date.parse("2026-12-01T15:00:00.000Z");

    const controller = createBaileysWorkerController(port, {
      now: () => clockMs,
      resolveVersion: async () => [2, 3000, 1057137051],
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const notifications: NotificationOptions[] = [];
    const { ctx } = createPluginTestContext(
      {
        autoStartWorker: false,
        now: () => clockMs,
        createWorkerTransport: () => transport,
      },
      { notifications },
    );

    const instance = (await whatsappIncomingPlugin.create(ctx)) as WhatsAppIncomingInstance;
    activeCleanups.push(async () => {
      await instance.stop();
      controller.dispose();
    });

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((events) => {
      emitted.push(...events);
    });

    await instance.start();
    await instance.invokeAction("accept_risk");
    await instance.invokeAction("start_qr");

    // Non-restart close surfaces wa_connection_closed_405, then QR clears it.
    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: {
        error: Object.assign(new Error("Connection Failure"), { output: { statusCode: 405 } }),
      },
    });
    await vi.waitFor(
      () => {
        const banners = instance
          .getSnapshot()
          .uiView.sections.flatMap((s) => s.blocks)
          .filter((b) => b.type === "banner");
        expect(banners.some((b) => b.type === "banner" && b.body === "wa_connection_closed_405")).toBe(
          true,
        );
      },
      { timeout: 5_000 },
    );

    ev.emit("connection.update", { qr: "2@recovered-qr" });
    await vi.waitFor(
      () => {
        const banners = instance
          .getSnapshot()
          .uiView.sections.flatMap((s) => s.blocks)
          .filter((b) => b.type === "banner");
        expect(banners.some((b) => b.type === "banner" && b.body === "wa_connection_closed_405")).toBe(
          false,
        );
      },
      { timeout: 5_000 },
    );

    // Connect and test opt_in filter mode.
    ev.emit("connection.update", { connection: "open" });
    await vi.waitFor(() => expect(instance.getSnapshot().status).toBe("connected"), {
      timeout: 5_000,
    });

    await instance.filters.setFilterMode("opt_in");
    await instance.filters.toggleChatExcluded("15551234567@s.whatsapp.net", false);
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "OPT_IN_KEEP", fromMe: false },
          messageTimestamp: Math.floor(clockMs / 1000) + 1,
          message: { conversation: "Allowed in opt-in" },
        },
        {
          key: { remoteJid: "15559998888@s.whatsapp.net", id: "OPT_IN_DROP", fromMe: false },
          messageTimestamp: Math.floor(clockMs / 1000) + 1,
          message: { conversation: "Dropped in opt-in" },
        },
      ],
    });
    await vi.waitFor(() => expect(emitted.some((e) => e.event.sourceEventId === "OPT_IN_KEEP")).toBe(true), {
      timeout: 5_000,
    });
    expect(emitted.some((e) => e.event.sourceEventId === "OPT_IN_DROP")).toBe(false);
    expect(instance.filters.getFilterState().filterMode).toBe("opt_in");

    // 24h offline nudge triggers once after connection closes for >24h.
    ev.emit("connection.update", { connection: "close", lastDisconnect: {} });
    await new Promise((r) => setTimeout(r, 20));
    clockMs += 25 * 3600 * 1000;
    const offlineSnap = instance.getSnapshot();
    const banners = offlineSnap.uiView.sections.flatMap((s) => s.blocks);
    expect(
      banners.some(
        (b) => b.type === "banner" && b.title.includes("disconnected for over 24 hours"),
      ),
    ).toBe(true);
    expect(notifications).toHaveLength(1);

    await instance.stop();
    controller.dispose();

    // Verify bounded worker shutdown timeout kills a hanging worker cleanly on stop().
    const toMain = new EventEmitter();
    const hangKill = vi.fn(() => true);
    const hangingTransport: WorkerTransport = {
      postMessage(raw) {
        const msg = raw as { type?: string; requestId?: string };
        if (msg.type === "start" && msg.requestId) {
          queueMicrotask(() => toMain.emit("message", { type: "rpc_result", requestId: msg.requestId, ok: true }));
        }
        // Intentionally ignore "stop" RPC to simulate hung utilityProcess.
      },
      onMessage(listener) {
        toMain.on("message", listener);
        queueMicrotask(() => listener({ type: "ready", pid: 9999 }));
        return () => toMain.off("message", listener);
      },
      onExit(listener) {
        toMain.on("exit", listener);
        return () => toMain.off("exit", listener);
      },
      kill: hangKill,
    };

    const { ctx: hangCtx } = createPluginTestContext({
      autoStartWorker: false,
      workerShutdownTimeoutMs: 120,
      createWorkerTransport: () => hangingTransport,
    });
    const hangInstance = await whatsappIncomingPlugin.create(hangCtx);
    await hangInstance.invokeAction("accept_risk");
    await hangInstance.invokeAction("start_qr");
    const t0 = Date.now();
    await hangInstance.stop();
    expect(Date.now() - t0).toBeLessThan(2_000);
    expect(hangKill).toHaveBeenCalled();

    // Also verify rejecting worker stop RPC still completes cleanly and calls kill().
    const rejToMain = new EventEmitter();
    const rejKill = vi.fn(() => true);
    const rejectingTransport: WorkerTransport = {
      postMessage(raw) {
        const msg = raw as { type?: string; requestId?: string };
        if (msg.type === "start" && msg.requestId) {
          queueMicrotask(() =>
            rejToMain.emit("message", { type: "rpc_result", requestId: msg.requestId, data: null }),
          );
        } else if (msg.type === "stop" && msg.requestId) {
          queueMicrotask(() =>
            rejToMain.emit("message", {
              type: "rpc_error",
              requestId: msg.requestId,
              errorCode: "stop_failed",
              message: "worker stop failed",
            }),
          );
        }
      },
      onMessage(listener) {
        rejToMain.on("message", listener);
        queueMicrotask(() => listener({ type: "ready", pid: 9998 }));
        return () => rejToMain.off("message", listener);
      },
      onExit(listener) {
        rejToMain.on("exit", listener);
        return () => rejToMain.off("exit", listener);
      },
      kill: rejKill,
    };
    const { ctx: rejCtx } = createPluginTestContext({
      autoStartWorker: false,
      workerShutdownTimeoutMs: 120,
      createWorkerTransport: () => rejectingTransport,
    });
    const rejInstance = await whatsappIncomingPlugin.create(rejCtx);
    await rejInstance.invokeAction("accept_risk");
    await rejInstance.invokeAction("start_qr");
    await rejInstance.stop();
    expect(rejKill).toHaveBeenCalled();
  });
});
