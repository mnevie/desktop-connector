import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  PluginLoader,
  type NormalizedIncomingEvent,
} from "@mnevie/connector-core";
import {
  assertValidConnectorSnapshot,
  createSyntheticNormalizedIncomingEvent,
  createTestPluginContext,
  runOutgoingPluginConformance,
} from "@mnevie/connector-core/testing";
import { PersonalTokenProvider } from "@mnevie/connector-kit/auth";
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
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it, vi } from "vitest";
import mnevieOutgoingPlugin, {
  MnevieOutgoingInstance,
  purgeExcludedConversationsFromSpool,
  purgeNonIncludedConversationsFromSpool,
  type MnevieOutgoingConfig,
} from "../src/index.js";

const cleanups: Array<() => Promise<void> | void> = [];
const tempDirs: string[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function createOutgoingTestContext(config: MnevieOutgoingConfig) {
  const handle = createTestPluginContext<MnevieOutgoingConfig>({
    connectorId: "mnevie",
    appVersion: "0.1.0",
    config,
  });
  cleanups.push(() => handle.cleanup());
  return handle;
}

describe("@mnevie/outgoing-mnevie plugin", () => {
  it("passes runOutgoingPluginConformance and PluginLoader verification", async () => {
    await runOutgoingPluginConformance({
      plugin: mnevieOutgoingPlugin,
      sampleAction: { actionId: "drain_now" },
    });

    const loader = new PluginLoader({
      importer: async (pkg) => {
        if (pkg === "@mnevie/outgoing-mnevie") {
          return { default: mnevieOutgoingPlugin };
        }
        throw new Error(`Unexpected import: ${pkg}`);
      },
    });
    const loaded = await loader.loadPlugin(
      {
        id: "mnevie",
        package: "@mnevie/outgoing-mnevie",
        enabled: true,
        config: {},
      },
      "outgoing",
      getPlatformInfo().kind,
    );
    expect(loaded.manifest.id).toBe("mnevie");
    expect(loaded.manifest.capabilities.perSourceInstallations).toBe(true);
    expect(loaded.manifest.capabilities.diagnostics).toBe(true);
  });

  it("coordinates ONE heartbeat, policy sync, and command poller across multiple shared-OAuth sources", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_shared_1",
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
    const bearer = ["test", "mnevie", "shared", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_shared_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    let statusPutCount = 0;
    let policyGetCount = 0;
    let commandLeaseCount = 0;
    const statusBodies: Array<Record<string, unknown>> = [];

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      personalToken: bearer,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.endsWith("/connector/installation/status") && init?.method === "PUT") {
          statusPutCount += 1;
          statusBodies.push(JSON.parse(String(init.body ?? "{}")) as Record<string, unknown>);
        } else if (url.endsWith("/connector/installation") && (!init?.method || init.method === "GET")) {
          policyGetCount += 1;
        } else if (url.endsWith("/connector/inbox:lease") && init?.method === "POST") {
          commandLeaseCount += 1;
        }
        return await server.handleRequest(new Request(input, init));
      },
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());

    await instance.registerSource({
      id: "apple-messages",
      displayName: "Apple Messages",
      kind: "imessage",
    });
    await instance.registerSource({
      id: "whatsapp",
      displayName: "WhatsApp",
      kind: "whatsapp",
    });
    await instance.start();

    expect(policyGetCount).toBe(1);

    await instance.ingest("apple-messages", [
      createSyntheticNormalizedIncomingEvent("apple-messages", {
        sourceEventId: "am-1",
        conversationExternalId: "conv-am-1",
      }),
    ]);
    await instance.ingest("whatsapp", [
      createSyntheticNormalizedIncomingEvent("whatsapp", {
        sourceEventId: "wa-1",
        conversationExternalId: "conv-wa-1",
      }),
      createSyntheticNormalizedIncomingEvent("whatsapp", {
        sourceEventId: "wa-2",
        conversationExternalId: "conv-wa-1",
      }),
    ]);

    const snapBeforeDrain = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(snapBeforeDrain.queuedEvents).toBe(3);

    // Trigger a single coordinated heartbeat and verify exactly ONE PUT is sent.
    await (instance as unknown as {
      coordinatorHeartbeatLoop: { sendHeartbeatNow(): Promise<unknown> };
      coordinatorCommandPoller: { pollOnce(): Promise<unknown> };
    }).coordinatorHeartbeatLoop.sendHeartbeatNow();
    expect(statusPutCount).toBe(1);

    await (instance as unknown as {
      coordinatorCommandPoller: { pollOnce(): Promise<unknown> };
    }).coordinatorCommandPoller.pollOnce();
    expect(commandLeaseCount).toBe(1);

    const drainRes = await instance.invokeAction("drain_now");
    expect(drainRes.ok).toBe(true);
    expect(drainRes.data).toEqual({ drained: 3, quarantined: 0 });

    const stored = server.getStoredEvents("inst_shared_1");
    expect(stored.map((e) => e.sourceEventId)).toEqual(["am-1", "wa-1", "wa-2"]);

    const snapAfterDrain = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(snapAfterDrain.queuedEvents).toBe(0);
    expect(snapAfterDrain.status).toBe("connected");
    expect(statusBodies).toHaveLength(1);

    // CommandInboxPoller config_changed broadcasts updated policy to all shared sources & purges excluded chats (T09).
    await instance.ingest("apple-messages", [
      createSyntheticNormalizedIncomingEvent("apple-messages", {
        sourceEventId: "am-excl-1",
        conversationExternalId: "conv-excl-shared",
      }),
    ]);
    await instance.ingest("whatsapp", [
      createSyntheticNormalizedIncomingEvent("whatsapp", {
        sourceEventId: "wa-excl-1",
        conversationExternalId: "conv-excl-shared",
      }),
    ]);
    expect(instance.getSnapshot().queuedEvents).toBe(2);

    server.seedInstallation({
      installationId: "inst_shared_1",
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: ["conv-excl-shared"],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.enqueueCommand("inst_shared_1", "config_changed");
    await (instance as unknown as {
      coordinatorCommandPoller: { pollOnce(): Promise<unknown> };
    }).coordinatorCommandPoller.pollOnce();
    expect(commandLeaseCount).toBe(2);
    expect(instance.getSnapshot().queuedEvents).toBe(0);
  });

  it("isolates unlink_source in shared-token mode without wiping shared OAuth or sibling sources", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-out-unlink-"));
    tempDirs.push(baseDir);
    const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
    const secretStore = createInMemorySecretStore({
      oauth_credentials_v1: JSON.stringify({
        accessToken: "shared-oauth-tok",
        refreshToken: "shared-refresh-tok",
      }),
    });

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_unlink_shared",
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
    const bearer = ["test", "mnevie", "unlink", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_unlink_shared",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const platformInfo = getPlatformInfo();
    const instance = await MnevieOutgoingInstance.create({
      connectorId: "mnevie",
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: platformInfo.kind,
      platformInfo,
      config: {
        baseUrl: "https://ingest.mnevie.test/v1",
        personalToken: bearer,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
        fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      },
      paths,
      secretStore,
      permissions: {
        getSettingsUrl: (kind) => getPermissionSettingsUrl(kind, platformInfo.kind),
        openSettings: async () => false,
      },
      notifications: createNoopNotificationAdapter(),
      updater: createNoopUpdaterAdapter(),
      openExternalUrl: async () => {},
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      onError: () => {},
    });
    cleanups.push(() => instance.stop());

    await instance.registerSource({ id: "source-a", displayName: "Source A", kind: "sms" });
    await instance.registerSource({ id: "source-b", displayName: "Source B", kind: "rcs" });
    await instance.start();

    await instance.ingest("source-a", [
      createSyntheticNormalizedIncomingEvent("source-a", { sourceEventId: "a-evt-1" }),
    ]);
    await instance.ingest("source-b", [
      createSyntheticNormalizedIncomingEvent("source-b", { sourceEventId: "b-evt-1" }),
    ]);

    const unlinkRes = await instance.invokeAction("unlink_source", { sourceId: "source-a" });
    expect(unlinkRes.ok).toBe(true);
    expect(fs.existsSync(path.join(paths.baseDir, "sources", "source-a", "connector.db"))).toBe(
      false,
    );
    expect(fs.existsSync(path.join(paths.baseDir, "sources", "source-b", "connector.db"))).toBe(
      true,
    );
    expect(await secretStore.hasSecret("oauth_credentials_v1")).toBe(true);

    const drainRes = await instance.invokeAction("drain_now");
    expect(drainRes.ok).toBe(true);
    expect(drainRes.data).toEqual({ drained: 1, quarantined: 0 });
    expect(server.getStoredEvents("inst_unlink_shared").map((e) => e.sourceEventId)).toEqual([
      "b-evt-1",
    ]);
  });

  it("enforces D15 zero-readBytes for unopted chats, T09 exclusion purge, and signed-out spooling then drain", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_d15_t09",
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
    const bearer = ["test", "mnevie", "d15", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_d15_t09",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const pngBytes = Buffer.concat([
      Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
      Buffer.from("opted-media", "utf8"),
    ]);
    let dynamicProvider!: PersonalTokenProvider;
    const nonOptReadSpy = vi.fn(async () => new Uint8Array(pngBytes));
    const optedReadSpy = vi.fn(async () => new Uint8Array(pngBytes));

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      tokenProviderFactory: ({ secretStore }) => {
        dynamicProvider = new PersonalTokenProvider({
          secretStore,
          requireMneviePrefix: false,
        });
        return dynamicProvider;
      },
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
          return new Response(
            JSON.stringify({
              mediaRef: "med_e2e_1",
              uploadUrl: "https://storage.googleapis.test/upload/med_e2e_1",
              expiresAt: new Date(Date.now() + 60_000).toISOString(),
              headers: { "Content-Type": "image/png" },
              maxBytes: 25 * 1024 * 1024,
            }),
            { status: 201, headers: { "Content-Type": "application/json" } },
          );
        }
        if (url.startsWith("https://storage.googleapis.test/upload/")) {
          return new Response("", { status: 200 });
        }
        return await server.handleRequest(new Request(input, init));
      },
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.registerSource({ id: "sms-src", displayName: "SMS", kind: "sms" });
    await instance.start();

    // Signed out initially -> must spool without calling readBytes()!
    expect(instance.getSnapshot().status).toBe("disconnected");
    expect(instance.getSnapshot().statusLabel).toBe("Sign in required");

    const signedOutMediaEvt: NormalizedIncomingEvent = {
      sourceId: "sms-src",
      receivedAtIso: "2026-12-01T12:00:00.000Z",
      event: {
        sourceEventId: "evt-while-signed-out",
        kind: "message.created",
        occurredAt: "2026-12-01T12:00:00.000Z",
        mode: "live",
        conversation: { externalId: "chat-opted", type: "direct" },
        direction: "inbound",
        sender: {
          externalId: "+15550000101",
          identifiers: [{ type: "phone_e164", value: "+15550000101" }],
        },
        message: {
          transport: "sms",
          contentType: "image",
          text: "Queued while signed out",
          attachments: [
            { kind: "image", uploaded: false, mimeType: "image/png", sizeBytes: pngBytes.byteLength },
          ],
        },
      },
      attachments: [
        {
          attachmentId: "att-so",
          mimeType: "image/png",
          sizeBytes: pngBytes.byteLength,
          readBytes: optedReadSpy,
        },
      ],
    };

    const toPurgeEvt = createSyntheticNormalizedIncomingEvent("sms-src", {
      sourceEventId: "evt-to-purge",
      conversationExternalId: "chat-to-exclude",
      text: "Should be purged by T09",
    });

    await instance.ingest("sms-src", [signedOutMediaEvt, toPurgeEvt]);
    expect(optedReadSpy).not.toHaveBeenCalled();
    expect(instance.getSnapshot().queuedEvents).toBe(2);

    // T09 exclusion event purges spooled message for chat-to-exclude immediately.
    await instance.ingest("sms-src", [
      {
        sourceId: "sms-src",
        receivedAtIso: "2026-12-01T12:01:00.000Z",
        event: {
          sourceEventId: "evt-exclude-conv",
          kind: "conversation.upserted",
          occurredAt: "2026-12-01T12:01:00.000Z",
          mode: "live",
          conversation: { externalId: "chat-to-exclude", type: "direct", title: "Excluded" },
          excluded: true,
        },
      },
    ]);
    expect(instance.getSnapshot().queuedEvents).toBe(2);

    // Sign in -> policy syncs -> queued events drain -> new opted/unopted attachments respect D15.
    await dynamicProvider.setToken(bearer);
    const signInRes = await instance.invokeAction("sign_in");
    expect(signInRes.ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("connected");

    await instance.ingest("sms-src", [
      {
        sourceId: "sms-src",
        receivedAtIso: "2026-12-01T12:02:00.000Z",
        event: {
          sourceEventId: "evt-nonopt-img",
          kind: "message.created",
          occurredAt: "2026-12-01T12:02:00.000Z",
          mode: "live",
          conversation: { externalId: "chat-nonopt", type: "direct" },
          direction: "inbound",
          sender: {
            externalId: "+15550000102",
            identifiers: [{ type: "phone_e164", value: "+15550000102" }],
          },
          message: {
            transport: "sms",
            contentType: "image",
            attachments: [
              { kind: "image", uploaded: false, mimeType: "image/png", sizeBytes: pngBytes.byteLength },
            ],
          },
        },
        attachments: [
          {
            attachmentId: "att-no",
            mimeType: "image/png",
            sizeBytes: pngBytes.byteLength,
            readBytes: nonOptReadSpy,
          },
        ],
      },
      {
        sourceId: "sms-src",
        receivedAtIso: "2026-12-01T12:02:01.000Z",
        event: {
          sourceEventId: "evt-opted-img",
          kind: "message.created",
          occurredAt: "2026-12-01T12:02:01.000Z",
          mode: "live",
          conversation: { externalId: "chat-opted", type: "direct" },
          direction: "inbound",
          sender: {
            externalId: "+15550000101",
            identifiers: [{ type: "phone_e164", value: "+15550000101" }],
          },
          message: {
            transport: "sms",
            contentType: "image",
            attachments: [
              { kind: "image", uploaded: false, mimeType: "image/png", sizeBytes: pngBytes.byteLength },
            ],
          },
        },
        attachments: [
          {
            attachmentId: "att-yes",
            mimeType: "image/png",
            sizeBytes: pngBytes.byteLength,
            readBytes: optedReadSpy,
          },
        ],
      },
    ]);

    expect(nonOptReadSpy).not.toHaveBeenCalled();
    expect(optedReadSpy).toHaveBeenCalledTimes(1);

    await instance.invokeAction("drain_now");
    const stored = server.getStoredEvents("inst_d15_t09");
    expect(stored.some((e) => e.sourceEventId === "evt-to-purge")).toBe(false);
    expect(stored.some((e) => e.sourceEventId === "evt-exclude-conv")).toBe(true);
    expect(stored.some((e) => e.sourceEventId === "evt-while-signed-out")).toBe(true);

    const nonOptStored = stored.find((e) => e.sourceEventId === "evt-nonopt-img")?.event;
    expect(
      nonOptStored?.kind === "message.created" && nonOptStored.message.attachments?.[0]?.uploaded,
    ).toBe(false);

    const optedStored = stored.find((e) => e.sourceEventId === "evt-opted-img")?.event;
    expect(
      optedStored?.kind === "message.created" && optedStored.message.attachments?.[0],
    ).toMatchObject({
      uploaded: true,
      mediaRef: "med_e2e_1",
    });
  });

  it("handles stale_generation takeover, 426 update_required, sign_out, set_endpoint, and exportDiagnostics", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_lifecycle",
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
    const bearer = ["test", "mnevie", "life", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_lifecycle",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const wipedEvents: Array<{ reason: string; takeover: boolean }> = [];
    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      personalToken: bearer,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      onWiped: (p) => {
        wipedEvents.push(p);
      },
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.registerSource({ id: "src-1", displayName: "Source 1", kind: "sms" });
    await instance.start();

    // Update endpoint config
    const epRes = await instance.invokeAction("set_endpoint", {
      baseUrl: "https://ingest.mnevie.test/v1",
      authBaseUrl: "https://auth.mnevie.test",
    });
    expect(epRes.ok).toBe(true);

    // Diagnostics snapshot validates strictly
    const diag = await instance.exportDiagnostics();
    SanitizedDiagnosticsSnapshotSchema.parse(diag);
    expect(diag.installationId).toBe("inst_lifecycle");

    // Advance generation -> stale_generation wipes with takeover_displaced, then takeover recovers.
    server.advanceGeneration("inst_lifecycle");
    await instance.invokeAction("refresh_policy");
    expect(wipedEvents).toEqual([expect.objectContaining({ reason: "stale_generation", takeover: true })]);
    expect(instance.getSnapshot().status).toBe("takeover_displaced");

    // Seed generation-2 token for takeover recovery.
    server.seedToken({
      token: bearer,
      installationId: "inst_lifecycle",
      generation: 2,
      scopes: [...INGESTION_SCOPES],
    });
    const takeoverRes = await instance.invokeAction("takeover");
    expect(takeoverRes.ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("connected");

    // 426 update_required pauses ingestion without wiping.
    server.setMinClientVersion("inst_lifecycle", "9.9.9");
    await instance.invokeAction("refresh_policy");
    expect(instance.getSnapshot().status).toBe("update_required");

    const signOutRes = await instance.invokeAction("sign_out");
    expect(signOutRes.ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("disconnected");
  });

  it("supports independent per-source sourceTokens runtimes", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_src_a",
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
    server.seedInstallation({
      installationId: "inst_src_b",
      provider: "whatsapp",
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
    const tokA = ["test", "tok", "a", "01"].join("_");
    const tokB = ["test", "tok", "b", "01"].join("_");
    server.seedToken({ token: tokA, installationId: "inst_src_a", generation: 1, scopes: [...INGESTION_SCOPES] });
    server.seedToken({ token: tokB, installationId: "inst_src_b", generation: 1, scopes: [...INGESTION_SCOPES] });

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      sourceTokens: {
        "src-a": tokA,
        "src-b": tokB,
      },
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.registerSource({ id: "src-a", displayName: "Src A", kind: "sms" });
    await instance.registerSource({ id: "src-b", displayName: "Src B", kind: "whatsapp" });
    await instance.start();

    await instance.ingest("src-a", [
      createSyntheticNormalizedIncomingEvent("src-a", { sourceEventId: "evt-a-1" }),
    ]);
    await instance.ingest("src-b", [
      createSyntheticNormalizedIncomingEvent("src-b", { sourceEventId: "evt-b-1" }),
    ]);

    const drainRes = await instance.invokeAction("drain_now");
    expect(drainRes.ok).toBe(true);
    expect(drainRes.data).toEqual({ drained: 2, quarantined: 0 });
    expect(server.getStoredEvents("inst_src_a").map((e) => e.sourceEventId)).toEqual(["evt-a-1"]);
    expect(server.getStoredEvents("inst_src_b").map((e) => e.sourceEventId)).toEqual(["evt-b-1"]);
  });

  it("handles registerSource() after start(), duplicate registerSource(), auto-register on ingest(), unlink drop, and clean stop()", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_reg_edge",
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
    const bearer = ["test", "mnevie", "reg", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_reg_edge",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      personalToken: bearer,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.start();

    // Register source AFTER start()
    await instance.registerSource({ id: "late-src", displayName: "Late Initial", kind: "sms" });
    await instance.ingest("late-src", [
      createSyntheticNormalizedIncomingEvent("late-src", { sourceEventId: "late-evt-1" }),
    ]);

    // Duplicate registerSource() updates displayName without losing spooled events
    await instance.registerSource({ id: "late-src", displayName: "Late Renamed", kind: "sms" });
    expect(instance.getSnapshot().queuedEvents).toBe(1);
    const sourcesTable = instance
      .getSnapshot()
      .uiView.sections.find((s) => s.id === "sources")
      ?.blocks.find((b) => b.type === "table");
    expect(sourcesTable?.type === "table" && sourcesTable.rows[0]?.[0]).toBe("Late Renamed");

    // ingest() for unregistered source auto-registers and drains
    await instance.ingest("unregistered-src", [
      createSyntheticNormalizedIncomingEvent("unregistered-src", { sourceEventId: "unreg-evt-1" }),
    ]);
    expect(instance.getSnapshot().queuedEvents).toBe(2);

    const drainRes = await instance.invokeAction("drain_now");
    expect(drainRes.ok).toBe(true);
    expect(drainRes.data).toEqual({ drained: 2, quarantined: 0 });

    // Unlink source -> subsequent ingest() is ignored
    const unlinkRes = await instance.invokeAction("unlink_source", { sourceId: "unregistered-src" });
    expect(unlinkRes.ok).toBe(true);
    await instance.ingest("unregistered-src", [
      createSyntheticNormalizedIncomingEvent("unregistered-src", { sourceEventId: "after-unlink-1" }),
    ]);
    expect(instance.getSnapshot().queuedEvents).toBe(0);

    // stop() closes all stores cleanly and is idempotent
    await instance.stop();
    await instance.stop();
    const internal = instance as unknown as {
      coordinatorStore: { isClosed(): boolean };
      sources: Map<string, { store: { isClosed(): boolean } }>;
    };
    expect(internal.coordinatorStore.isClosed()).toBe(true);
    for (const entry of internal.sources.values()) {
      expect(entry.store.isClosed()).toBe(true);
    }
    const postStopAction = await instance.invokeAction("drain_now");
    expect(postStopAction.ok).toBe(false);
    expect(postStopAction.errorCode).toBe("connector_stopped");
  });

  it("wipes shared OAuth credentials and all shared sources on tenant_deleted", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_tenant_del",
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: true,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "mnevie", "tdel", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_tenant_del",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    let dynamicProvider!: PersonalTokenProvider;
    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      tokenProviderFactory: ({ secretStore }) => {
        dynamicProvider = new PersonalTokenProvider({
          secretStore,
          requireMneviePrefix: false,
        });
        return dynamicProvider;
      },
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await dynamicProvider.setToken(bearer);
    await instance.registerSource({ id: "s1", displayName: "S1", kind: "sms" });
    await instance.registerSource({ id: "s2", displayName: "S2", kind: "rcs" });
    await instance.start();

    expect(await dynamicProvider.getStatus()).toBe("signed_out");
    expect(await context.secretStore.hasSecret("personal_token_v1")).toBe(false);
    expect(instance.getSnapshot().status).toBe("disconnected");
  });

  it("spool-purge helpers scrub excluded conversations idempotently and support opt-in allowlists", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-spool-purge-"));
    tempDirs.push(dir);
    const { EncryptedConnectorStore } = await import("@mnevie/connector-kit/storage");
    const store = await EncryptedConnectorStore.open({
      dbPath: path.join(dir, "connector.db"),
      secretStore: createInMemorySecretStore(),
    });
    cleanups.push(() => {
      if (!store.isClosed()) store.close();
    });

    store.enqueueSpoolEvent({
      sourceEventId: "conv-excl-up",
      kind: "conversation.upserted",
      payloadJson: JSON.stringify({
        sourceEventId: "conv-excl-up",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T10:00:00.000Z",
        mode: "live",
        conversation: { externalId: "chat-excl", type: "group", title: "Private" },
        members: [{ externalId: "+15550000100" }],
        rosterComplete: true,
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg-excl",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg-excl",
        kind: "message.created",
        conversation: { externalId: "chat-excl", type: "group" },
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg-keep",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg-keep",
        kind: "message.created",
        conversation: { externalId: "chat-keep", type: "direct" },
      }),
    });

    const firstPurge = purgeExcludedConversationsFromSpool(store, ["chat-excl"]);
    expect(firstPurge).toEqual({ deletedEvents: 1, scrubbedConversations: 1 });

    // Second run is a clean idempotent no-op for already-scrubbed conversation.upserted.
    const secondPurge = purgeExcludedConversationsFromSpool(store, ["chat-excl"]);
    expect(secondPurge).toEqual({ deletedEvents: 0, scrubbedConversations: 0 });

    const remaining = store.peekHeadSpoolEvents(10);
    expect(remaining.map((r) => r.sourceEventId)).toEqual(["msg-keep", "conv-excl-up"]);
    const scrubbedPayload = JSON.parse(remaining[1]!.payloadJson) as Record<string, unknown>;
    expect(scrubbedPayload["excluded"]).toBe(true);
    expect("members" in scrubbedPayload).toBe(false);
    expect("rosterComplete" in scrubbedPayload).toBe(false);

    const optInPurge = purgeNonIncludedConversationsFromSpool(store, ["chat-keep"]);
    expect(optInPurge).toEqual({ deletedEvents: 0, scrubbedConversations: 0 });

    const purgeAllExceptNone = purgeNonIncludedConversationsFromSpool(store, []);
    expect(purgeAllExceptNone).toEqual({ deletedEvents: 1, scrubbedConversations: 0 });

    store.close();
    expect(purgeExcludedConversationsFromSpool(store, ["chat-keep"])).toEqual({
      deletedEvents: 0,
      scrubbedConversations: 0,
    });
  });

  it("B1 & #6: rebuilds shared drainers on sign_out and rejects sign_in without personalToken when signed out", async () => {
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_b1_repro",
      provider: "sms",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "9.9.9",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "mnevie", "b1", "01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_b1_repro",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
      personalToken: bearer,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.registerSource({ id: "src-b1", displayName: "Src B1", kind: "sms" });
    await instance.start();

    expect(instance.getSnapshot().status).toBe("update_required");

    await instance.ingest("src-b1", [
      createSyntheticNormalizedIncomingEvent("src-b1", { sourceEventId: "evt-after-426" }),
    ]);

    const signOutRes = await instance.invokeAction("sign_out");
    expect(signOutRes.ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("disconnected");

    // #6: sign_in without a token while signed out on PersonalTokenProvider must fail cleanly.
    const emptySignInRes = await instance.invokeAction("sign_in");
    expect(emptySignInRes.ok).toBe(false);
    expect(emptySignInRes.errorCode).toBe("personal_token_required");
    expect(instance.getSnapshot().status).toBe("disconnected");

    // Server lowers minClientVersion -> sign_in with personalToken -> drainer uses fresh updateGate & drains.
    server.setMinClientVersion("inst_b1_repro", "0.1.0");
    const signInRes = await instance.invokeAction("sign_in", { personalToken: bearer });
    expect(signInRes.ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("connected");

    const drainRes = await instance.invokeAction("drain_now");
    expect(drainRes.ok).toBe(true);
    expect(drainRes.data).toEqual({ drained: 1, quarantined: 0 });
    expect(server.getStoredEvents("inst_b1_repro").map((e) => e.sourceEventId)).toEqual([
      "evt-after-426",
    ]);
  });

  it("B2 & B3: coalesces concurrent registerSource/ingest calls and closes in-flight stores on stop()", async () => {
    const { EncryptedConnectorStore } = await import("@mnevie/connector-kit/storage");
    const realOpen = EncryptedConnectorStore.open.bind(EncryptedConnectorStore);
    const openedStores: Array<{ dbPath: string; store: Awaited<ReturnType<typeof realOpen>> }> = [];

    let gateLateSourceOpen!: () => void;
    const lateSourceOpenPromise = new Promise<void>((resolve) => {
      gateLateSourceOpen = resolve;
    });
    let lateSourceOpenedResolve!: () => void;
    const lateSourceEnteredOpen = new Promise<void>((resolve) => {
      lateSourceOpenedResolve = resolve;
    });

    const openSpy = vi
      .spyOn(EncryptedConnectorStore, "open")
      .mockImplementation(async (opts) => {
        if (opts.dbPath.includes("race-src")) {
          await new Promise((r) => setTimeout(r, 25));
        }
        if (opts.dbPath.includes("late-abort-src")) {
          lateSourceOpenedResolve();
          await lateSourceOpenPromise;
        }
        const store = await realOpen(opts);
        openedStores.push({ dbPath: opts.dbPath, store });
        return store;
      });
    cleanups.push(() => openSpy.mockRestore());

    const { context } = createOutgoingTestContext({
      baseUrl: "https://ingest.mnevie.test/v1",
    });

    const instance = await MnevieOutgoingInstance.create(context);
    cleanups.push(() => instance.stop());
    await instance.start();

    // B2: Concurrent ingest() + registerSource() for the same sourceId opens only ONE store.
    await Promise.all([
      instance.ingest("race-src", [
        createSyntheticNormalizedIncomingEvent("race-src", { sourceEventId: "race-evt-1" }),
      ]),
      instance.ingest("race-src", [
        createSyntheticNormalizedIncomingEvent("race-src", { sourceEventId: "race-evt-2" }),
      ]),
      instance.registerSource({ id: "race-src", displayName: "Race Src", kind: "sms" }),
    ]);

    const raceStores = openedStores.filter((s) => s.dbPath.includes("race-src"));
    expect(raceStores).toHaveLength(1);
    expect(instance.getSnapshot().queuedEvents).toBe(2);

    // B3: stop() called while registerSource() is awaiting open() must wait and close the newly opened store.
    const lateRegPromise = instance.registerSource({
      id: "late-abort-src",
      displayName: "Late Abort",
      kind: "sms",
    });
    await lateSourceEnteredOpen;

    const stopPromise = instance.stop();
    gateLateSourceOpen();
    await Promise.all([lateRegPromise, stopPromise]);

    const lateStores = openedStores.filter((s) => s.dbPath.includes("late-abort-src"));
    expect(lateStores).toHaveLength(1);
    for (const { store } of openedStores) {
      expect(store.isClosed()).toBe(true);
    }
    const internal = instance as unknown as { sources: Map<string, unknown> };
    expect(internal.sources.has("late-abort-src")).toBe(false);
  });

  it("B4: scrubs excluded conversation.upserted tombstones and persists local exclusions when cachedPolicy is null", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-out-b4-"));
    tempDirs.push(baseDir);
    const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
    const secretStore = createInMemorySecretStore();
    const platformInfo = getPlatformInfo();

    const makeCtx = () => ({
      connectorId: "mnevie",
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: platformInfo.kind,
      platformInfo,
      config: { baseUrl: "https://ingest.mnevie.test/v1" },
      paths,
      secretStore,
      permissions: {
        getSettingsUrl: (kind: "full_disk_access" | "contacts" | "notifications" | "startup_apps") =>
          getPermissionSettingsUrl(kind, platformInfo.kind),
        openSettings: async () => false,
      },
      notifications: createNoopNotificationAdapter(),
      updater: createNoopUpdaterAdapter(),
      openExternalUrl: async () => {},
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      onError: () => {},
    });

    const instance1 = await MnevieOutgoingInstance.create(makeCtx());
    cleanups.push(() => instance1.stop());
    await instance1.registerSource({ id: "sms-b4", displayName: "SMS B4", kind: "sms" });
    await instance1.start();

    await instance1.ingest("sms-b4", [
      {
        sourceId: "sms-b4",
        receivedAtIso: "2026-12-01T12:00:00.000Z",
        event: {
          sourceEventId: "conv-secret-1",
          kind: "conversation.upserted",
          occurredAt: "2026-12-01T12:00:00.000Z",
          mode: "live",
          conversation: { externalId: "chat-secret", type: "group", title: "Secret" },
          excluded: true,
          members: [
            {
              externalId: "+15550000111",
              displayName: "Alice",
              identifiers: [{ type: "phone_e164", value: "+15550000111" }],
            },
          ],
          rosterComplete: true,
        },
      },
      createSyntheticNormalizedIncomingEvent("sms-b4", {
        sourceEventId: "msg-after-excl-1",
        conversationExternalId: "chat-secret",
        text: "Must not spool",
      }),
    ]);

    const entry1 = (
      instance1 as unknown as {
        sources: Map<
          string,
          { store: { peekHeadSpoolEvents(limit?: number): Array<{ payloadJson: string }> } }
        >;
      }
    ).sources.get("sms-b4")!;
    const rows1 = entry1.store.peekHeadSpoolEvents(10);
    expect(rows1).toHaveLength(1);
    const parsedTombstone = JSON.parse(rows1[0]!.payloadJson) as Record<string, unknown>;
    expect(parsedTombstone["excluded"]).toBe(true);
    expect("members" in parsedTombstone).toBe(false);
    expect("rosterComplete" in parsedTombstone).toBe(false);

    await instance1.stop();

    // Restart while still signed out (cachedPolicy === null): persisted locallyExcludedIds still blocks messages.
    const instance2 = await MnevieOutgoingInstance.create(makeCtx());
    cleanups.push(() => instance2.stop());
    await instance2.registerSource({ id: "sms-b4", displayName: "SMS B4", kind: "sms" });
    await instance2.start();
    await instance2.ingest("sms-b4", [
      createSyntheticNormalizedIncomingEvent("sms-b4", {
        sourceEventId: "msg-after-restart-excl",
        conversationExternalId: "chat-secret",
        text: "Still excluded across restart",
      }),
    ]);
    expect(instance2.getSnapshot().queuedEvents).toBe(1);
  });

  it("B5: purges >32,766 spooled events via chunked SQLite deletions without SQLITE_ERROR", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-spool-huge-"));
    tempDirs.push(dir);
    const { EncryptedConnectorStore } = await import("@mnevie/connector-kit/storage");
    const { purgeExcludedConversationsFromSpool } = await import("../src/spool-purge.js");
    const store = await EncryptedConnectorStore.open({
      dbPath: path.join(dir, "connector.db"),
      secretStore: createInMemorySecretStore(),
    });
    cleanups.push(() => {
      if (!store.isClosed()) store.close();
    });

    const dbInternals = store as unknown as {
      db: { exec(sql: string): void; transaction(fn: () => void): () => void };
    };
    dbInternals.db.exec("PRAGMA synchronous = OFF;");
    const seedAll = dbInternals.db.transaction(() => {
      for (let i = 0; i < 35_000; i += 1) {
        store.enqueueSpoolEvent({
          sourceEventId: `huge-msg-${i}`,
          kind: "message.created",
          payloadJson: JSON.stringify({
            sourceEventId: `huge-msg-${i}`,
            kind: "message.created",
            conversation: { externalId: "chat-huge", type: "direct" },
          }),
        });
      }
      store.enqueueSpoolEvent({
        sourceEventId: "keep-msg-1",
        kind: "message.created",
        payloadJson: JSON.stringify({
          sourceEventId: "keep-msg-1",
          kind: "message.created",
          conversation: { externalId: "chat-keep", type: "direct" },
        }),
      });
    });
    seedAll();

    const result = purgeExcludedConversationsFromSpool(store, ["chat-huge"]);
    expect(result).toEqual({ deletedEvents: 35_000, scrubbedConversations: 0 });
    expect(store.peekHeadSpoolEvents(10).map((r) => r.sourceEventId)).toEqual(["keep-msg-1"]);
  });
});
