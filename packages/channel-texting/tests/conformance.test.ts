import crypto from "node:crypto";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createConnectorIngestionClient } from "@mnevie/connector-kit";
import {
  MediaUploadError,
  normalizeMediaMimeType,
  uploadAttachmentMedia,
} from "@mnevie/connector-kit/media";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPlatformInfo,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore, EncryptedDatabaseError } from "@mnevie/connector-kit/storage";
import {
  InMemoryIngestionMockServer,
  runConnectorKitConformance,
} from "@mnevie/connector-kit/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import {
  TEXTING_CONNECTOR_VERSION,
  startTextingConnectorService,
} from "../src/runtime/texting-connector-service.js";
import { TextingSpoolStore } from "../src/store/texting-spool-store.js";
import { unixMsToCocoaNanoseconds } from "../src/reader/chat-db-reader.js";
import {
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function createTestAdapters(
  baseDir: string,
  secretStore = createInMemorySecretStore(),
): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore,
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter(),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

function makeContactsAdapter(
  status: "authorized" | "denied",
  contacts: Array<{ externalId: string; displayName: string; phones: string[] }> = [],
): ContactsLookupPort {
  return {
    getAuthorizationStatus: async () => status,
    requestAccess: async () => status,
    loadContacts: async () => ({ status, contacts }),
    getSettingsUrl: () => null,
  };
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("Texting Connector Conformance Suite (CC-28 / CC-29 / M6.3)", () => {
  it("passes the reusable @mnevie/connector-kit/testing conformance suite", { timeout: 30_000 }, async () => {
    await runConnectorKitConformance({
      clientVersion: TEXTING_CONNECTOR_VERSION,
    });
  });

  it("enforces D15 size-before-MIME payload_too_large, image/heif -> image/heic, and PUT grant.headers-only (no Authorization)", async () => {
    expect(normalizeMediaMimeType("Image/HEIF; charset=utf-8")).toBe("image/heic");

    const mockServer = new InMemoryIngestionMockServer();
    mockServer.seedInstallation({
      installationId: "inst_txt_conf_media",
      provider: "imessage",
      captureEnabled: true,
      generation: 1,
      minClientVersion: TEXTING_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: ["iMessage;-;+15551234567"],
      status: "connected",
    });
    const bearer = ["test", "txt", "conf", "media01"].join("_");
    mockServer.seedToken({
      token: bearer,
      installationId: "inst_txt_conf_media",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const putRequests: Array<{ url: string; headers: Record<string, string> }> = [];
    const client = createConnectorIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: TEXTING_CONNECTOR_VERSION,
      getAccessToken: () => bearer,
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.includes("/ingest/media-uploads")) {
          return new Response(
            JSON.stringify({
              mediaRef: "med_txt_conf_123",
              uploadUrl: "https://storage.googleapis.test/upload/txt-conf-123",
              expiresAt: new Date(Date.now() + 60_000).toISOString(),
              headers: {
                "Content-Type": "image/heic",
                "x-goog-content-length-range": "0,5",
              },
              maxBytes: 25 * 1024 * 1024,
            }),
            { status: 201, headers: { "Content-Type": "application/json" } },
          );
        }
        return await mockServer.handleRequest(new Request(input, init));
      },
    });

    const bytes = Buffer.from("hello", "utf8");
    const expectedSha = crypto.createHash("sha256").update(bytes).digest("hex");

    await expect(
      uploadAttachmentMedia({
        client,
        conversationExternalId: "iMessage;-;+15551234567",
        kind: "other",
        fileName: "oversized.exe",
        mimeType: "application/x-msdownload",
        bytes,
        maxAttachmentBytes: 2,
      }),
    ).rejects.toSatisfy(
      (err: unknown) => err instanceof MediaUploadError && err.code === "payload_too_large",
    );

    const uploaded = await uploadAttachmentMedia({
      client,
      conversationExternalId: "iMessage;-;+15551234567",
      kind: "image",
      fileName: "photo.heif",
      mimeType: "image/heif",
      bytes,
      fetchImpl: async (input, init) => {
        const hdrs: Record<string, string> = {};
        new Headers(init?.headers).forEach((v, k) => {
          hdrs[k.toLowerCase()] = v;
        });
        putRequests.push({ url: String(input), headers: hdrs });
        return new Response("", { status: 200 });
      },
    });

    expect(uploaded).toEqual({
      kind: "image",
      uploaded: true,
      mediaRef: "med_txt_conf_123",
      mimeType: "image/heic",
      fileName: "photo.heif",
      sizeBytes: 5,
      sha256: expectedSha,
    });
    expect(putRequests).toHaveLength(1);
    expect(putRequests[0]!.headers.authorization).toBeUndefined();
    expect(putRequests[0]!.headers["x-goog-content-length-range"]).toBe("0,5");
  });

  it("verifies SQLCipher fail-closed + wipe", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-conf-store-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const spoolStore = await TextingSpoolStore.open({ store, secretStore });
    spoolStore.close();
    store.close();

    // Missing DEK -> fail-closed
    const emptySec = createInMemorySecretStore();
    await expect(
      EncryptedConnectorStore.open({ dbPath, secretStore: emptySec }),
    ).rejects.toMatchObject({ code: "missing_dek" });

    // Wrong DEK -> fail-closed
    const wrongSec = createInMemorySecretStore({ sqlite_dek_v1: "cc".repeat(32) });
    await expect(
      EncryptedConnectorStore.open({ dbPath, secretStore: wrongSec }),
    ).rejects.toSatisfy(
      (err: unknown) =>
        err instanceof EncryptedDatabaseError &&
        err.code === "wrong_key_or_corrupt" &&
        err.sqliteCode === "SQLITE_NOTADB",
    );

    const reopened = await EncryptedConnectorStore.open({ dbPath, secretStore });
    await reopened.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);
  });

  it("verifies FDA denial + live recovery, Contacts granted vs declined fallback, persistent deviceKey, D22 edit/retract/tapbacks, T09 excluded metadata-only, and T08 >6h backfill", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-conf-svc-"));
    tempDirs.push(baseDir);
    const tempChatDb = createTempChatDbPath("mnevie-txt-conf-db-");
    cleanups.push(tempChatDb.cleanup);

    const nowMs = Date.parse("2026-12-01T18:00:00.000Z");
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    cleanups.push(() => {
      db.close();
    });

    const includedGuid = "iMessage;-;+15551110001";
    const excludedGuid = "iMessage;+;chat_excl_conf";
    db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run("+15551110001", "iMessage");
    db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, account_login) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(includedGuid, 45, "+15551110001", "iMessage", null, "p:+15550001111");
    db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
    ).run(excludedGuid, 43, "chat_excl_conf", "iMessage", "Excluded Conf Group");
    db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (1, 1), (2, 1)").run();

    // Seed initial message prior to live connectedAt
    const preCocoa = unixMsToCocoaNanoseconds(nowMs - 60_000);
    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
    ).run("CONF-PRE-1", "Pre-connect message", 1, "iMessage", preCocoa, 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 1, ?)").run(
      preCocoa,
    );

    const server = new InMemoryIngestionMockServer();
    const instId = "inst_txt_conf_svc";
    const tok = "tok_txt_conf_svc";
    server.seedInstallation({
      installationId: instId,
      provider: "imessage",
      captureEnabled: true,
      generation: 1,
      minClientVersion: TEXTING_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [excludedGuid],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: tok,
      installationId: instId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    // 1. Start with FDA denied + Contacts declined -> verify FDA recovery and handle-only fallback
    let allowFda = false;
    const sharedSecretStore = createInMemorySecretStore();
    const svcDeclined = await startTextingConnectorService({
      adapters: createTestAdapters(baseDir, sharedSecretStore),
      secretStore: sharedSecretStore,
      personalToken: tok,
      baseUrl: "https://ingest.mnevie.test/v1",
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter: makeContactsAdapter("denied"),
      checkFullDiskAccessImpl: () =>
        allowFda
          ? { ok: true, status: "granted" }
          : {
              ok: false,
              status: "full_disk_access_denied",
              errorCode: "full_disk_access_denied",
              settingsUrl: "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
              message: "FDA denied",
            },
      now: () => nowMs,
      syncWindow: createSyntheticLiveWindow(nowMs),
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
    });

    expect(svcDeclined.getUiState().fdaStatus).toBe("full_disk_access_denied");
    expect(svcDeclined.getUiState().contactsStatus).toBe("denied");
    const firstDeviceKey = svcDeclined.getUiState().deviceKey;

    allowFda = true;
    const recoveredUi = await svcDeclined.probeFullDiskAccess();
    expect(recoveredUi.fdaStatus).toBe("granted");
    expect(recoveredUi.shellStatus).toBe("connected");

    // Live message (no contacts -> handle-only fallback), >6h late message (T08 backfill), excluded message (T09)
    const liveCocoa = unixMsToCocoaNanoseconds(nowMs + 5_000);
    const sleepCocoa = unixMsToCocoaNanoseconds(nowMs - 7 * 3600 * 1000);
    const exclCocoa = unixMsToCocoaNanoseconds(nowMs + 6_000);

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
    ).run("CONF-LIVE-1", "Handle-only live message", 1, "iMessage", liveCocoa, 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 2, ?)").run(
      liveCocoa,
    );

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
    ).run("CONF-SLEEP-1", "Sleep/wake >6h message", 1, "iMessage", sleepCocoa, 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 3, ?)").run(
      sleepCocoa,
    );

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
    ).run("CONF-EXCL-1", "Must never leave device", 1, "iMessage", exclCocoa, 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (2, 4, ?)").run(
      exclCocoa,
    );

    // D22 edit + tapback + retract on same sync/resync
    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, date_edited, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("CONF-EDIT-1", "Edited text D22", 1, "iMessage", liveCocoa, unixMsToCocoaNanoseconds(nowMs + 7_000), 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 5, ?)").run(
      liveCocoa,
    );
    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, date_retracted, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("CONF-DEL-1", "Retracted D22", 1, "iMessage", liveCocoa, unixMsToCocoaNanoseconds(nowMs + 8_000), 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 6, ?)").run(
      liveCocoa,
    );
    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, associated_message_guid, associated_message_type, associated_message_emoji) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ).run("CONF-TAP-1", null, 1, "iMessage", liveCocoa, 0, "p:0/CONF-LIVE-1", 2006, "🚀");
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 7, ?)").run(
      liveCocoa,
    );

    await svcDeclined.syncNow();
    await svcDeclined.runtime!.drainNow();
    await svcDeclined.stop();

    // 2. Restart with same store & Contacts GRANTED -> verify persistent deviceKey & address_book enrichment
    const svcGranted = await startTextingConnectorService({
      adapters: createTestAdapters(baseDir, sharedSecretStore),
      secretStore: sharedSecretStore,
      personalToken: tok,
      baseUrl: "https://ingest.mnevie.test/v1",
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter: makeContactsAdapter("authorized", [
        { externalId: "c-conf-1", displayName: "Taylor Contact", phones: ["+15551110001"] },
      ]),
      now: () => nowMs,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
    });
    cleanups.push(() => svcGranted.stop());

    expect(svcGranted.getUiState().deviceKey).toBe(firstDeviceKey);
    expect(svcGranted.getUiState().contactsStatus).toBe("authorized");
    await svcGranted.runtime!.drainNow();

    const stored = server.getStoredEvents(instId);

    // T09 excluded metadata-only (no members, no messages)
    const exclConv = stored.find(
      (s) =>
        s.event.kind === "conversation.upserted" &&
        s.event.conversation.externalId === excludedGuid,
    )?.event;
    expect(exclConv).toMatchObject({
      kind: "conversation.upserted",
      excluded: true,
    });
    expect((exclConv as { members?: unknown }).members).toBeUndefined();
    expect(stored.some((s) => s.sourceEventId === "CONF-EXCL-1")).toBe(false);

    // Handle-only fallback on CONF-LIVE-1 (no displayName when Contacts declined)
    const handleOnlyMsg = stored.find((s) => s.sourceEventId === "CONF-LIVE-1")?.event as {
      sender: { displayName?: string; identifiers: Array<{ type: string; value: string }> };
    };
    expect(handleOnlyMsg.sender.displayName).toBeUndefined();
    expect(handleOnlyMsg.sender.identifiers).toEqual([
      { type: "phone_e164", value: "+15551110001" },
    ]);

    // T08 >6h sleep/wake coerced to backfill
    const sleepStored = stored.find((s) => s.sourceEventId === "CONF-SLEEP-1");
    expect(sleepStored?.effectiveMode).toBe("backfill");
    expect(
      stored.some((s) => s.event.kind === "message.edited" && s.event.targetSourceEventId === "CONF-EDIT-1"),
    ).toBe(true);
    expect(
      stored.some((s) => s.event.kind === "message.deleted" && s.event.targetSourceEventId === "CONF-DEL-1"),
    ).toBe(true);
    expect(
      stored.some(
        (s) =>
          s.event.kind === "reaction.set" &&
          s.event.targetSourceEventId === "CONF-LIVE-1" &&
          s.event.emoji === "🚀",
      ),
    ).toBe(true);
    expect(
      stored.some(
        (s) =>
          s.event.kind === "identity.observed" &&
          s.event.source === "address_book" &&
          s.event.subject.displayName === "Taylor Contact",
      ),
    ).toBe(true);
  });
});

function createSyntheticLiveWindow(nowMs: number) {
  return {
    mode: "live" as const,
    connectedAt: new Date(nowMs - 8 * 3600 * 1000),
  };
}
