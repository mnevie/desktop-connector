import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  getPlatformKind,
  type NotificationOptions,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { InMemoryIngestionMockServer } from "@mnevie/connector-kit/testing";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import { unixMsToCocoaNanoseconds } from "../src/reader/chat-db-reader.js";
import {
  TEXTING_CONNECTOR_APP_ID,
  TEXTING_CONNECTOR_VERSION,
  loadElectronAutoUpdater,
  startTextingConnectorService,
} from "../src/runtime/texting-connector-service.js";
import { TextingPrefsStore } from "../src/store/texting-prefs.js";
import { createSyntheticChatDb, createTempChatDbPath } from "./helpers/synthetic-chat-db.js";

function createTestAdapters(
  tempDir: string,
  options: { notifications?: NotificationOptions[] } = {},
): PlatformAdapters {
  const paths = createDirectoryAppPaths(tempDir);
  const secretStore = createInMemorySecretStore();
  return {
    info: {
      platform: "macos",
      kind: "macos",
      arch: "arm64",
      osVersion: "15.0.0",
      osRelease: "24.0.0",
      deviceName: "Test-MacBook-Pro",
    },
    paths,
    secretStore,
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(),
    notifications: {
      isSupported: () => true,
      show: (n) => {
        options.notifications?.push(n);
      },
    },
    permissions: {
      getSettingsUrl: (kind) =>
        kind === "full_disk_access"
          ? "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles"
          : "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
      openSettings: async () => true,
    },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({
      acquired: true,
      release: () => {},
    }),
  };
}

function makeNoContactsAdapter(status: "denied" | "not_determined" = "not_determined"): ContactsLookupPort {
  return {
    getAuthorizationStatus: async () => status,
    requestAccess: async () => status,
    loadContacts: async () => ({ status, contacts: [] }),
    getSettingsUrl: () =>
      "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
  };
}

function seedChatAndMessage(
  db: ReturnType<typeof createSyntheticChatDb>,
  params: {
    chatGuid: string;
    chatIdentifier: string;
    chatStyle: number;
    chatTitle?: string | null;
    handleIdStr: string;
    msgGuid: string;
    msgText: string;
    dateMs: number;
    isFromMe?: boolean;
  },
): { chatRowId: number; msgRowId: number } {
  let handle = db
    .prepare<[string], { ROWID: number }>("SELECT ROWID FROM handle WHERE id = ?")
    .get(params.handleIdStr);
  if (!handle) {
    const res = db
      .prepare("INSERT INTO handle (id, country, service) VALUES (?, 'us', 'iMessage')")
      .run(params.handleIdStr);
    handle = { ROWID: Number(res.lastInsertRowid) };
  }

  let chat = db
    .prepare<[string], { ROWID: number }>("SELECT ROWID FROM chat WHERE guid = ?")
    .get(params.chatGuid);
  if (!chat) {
    const res = db
      .prepare(
        `INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, last_addressed_handle, account_login)
         VALUES (?, ?, ?, 'iMessage', ?, '+15550000001', 'p:+15550000001')`,
      )
      .run(params.chatGuid, params.chatStyle, params.chatIdentifier, params.chatTitle ?? null);
    chat = { ROWID: Number(res.lastInsertRowid) };
    db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)").run(
      chat.ROWID,
      handle.ROWID,
    );
  }

  const dateCocoa = unixMsToCocoaNanoseconds(params.dateMs);
  const msgRes = db
    .prepare(
      `INSERT INTO message (guid, text, handle_id, service, date, is_from_me, item_type)
       VALUES (?, ?, ?, 'iMessage', ?, ?, 0)`,
    )
    .run(params.msgGuid, params.msgText, handle.ROWID, dateCocoa, params.isFromMe ? 1 : 0);
  const msgRowId = Number(msgRes.lastInsertRowid);
  db.prepare(
    "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
  ).run(chat.ROWID, msgRowId, dateCocoa);

  return { chatRowId: chat.ROWID, msgRowId };
}

describe("TextingConnectorService multi-Mac runtime & lifecycle", () => {
  it("persists per-Mac UUID deviceKey across restarts, syncs chats/messages/backfill/resync, and scrubs excluded spool rows", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-svc-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      // Historical message 2 days ago (eligible only on backfill)
      seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15552345678",
        chatIdentifier: "+15552345678",
        chatStyle: 45,
        handleIdStr: "+15552345678",
        msgGuid: "msg-hist-1",
        msgText: "Historical message",
        dateMs: nowMs - 2 * 86_400_000,
      });
      seedChatAndMessage(db, {
        chatGuid: "iMessage;+;chat_excluded_grp",
        chatIdentifier: "chat_excluded_grp",
        chatStyle: 43,
        chatTitle: "Private Excluded Group",
        handleIdStr: "+15559876543",
        msgGuid: "msg-excl-1",
        msgText: "Secret message should be excluded",
        dateMs: nowMs - 60_000,
      });

      const instId = "inst_txt_1";
      const tok1 = "txt_test_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: ["iMessage;+;chat_excluded_grp"],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok1,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const contactsAdapter: ContactsLookupPort = {
        getAuthorizationStatus: async () => "authorized",
        requestAccess: async () => "authorized",
        loadContacts: async () => ({
          status: "authorized",
          contacts: [
            {
              externalId: "c1",
              displayName: "Alex Rivera",
              phones: ["+15552345678"],
              emails: [],
            },
          ],
        }),
        getSettingsUrl: () =>
          "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
      };

      const adapters1 = createTestAdapters(userDir);
      const svc1 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok1,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter,
        adapters: adapters1,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      const state1 = svc1.getUiState();
      const firstDeviceKey = state1.deviceKey;
      expect(firstDeviceKey).toMatch(/^[0-9a-f-]{36}$/i);
      expect(state1.fdaStatus).toBe("granted");
      expect(state1.schemaSupported).toBe(true);
      expect(state1.contactsStatus).toBe("authorized");
      expect(state1.contactsCount).toBe(1);
      expect(state1.chats).toHaveLength(2);
      expect(
        state1.chats.find((c) => c.externalId === "iMessage;+;chat_excluded_grp")
          ?.effectiveExcluded,
      ).toBe(true);
      expect(
        state1.chats.every((c) => c.effectiveAttachmentsEnabled === false),
      ).toBe(true);

      // Drain initial events (account.profile, address_book identity.observed, conversation.upserted incl. T09 excluded)
      await svc1.runtime!.drainNow();
      const initialEvents = server.getStoredEvents(instId).map((r) => r.event);
      expect(initialEvents.some((e) => e.kind === "identity.observed" && e.source === "address_book")).toBe(true);
      const exclConv = initialEvents.find(
        (e) =>
          e.kind === "conversation.upserted" &&
          e.conversation.externalId === "iMessage;+;chat_excluded_grp",
      );
      expect(exclConv).toBeDefined();
      if (exclConv?.kind === "conversation.upserted") {
        expect(exclConv.excluded).toBe(true);
        expect("members" in exclConv).toBe(false);
        expect("rosterComplete" in exclConv).toBe(false);
      }

      // Live new message arrives
      nowMs += 5_000;
      const { msgRowId: liveRowId } = seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15552345678",
        chatIdentifier: "+15552345678",
        chatStyle: 45,
        handleIdStr: "+15552345678",
        msgGuid: "msg-live-1",
        msgText: "Live incoming message",
        dateMs: nowMs,
      });
      await svc1.syncNow();

      // Consistency resync catches edit on that message
      nowMs += 5_000;
      db.prepare("UPDATE message SET text = ?, date_edited = ? WHERE ROWID = ?").run(
        "Live incoming message (edited)",
        unixMsToCocoaNanoseconds(nowMs),
        liveRowId,
      );
      await svc1.resyncNow();
      await svc1.runtime!.drainNow();

      const afterLive = server.getStoredEvents(instId).map((r) => r.event);
      expect(
        afterLive.some(
          (e) =>
            e.kind === "message.created" &&
            e.sourceEventId === "msg-live-1" &&
            e.sender.displayName === "Alex Rivera",
        ),
      ).toBe(true);
      expect(
        afterLive.some(
          (e) =>
            e.kind === "message.edited" &&
            e.targetSourceEventId === "msg-live-1" &&
            e.message.text === "Live incoming message (edited)",
        ),
      ).toBe(true);

      // Catch-up backfill (3 days) emits history.started + historical message + history.completed
      await svc1.setSyncSettings({ mode: "backfill", backfillDays: 3 });
      await svc1.runtime!.drainNow();
      const afterBackfill = server.getStoredEvents(instId).map((r) => r.event);
      expect(afterBackfill.some((e) => e.kind === "history.started")).toBe(true);
      expect(afterBackfill.some((e) => e.kind === "history.completed")).toBe(true);
      expect(
        afterBackfill.some(
          (e) => e.kind === "message.created" && e.sourceEventId === "msg-hist-1",
        ),
      ).toBe(true);

      // Pause, enqueue local exclusion scrub, verify spool scrub + T09 metadata-only
      await svc1.pauseCapture();
      // Temporarily add a queued message directly in spool for chat +15552345678 then exclude it
      svc1.store!.enqueueSpoolEventBounded({
        sourceEventId: "msg-queued-to-scrub",
        kind: "message.created",
        payloadJson: JSON.stringify({
          sourceEventId: "msg-queued-to-scrub",
          kind: "message.created",
          occurredAt: new Date(nowMs).toISOString(),
          mode: "live",
          conversation: { externalId: "iMessage;-;+15552345678", type: "direct" },
          direction: "inbound",
          sender: { externalId: "+15552345678", identifiers: [] },
          message: { transport: "imessage", contentType: "text", text: "Queued before exclude" },
        }),
      });
      await svc1.toggleChatExcluded("iMessage;-;+15552345678", true);
      const spoolAfterExclude = svc1.store!.peekHeadSpoolEvents(20);
      expect(spoolAfterExclude.some((r) => r.sourceEventId === "msg-queued-to-scrub")).toBe(false);
      expect(
        spoolAfterExclude.some(
          (r) =>
            r.kind === "conversation.upserted" &&
            JSON.parse(r.payloadJson).excluded === true,
        ),
      ).toBe(true);

      // Diagnostics export writes 0o600 redacted file with deviceKey
      const diag = await svc1.exportDiagnostics();
      expect(diag.snapshot.appId).toBe(TEXTING_CONNECTOR_APP_ID);
      expect(diag.snapshot.deviceId).toBe(firstDeviceKey);
      if (getPlatformKind() !== "windows") {
        const diagMode = fs.statSync(diag.filePath).mode & 0o777;
        expect(diagMode).toBe(0o600);
      }

      // Stop and restart on same store: deviceKey MUST persist!
      await svc1.stop();
      const adapters2: PlatformAdapters = {
        ...createTestAdapters(userDir),
        secretStore: adapters1.secretStore,
      };
      const svc2 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok1,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter,
        adapters: adapters2,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });
      expect(svc2.getUiState().deviceKey).toBe(firstDeviceKey);

      // Disconnect & unlink wipes local store (including deviceKey)
      await svc2.disconnectAndUnlink();
      expect(svc2.getUiState().wiped).toBe(true);
      expect(fs.existsSync(adapters1.paths.dbPath)).toBe(false);
      await svc2.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("handles live FDA transition, fail-closed schema_unsupported, 426/403 reactions, and >24h offline nudge", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-guards-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    const notifications: NotificationOptions[] = [];
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sonoma_14");
      seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15550002001",
        chatIdentifier: "+15550002001",
        chatStyle: 45,
        handleIdStr: "+15550002001",
        msgGuid: "msg-fda-1",
        msgText: "After FDA granted",
        dateMs: nowMs,
      });

      const instId = "inst_txt_guard_1";
      const tok = "txt_guard_tok";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      let allowFda = false;
      const adapters = createTestAdapters(userDir, { notifications });
      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("denied"),
        checkFullDiskAccessImpl: () =>
          allowFda
            ? { ok: true, status: "granted" }
            : {
                ok: false,
                status: "full_disk_access_denied",
                errorCode: "full_disk_access_denied",
                settingsUrl:
                  "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
                message: "operation not permitted",
              },
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      expect(svc.getUiState().fdaStatus).toBe("full_disk_access_denied");
      expect(svc.getUiState().contactsStatus).toBe("denied");

      // Simulate user granting FDA in System Settings -> live re-probe succeeds
      allowFda = true;
      const grantedState = await svc.probeFullDiskAccess();
      expect(grantedState.fdaStatus).toBe("granted");
      expect(grantedState.schemaSupported).toBe(true);
      expect(grantedState.schemaFamily).toBe("sonoma_14");

      // Verify 426 MandatoryUpdateGate pauses without wiping
      server.setMinClientVersion(instId, "9.9.9");
      await svc.refreshPolicy();
      expect(svc.runtime!.updateGate.isIngestionPaused()).toBe(true);
      expect(svc.getUiState().shellStatus).toBe("update_required");
      expect(svc.getUiState().wiped).toBe(false);

      // Verify >24h offline nudge triggers once when capture is paused/offline > 24h
      server.setMinClientVersion(instId, TEXTING_CONNECTOR_VERSION);
      await svc.pauseCapture();
      svc.prefsStore!.markOfflineIfUnset(new Date(nowMs).toISOString());
      nowMs += 25 * 60 * 60 * 1000;
      const nudgedState = svc.getUiState();
      expect(nudgedState.offlineNudgeActive).toBe(true);
      expect(notifications).toHaveLength(1);

      // Verify 403 stale_generation wipes cleanly and preserves takeoverDisplaced
      server.advanceGeneration(instId);
      await svc.runtime!.sendHeartbeatNow();
      expect(svc.getUiState().wiped).toBe(true);
      expect(svc.getUiState().takeoverDisplaced).toBe(true);
      await svc.stop();
      db.close();

      // Verify fail-closed schema_unsupported when _SqliteDatabaseProperties is missing
      const brokenInstId = "inst_txt_broken_1";
      const brokenTok = "txt_broken_tok";
      server.seedInstallation({
        installationId: brokenInstId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: brokenTok,
        installationId: brokenInstId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const brokenDbPath = path.join(userDir, "broken-chat.db");
      const brokenDb = createSyntheticChatDb(brokenDbPath, "sonoma_14");
      brokenDb.exec("DROP TABLE _SqliteDatabaseProperties;");
      brokenDb.close();

      const brokenAdapters = createTestAdapters(path.join(userDir, "broken-app"));
      const brokenSvc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: brokenTok,
        chatDbPath: brokenDbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: brokenAdapters,
        secretStore: brokenAdapters.secretStore,
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });
      const brokenState = brokenSvc.getUiState();
      expect(brokenState.schemaSupported).toBe(false);
      expect(brokenState.lastError).toBe("schema_unsupported");
      expect(brokenState.shellStatus).toBe("requires_reconnect");
      expect(brokenState.wiped).toBe(false);
      await brokenSvc.stop();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("resolves electron-updater autoUpdater from both named and default-wrapped CJS ESM exports", async () => {
    const fakeUpdater = {
      autoDownload: false,
      allowDowngrade: false,
      checkForUpdates: vi.fn(),
      downloadUpdate: vi.fn(),
      quitAndInstall: vi.fn(),
    };
    const named = await loadElectronAutoUpdater(async () => ({ autoUpdater: fakeUpdater }));
    expect(named).toBe(fakeUpdater);

    const defaultWrapped = await loadElectronAutoUpdater(async () => ({
      default: { autoUpdater: fakeUpdater },
    }));
    expect(defaultWrapped).toBe(fakeUpdater);

    await expect(loadElectronAutoUpdater(async () => ({}))).rejects.toThrow(
      /did not expose autoUpdater/i,
    );
  });

  it("ignores database_closed gracefully when stop() or executeWipe() races with in-flight probeFullDiskAccess -> syncContacts", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-race-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    const unhandledRejections: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandledRejections.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      db.close();

      const instId = "inst_txt_race_1";
      const tok = "txt_race_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      let allowFda = false;
      const delayedContactsAdapter: ContactsLookupPort = {
        getAuthorizationStatus: async () => {
          await new Promise((resolve) => setTimeout(resolve, 75));
          return "not_determined";
        },
        requestAccess: async () => "not_determined",
        loadContacts: async () => ({ status: "not_determined", contacts: [] }),
        getSettingsUrl: () =>
          "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
      };

      const adapters1 = createTestAdapters(path.join(userDir, "stop-race"));
      const svc1 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: delayedContactsAdapter,
        checkFullDiskAccessImpl: () =>
          allowFda
            ? { ok: true, status: "granted" }
            : {
                ok: false,
                status: "full_disk_access_denied",
                errorCode: "full_disk_access_denied",
                settingsUrl:
                  "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
                message: "operation not permitted",
              },
        adapters: adapters1,
        secretStore: adapters1.secretStore,
        autoStartSync: false,
        watchChatDb: false,
        fdaReprobeIntervalMs: 20,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc1.probeFullDiskAccess();
      allowFda = true;
      await new Promise((resolve) => setTimeout(resolve, 40));
      await svc1.stop();
      await new Promise((resolve) => setTimeout(resolve, 100));

      const adapters2 = createTestAdapters(path.join(userDir, "wipe-race"));
      const svc2 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: delayedContactsAdapter,
        adapters: adapters2,
        secretStore: adapters2.secretStore,
        autoStartSync: false,
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      const inFlightProbe = svc2.probeFullDiskAccess();
      await new Promise((resolve) => setTimeout(resolve, 15));
      await svc2.runtime!.executeWipe({ reason: "user_unlink", takeover: false });
      await expect(inFlightProbe).resolves.toMatchObject({ wiped: true });
      await svc2.stop();

      expect(unhandledRejections).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("recovers delayed chat_message_join rows on resyncNow() and prevents >6h post-restart 409 event_conflict", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-resync-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    server.setNow(() => new Date(nowMs));

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      const { chatRowId } = seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15553330001",
        chatIdentifier: "+15553330001",
        chatStyle: 45,
        handleIdStr: "+15553330001",
        msgGuid: "msg-initial-before-connect",
        msgText: "Before connect",
        dateMs: nowMs - 60_000,
      });

      const instId = "inst_txt_resync_1";
      const tok = "txt_resync_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters1 = createTestAdapters(userDir);
      const svc1 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: adapters1,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      nowMs += 5_000;
      seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15553330001",
        chatIdentifier: "+15553330001",
        chatStyle: 45,
        handleIdStr: "+15553330001",
        msgGuid: "msg-live-tail",
        msgText: "Normal live tail message",
        dateMs: nowMs,
      });
      await svc1.syncNow();
      await svc1.runtime!.drainNow();

      nowMs += 5_000;
      const handleRow = db
        .prepare<[string], { ROWID: number }>("SELECT ROWID FROM handle WHERE id = ?")
        .get("+15553330001")!;
      const delayedCocoa = unixMsToCocoaNanoseconds(nowMs);
      const delayedRes = db
        .prepare(
          `INSERT INTO message (guid, text, handle_id, service, date, is_from_me, item_type)
           VALUES (?, ?, ?, 'iMessage', ?, 0, 0)`,
        )
        .run("msg-delayed-join", "Arrived before join", handleRow.ROWID, delayedCocoa);
      const delayedRowId = Number(delayedRes.lastInsertRowid);

      await svc1.syncNow();
      await svc1.runtime!.drainNow();
      expect(
        server
          .getStoredEvents(instId)
          .some((e) => e.sourceEventId === "msg-delayed-join"),
      ).toBe(false);
      expect(svc1.prefsStore!.getPendingJoinRowIds()).toContain(delayedRowId);

      db.prepare(
        "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
      ).run(chatRowId, delayedRowId, delayedCocoa);
      await svc1.resyncNow();
      await svc1.runtime!.drainNow();
      expect(
        server
          .getStoredEvents(instId)
          .some((e) => e.sourceEventId === "msg-delayed-join" && e.event.kind === "message.created"),
      ).toBe(true);
      expect(svc1.prefsStore!.getPendingJoinRowIds()).not.toContain(delayedRowId);

      nowMs += 5_000;
      db.prepare("UPDATE message SET text = ?, date_edited = ? WHERE ROWID = ?").run(
        "Arrived before join (edited)",
        unixMsToCocoaNanoseconds(nowMs),
        delayedRowId,
      );
      await svc1.resyncNow();
      await svc1.runtime!.drainNow();
      const countBeforeRestart = server.getStoredEvents(instId).length;

      await svc1.stop();
      nowMs += 7 * 60 * 60 * 1000;

      const adapters2: PlatformAdapters = {
        ...createTestAdapters(userDir),
        secretStore: adapters1.secretStore,
      };
      const svc2 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: adapters2,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc2.resyncNow();
      await svc2.runtime!.drainNow();

      expect(svc2.store!.listQuarantinedEvents()).toEqual([]);
      expect(svc2.store!.getSpoolMetrics().failedBatchesCount).toBe(0);
      expect(svc2.getUiState().lastError).toBeNull();
      expect(server.getStoredEvents(instId).length).toBe(countBeforeRestart);

      await svc2.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("emits account.profile and conversation.upserted (including T09 excluded) after resuming from paused startup", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-paused-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    const nowMs = Date.parse("2026-12-01T12:00:00.000Z");

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15554440001",
        chatIdentifier: "+15554440001",
        chatStyle: 45,
        handleIdStr: "+15554440001",
        msgGuid: "msg-paused-1",
        msgText: "Normal chat",
        dateMs: nowMs - 60_000,
      });
      seedChatAndMessage(db, {
        chatGuid: "iMessage;+;chat_paused_excl",
        chatIdentifier: "chat_paused_excl",
        chatStyle: 43,
        chatTitle: "Paused Excluded Group",
        handleIdStr: "+15554440002",
        msgGuid: "msg-paused-2",
        msgText: "Excluded chat",
        dateMs: nowMs - 30_000,
      });

      const instId = "inst_txt_paused_1";
      const tok = "txt_paused_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: ["iMessage;+;chat_paused_excl"],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters = createTestAdapters(userDir);
      fs.mkdirSync(path.dirname(adapters.paths.dbPath), { recursive: true, mode: 0o700 });
      const preStore = await EncryptedConnectorStore.open({
        dbPath: adapters.paths.dbPath,
        secretStore: adapters.secretStore,
        now: () => nowMs,
      });
      const prePrefs = new TextingPrefsStore({ store: preStore, now: () => nowMs });
      prePrefs.setSyncSettings({ localCapturePaused: true });
      preStore.close();

      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      expect(svc.getUiState().syncSettings.localCapturePaused).toBe(true);
      expect(svc.getUiState().chats).toHaveLength(2);
      await svc.refreshChats();
      await svc.runtime!.drainNow();
      expect(server.getStoredEvents(instId)).toHaveLength(0);

      await svc.resumeCapture();
      await svc.runtime!.drainNow();

      const events = server.getStoredEvents(instId).map((r) => r.event);
      expect(events.some((e) => e.kind === "account.profile")).toBe(true);
      const normalConv = events.find(
        (e) =>
          e.kind === "conversation.upserted" &&
          e.conversation.externalId === "iMessage;-;+15554440001",
      );
      const exclConv = events.find(
        (e) =>
          e.kind === "conversation.upserted" &&
          e.conversation.externalId === "iMessage;+;chat_paused_excl",
      );
      expect(normalConv).toBeDefined();
      expect(exclConv).toBeDefined();
      if (exclConv?.kind === "conversation.upserted") {
        expect(exclConv.excluded).toBe(true);
        expect("members" in exclConv).toBe(false);
        expect("rosterComplete" in exclConv).toBe(false);
      }
      await svc.stop();

      // Also verify server captureEnabled: false startup -> true resume emits account.profile + conversation.upserted.
      const srvInstId = "inst_txt_paused_srv_1";
      const srvTok = "txt_paused_srv_tok_1";
      server.seedInstallation({
        installationId: srvInstId,
        provider: "imessage",
        captureEnabled: false,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: ["iMessage;+;chat_paused_excl"],
        attachmentsEnabledConversationIds: [],
        status: "paused",
      });
      server.seedToken({
        token: srvTok,
        installationId: srvInstId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });
      const srvAdapters = createTestAdapters(path.join(userDir, "srv-paused"));
      const srvSvc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: srvTok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: srvAdapters,
        secretStore: srvAdapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });
      await srvSvc.runtime!.drainNow();
      expect(server.getStoredEvents(srvInstId)).toHaveLength(0);

      server.seedInstallation({
        installationId: srvInstId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: ["iMessage;+;chat_paused_excl"],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      await srvSvc.refreshPolicy();
      await srvSvc.syncNow();
      await srvSvc.runtime!.drainNow();
      const srvEvents = server.getStoredEvents(srvInstId).map((r) => r.event);
      expect(srvEvents.some((e) => e.kind === "account.profile")).toBe(true);
      expect(
        srvEvents.some(
          (e) =>
            e.kind === "conversation.upserted" &&
            e.conversation.externalId === "iMessage;+;chat_paused_excl" &&
            e.excluded === true,
        ),
      ).toBe(true);

      await srvSvc.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("caps toggleChatExcluded sourceEventId <= 512 chars on long externalId and long title and drains with 202", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-longid-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    const nowMs = Date.parse("2026-12-01T12:00:00.000Z");

    try {
      const longGuid290 = `iMessage;+;${"a".repeat(279)}`;
      const longTitle290 = "Group Name ".repeat(27).slice(0, 290);
      const longGuid512 = `iMessage;+;${"b".repeat(501)}`;
      const longTitle512 = "Title ".repeat(90).slice(0, 512);

      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      seedChatAndMessage(db, {
        chatGuid: longGuid290,
        chatIdentifier: longGuid290,
        chatStyle: 43,
        chatTitle: longTitle290,
        handleIdStr: "+15556660001",
        msgGuid: "msg-long-1",
        msgText: "Hello",
        dateMs: nowMs - 60_000,
      });
      seedChatAndMessage(db, {
        chatGuid: longGuid512,
        chatIdentifier: longGuid512,
        chatStyle: 43,
        chatTitle: longTitle512,
        handleIdStr: "+15556660002",
        msgGuid: "msg-long-2",
        msgText: "Hello 2",
        dateMs: nowMs - 30_000,
      });

      const instId = "inst_txt_long_1";
      const tok = "txt_long_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters = createTestAdapters(userDir);
      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc.toggleChatExcluded(longGuid290, true);
      await svc.toggleChatExcluded(longGuid512, true);
      await svc.runtime!.drainNow();

      expect(svc.store!.listQuarantinedEvents()).toEqual([]);
      const exclEvents = server
        .getStoredEvents(instId)
        .filter((r) => r.event.kind === "conversation.upserted" && r.event.excluded === true);
      expect(exclEvents.some((r) => r.event.kind === "conversation.upserted" && r.event.conversation.externalId === longGuid290)).toBe(true);
      expect(exclEvents.some((r) => r.event.kind === "conversation.upserted" && r.event.conversation.externalId === longGuid512)).toBe(true);
      for (const item of exclEvents) {
        expect(item.sourceEventId.length).toBeLessThanOrEqual(512);
      }

      await svc.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("paginates listChats beyond 500 conversations in refreshChatCatalogFromDb", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-505-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    const nowMs = Date.parse("2026-12-01T12:00:00.000Z");

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      const insertChat = db.prepare(
        `INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, last_addressed_handle, account_login)
         VALUES (?, 45, ?, 'iMessage', NULL, '+15550000001', 'p:+15550000001')`,
      );
      db.transaction(() => {
        for (let i = 1; i <= 505; i += 1) {
          const phone = `+1555100${String(i).padStart(4, "0")}`;
          insertChat.run(`iMessage;-;${phone}`, phone);
        }
      })();

      const instId = "inst_txt_505_1";
      const tok = "txt_505_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters = createTestAdapters(userDir);
      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      const state = svc.getUiState();
      expect(state.chats).toHaveLength(505);
      expect(
        state.chats.some((c) => c.externalId === "iMessage;-;+15551000505"),
      ).toBe(true);

      await svc.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("un-excludes a previously emitted and excluded chat without 409 event_conflict", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-unexcl-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    server.setNow(() => new Date(nowMs));

    try {
      const chatGuid = "iMessage;+;chat_toggle_unexcl";
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      seedChatAndMessage(db, {
        chatGuid,
        chatIdentifier: "chat_toggle_unexcl",
        chatStyle: 43,
        chatTitle: "Toggleable Group",
        handleIdStr: "+15557770001",
        msgGuid: "msg-unexcl-1",
        msgText: "Initial message before connect",
        dateMs: nowMs - 60_000,
      });

      const instId = "inst_txt_unexcl_1";
      const tok = "txt_unexcl_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters = createTestAdapters(userDir);
      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc.runtime!.drainNow();

      nowMs += 10_000;
      await svc.toggleChatExcluded(chatGuid, true);
      await svc.runtime!.drainNow();

      nowMs += 10_000;
      await svc.toggleChatExcluded(chatGuid, false);
      await svc.runtime!.drainNow();

      expect(svc.store!.listQuarantinedEvents()).toEqual([]);
      expect(svc.store!.getSpoolMetrics().failedBatchesCount).toBe(0);
      expect(svc.getUiState().lastError).toBeNull();

      const convEvents = server
        .getStoredEvents(instId)
        .map((r) => r.event)
        .filter(
          (e) =>
            e.kind === "conversation.upserted" && e.conversation.externalId === chatGuid,
        );
      expect(convEvents).toHaveLength(3);
      expect(convEvents.map((e) => (e.kind === "conversation.upserted" ? e.excluded : null))).toEqual([
        false,
        true,
        false,
      ]);

      await svc.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("handles chat title/roster revert (A -> B -> A) and >7h restart without 409 event_conflict or duplicates", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-revert-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    server.setNow(() => new Date(nowMs));

    try {
      const chatGuid = "iMessage;+;chat_title_revert";
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      const { chatRowId } = seedChatAndMessage(db, {
        chatGuid,
        chatIdentifier: "chat_title_revert",
        chatStyle: 43,
        chatTitle: "Title A",
        handleIdStr: "+15557770002",
        msgGuid: "msg-revert-1",
        msgText: "Before connect",
        dateMs: nowMs - 60_000,
      });

      const instId = "inst_txt_revert_1";
      const tok = "txt_revert_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters1 = createTestAdapters(userDir);
      const svc1 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: adapters1,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });
      await svc1.runtime!.drainNow();

      // Rename to Title B + add participant
      nowMs += 10_000;
      db.prepare("UPDATE chat SET display_name = ? WHERE ROWID = ?").run("Title B", chatRowId);
      const extraHandleRes = db
        .prepare("INSERT INTO handle (id, country, service) VALUES (?, 'us', 'iMessage')")
        .run("+15557770003");
      db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)").run(
        chatRowId,
        Number(extraHandleRes.lastInsertRowid),
      );
      await svc1.refreshChats();
      await svc1.runtime!.drainNow();

      // Revert back to Title A + original participant
      nowMs += 10_000;
      db.prepare("UPDATE chat SET display_name = ? WHERE ROWID = ?").run("Title A", chatRowId);
      db.prepare("DELETE FROM chat_handle_join WHERE chat_id = ? AND handle_id = ?").run(
        chatRowId,
        Number(extraHandleRes.lastInsertRowid),
      );
      await svc1.refreshChats();
      await svc1.runtime!.drainNow();

      expect(svc1.store!.listQuarantinedEvents()).toEqual([]);
      expect(svc1.store!.getSpoolMetrics().failedBatchesCount).toBe(0);
      expect(svc1.getUiState().lastError).toBeNull();

      const convEventsBeforeRestart = server
        .getStoredEvents(instId)
        .map((r) => r.event)
        .filter(
          (e) =>
            e.kind === "conversation.upserted" && e.conversation.externalId === chatGuid,
        );
      expect(convEventsBeforeRestart).toHaveLength(3);
      expect(
        convEventsBeforeRestart.map((e) =>
          e.kind === "conversation.upserted" ? e.conversation.title : null,
        ),
      ).toEqual(["Title A", "Title B", "Title A"]);

      const countBeforeRestart = server.getStoredEvents(instId).length;
      await svc1.stop();

      // Restart >7h later with unchanged Title A -> 0 duplicates, 0 409s
      nowMs += 7 * 60 * 60 * 1000 + 60_000;
      const adapters2: PlatformAdapters = {
        ...createTestAdapters(userDir),
        secretStore: adapters1.secretStore,
      };
      const svc2 = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter: makeNoContactsAdapter("not_determined"),
        adapters: adapters2,
        secretStore: adapters1.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc2.refreshChats();
      await svc2.runtime!.drainNow();

      expect(svc2.store!.listQuarantinedEvents()).toEqual([]);
      expect(svc2.store!.getSpoolMetrics().failedBatchesCount).toBe(0);
      expect(svc2.getUiState().lastError).toBeNull();
      expect(server.getStoredEvents(instId).length).toBe(countBeforeRestart);

      await svc2.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });

  it("handles repeat requestContactsAccess() with unchanged contacts and contact name revert (Alice -> Bob -> Alice) without 409s", async () => {
    const userDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-contacts-revert-"));
    const tempChatDb = createTempChatDbPath();
    const server = new InMemoryIngestionMockServer();
    const httpServer = await server.startHttpServer();
    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    server.setNow(() => new Date(nowMs));

    try {
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
      seedChatAndMessage(db, {
        chatGuid: "iMessage;-;+15557770004",
        chatIdentifier: "+15557770004",
        chatStyle: 45,
        handleIdStr: "+15557770004",
        msgGuid: "msg-contacts-1",
        msgText: "Before connect",
        dateMs: nowMs - 60_000,
      });

      const instId = "inst_txt_contacts_rev_1";
      const tok = "txt_contacts_rev_tok_1";
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      let contactName = "Alice";
      const contactsAdapter: ContactsLookupPort = {
        getAuthorizationStatus: async () => "authorized",
        requestAccess: async () => "authorized",
        loadContacts: async () => ({
          status: "authorized",
          contacts: [
            {
              externalId: "c_revert_1",
              displayName: contactName,
              phones: ["+15557770004"],
              emails: [],
            },
          ],
        }),
        getSettingsUrl: () =>
          "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
      };

      const adapters = createTestAdapters(userDir);
      const svc = await startTextingConnectorService({
        baseUrl: httpServer.url,
        personalToken: tok,
        chatDbPath: tempChatDb.dbPath,
        contactsAdapter,
        adapters,
        secretStore: adapters.secretStore,
        now: () => nowMs,
        watchChatDb: false,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      await svc.runtime!.drainNow();
      const countAfterInitial = server
        .getStoredEvents(instId)
        .filter((r) => r.event.kind === "identity.observed").length;
      expect(countAfterInitial).toBe(1);

      // Repeat requestContactsAccess() with unchanged contacts -> skipped cleanly, 0 409s
      nowMs += 10_000;
      await svc.requestContactsAccess();
      await svc.runtime!.drainNow();
      expect(
        server
          .getStoredEvents(instId)
          .filter((r) => r.event.kind === "identity.observed"),
      ).toHaveLength(1);
      expect(svc.store!.listQuarantinedEvents()).toEqual([]);

      // Contact name change Alice -> Bob -> Alice
      nowMs += 10_000;
      contactName = "Bob";
      await svc.refreshContacts();
      await svc.runtime!.drainNow();

      nowMs += 10_000;
      contactName = "Alice";
      await svc.refreshContacts();
      await svc.runtime!.drainNow();

      expect(svc.store!.listQuarantinedEvents()).toEqual([]);
      expect(svc.store!.getSpoolMetrics().failedBatchesCount).toBe(0);
      expect(svc.getUiState().lastError).toBeNull();

      const idEvents = server
        .getStoredEvents(instId)
        .map((r) => r.event)
        .filter((e) => e.kind === "identity.observed");
      expect(idEvents).toHaveLength(3);
      expect(
        idEvents.map((e) => (e.kind === "identity.observed" ? e.subject.displayName : null)),
      ).toEqual(["Alice", "Bob", "Alice"]);

      await svc.stop();
      db.close();
    } finally {
      await httpServer.close();
      tempChatDb.cleanup();
      try { fs.rmSync(userDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); } catch { /* ignore transient Windows EBUSY */ }
    }
  });
});
