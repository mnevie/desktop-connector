import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type {
  ConnectorPluginContext,
  ConnectorSnapshot,
  NormalizedIncomingEvent,
} from "@mnevie/connector-core";
import {
  assertValidConnectorSnapshot,
  assertValidIncomingFilterState,
  createTestPluginContext,
  runIncomingPluginConformance,
} from "@mnevie/connector-core/testing";
import { SanitizedDiagnosticsSnapshotSchema } from "@mnevie/connector-kit/diagnostics";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import appleMessagesDefault, {
  appleMessagesIncomingPlugin,
} from "../src/plugin.js";
import { unixMsToCocoaNanoseconds } from "../src/reader/chat-db-reader.js";
import type { AppleMessagesConfig } from "../src/types.js";
import {
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function makeContactsAdapter(
  status: "authorized" | "denied" | "not_determined" = "not_determined",
  contacts: Array<{ externalId: string; displayName: string; phones: string[]; emails: string[] }> = [],
): ContactsLookupPort {
  return {
    getAuthorizationStatus: async () => status,
    requestAccess: async () => status,
    loadContacts: async () => ({ status, contacts }),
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
    msgText: string | null;
    dateMs: number;
    isFromMe?: boolean;
    attachment?: {
      guid: string;
      filename: string;
      mimeType: string;
      transferName: string;
      totalBytes: number;
    };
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
      `INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments, item_type)
       VALUES (?, ?, ?, 'iMessage', ?, ?, ?, 0)`,
    )
    .run(
      params.msgGuid,
      params.msgText,
      handle.ROWID,
      dateCocoa,
      params.isFromMe ? 1 : 0,
      params.attachment ? 1 : 0,
    );
  const msgRowId = Number(msgRes.lastInsertRowid);
  db.prepare(
    "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
  ).run(chat.ROWID, msgRowId, dateCocoa);

  if (params.attachment) {
    const attRes = db
      .prepare(
        `INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes, is_sticker)
         VALUES (?, ?, ?, 'public.png', ?, ?, 0)`,
      )
      .run(
        params.attachment.guid,
        params.attachment.filename,
        params.attachment.mimeType,
        params.attachment.transferName,
        params.attachment.totalBytes,
      );
    db.prepare(
      "INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?, ?)",
    ).run(msgRowId, Number(attRes.lastInsertRowid));
  }

  return { chatRowId: chat.ROWID, msgRowId };
}

function makeMacContext(
  baseDir: string,
  config: AppleMessagesConfig,
): {
  context: ConnectorPluginContext<AppleMessagesConfig>;
  openSettingsCalls: string[];
  cleanup: () => void;
} {
  const handle = createTestPluginContext<AppleMessagesConfig>({
    connectorId: "apple-messages",
    baseDir,
    config,
  });
  const openSettingsCalls: string[] = [];
  const context: ConnectorPluginContext<AppleMessagesConfig> = {
    ...handle.context,
    platform: "macos",
    platformInfo: {
      ...handle.context.platformInfo,
      platform: "macos",
      kind: "macos",
    },
    permissions: {
      getSettingsUrl: handle.context.permissions.getSettingsUrl,
      openSettings: async (kind) => {
        openSettingsCalls.push(kind);
        return true;
      },
    },
  };
  return {
    context,
    openSettingsCalls,
    cleanup: () => handle.cleanup(),
  };
}

afterEach(async () => {
  vi.restoreAllMocks();
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("@mnevie/incoming-apple-messages plugin", () => {
  it("passes the @mnevie/connector-core IncomingPluginConformance suite", async () => {
    expect(appleMessagesDefault).toBe(appleMessagesIncomingPlugin);
    await runIncomingPluginConformance({
      plugin: appleMessagesIncomingPlugin,
      config: {
        autoStartSync: false,
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
      },
      sampleAction: {
        actionId: "set_sync_settings",
        payload: { mode: "live" },
      },
    });
  });

  it("emits NormalizedIncomingEvents, scrubs local exclusions to metadata-only, and enforces lazy per-chat attachments", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-am-plugin-"));
    tempDirs.push(baseDir);
    const tempChatDb = createTempChatDbPath("mnevie-am-db-");
    cleanups.push(tempChatDb.cleanup);
    const attRoot = path.join(baseDir, "Attachments");
    const attSub = path.join(attRoot, "01");
    fs.mkdirSync(attSub, { recursive: true });
    const pngBytes = Buffer.concat([
      Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
      Buffer.from("sample-png", "utf8"),
    ]);
    fs.writeFileSync(path.join(attSub, "img1.png"), pngBytes);
    fs.writeFileSync(path.join(attSub, "img2.png"), pngBytes);

    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    cleanups.push(() => {
      db.close();
    });

    const includedGuid = "iMessage;-;+15552345678";
    const excludedGuid = "iMessage;+;chat_excl_1";
    const attChatGuid = "iMessage;-;+15558889999";

    seedChatAndMessage(db, {
      chatGuid: includedGuid,
      chatIdentifier: "+15552345678",
      chatStyle: 45,
      handleIdStr: "+15552345678",
      msgGuid: "msg-pre-1",
      msgText: "Historical message",
      dateMs: nowMs - 2 * 86_400_000,
    });
    seedChatAndMessage(db, {
      chatGuid: excludedGuid,
      chatIdentifier: "chat_excl_1",
      chatStyle: 43,
      chatTitle: "Private Group",
      handleIdStr: "+15559876543",
      msgGuid: "msg-excl-pre",
      msgText: "Excluded body",
      dateMs: nowMs - 60_000,
    });
    seedChatAndMessage(db, {
      chatGuid: attChatGuid,
      chatIdentifier: "+15558889999",
      chatStyle: 45,
      handleIdStr: "+15558889999",
      msgGuid: "msg-att-pre",
      msgText: "Before live",
      dateMs: nowMs - 30_000,
    });

    const macCtx = makeMacContext(path.join(baseDir, "plugin"), {
      autoStartSync: true,
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      chatDbPath: tempChatDb.dbPath,
      attachmentsRootDir: attRoot,
      contactsAdapter: makeContactsAdapter("authorized", [
        {
          externalId: "c1",
          displayName: "Alex Rivera",
          phones: ["+15552345678"],
          emails: [],
        },
      ]),
      checkFullDiskAccessImpl: () => ({ ok: true, status: "granted" }),
      now: () => nowMs,
    });
    cleanups.push(macCtx.cleanup);

    const instance = await appleMessagesIncomingPlugin.create(macCtx.context);
    cleanups.push(() => instance.stop());

    const emitted: NormalizedIncomingEvent[] = [];
    const unsubEvents = instance.onEvents((batch) => {
      emitted.push(...batch);
    });
    const stateSnapshots: ConnectorSnapshot[] = [];
    const unsubState = instance.onStateChanged((snap) => {
      stateSnapshots.push(assertValidConnectorSnapshot(snap));
    });

    await instance.start();

    const snap1 = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(snap1.status).toBe("connected");
    expect(snap1.statusLabel).toBe("Connected");

    // Verify contacts identity.observed and account.profile + conversation.upserted emitted
    expect(emitted.every((e) => e.sourceId === "apple-messages")).toBe(true);
    expect(
      emitted.some(
        (e) =>
          e.event.kind === "identity.observed" &&
          e.event.source === "address_book" &&
          e.event.subject.displayName === "Alex Rivera",
      ),
    ).toBe(true);

    // Verify filter state & exclude chat_excl_1
    const filterBefore = assertValidIncomingFilterState(instance.filters!.getFilterState());
    expect(filterBefore.filterMode).toBe("opt_out");
    expect(filterBefore.chats).toHaveLength(3);
    expect(filterBefore.chats.every((c) => c.attachmentsEnabled === false)).toBe(true);

    const countBeforeExcl = emitted.length;
    await instance.filters!.toggleChatExcluded(excludedGuid, true);
    const exclBatch = emitted.slice(countBeforeExcl);
    expect(exclBatch).toHaveLength(1);
    expect(exclBatch[0]!.event).toMatchObject({
      kind: "conversation.upserted",
      conversation: { externalId: excludedGuid, type: "group" },
      excluded: true,
    });

    // Enable attachments ONLY on attChatGuid (includedGuid remains attachments OFF)
    await instance.filters!.toggleChatAttachments(attChatGuid, true);
    await expect(instance.filters!.toggleChatAttachments(excludedGuid, true)).rejects.toThrow(
      /excluded/i,
    );

    // Seed live messages: 1 in includedGuid (attachments OFF), 1 in excludedGuid (excluded), 1 in attChatGuid (attachments ON)
    nowMs += 5_000;
    seedChatAndMessage(db, {
      chatGuid: includedGuid,
      chatIdentifier: "+15552345678",
      chatStyle: 45,
      handleIdStr: "+15552345678",
      msgGuid: "msg-live-no-att",
      msgText: "Photo with attachments OFF",
      dateMs: nowMs,
      attachment: {
        guid: "att-guid-off",
        filename: "~/Library/Messages/Attachments/01/img1.png",
        mimeType: "image/png",
        transferName: "img1.png",
        totalBytes: pngBytes.byteLength,
      },
    });
    seedChatAndMessage(db, {
      chatGuid: excludedGuid,
      chatIdentifier: "chat_excl_1",
      chatStyle: 43,
      handleIdStr: "+15559876543",
      msgGuid: "msg-live-excl",
      msgText: "Should never be emitted",
      dateMs: nowMs,
    });
    seedChatAndMessage(db, {
      chatGuid: attChatGuid,
      chatIdentifier: "+15558889999",
      chatStyle: 45,
      handleIdStr: "+15558889999",
      msgGuid: "msg-live-with-att",
      msgText: "Photo with attachments ON",
      dateMs: nowMs,
      attachment: {
        guid: "att-guid-on",
        filename: "~/Library/Messages/Attachments/01/img2.png",
        mimeType: "image/png",
        transferName: "img2.png",
        totalBytes: pngBytes.byteLength,
      },
    });

    const readSpy = vi.spyOn(fs.promises, "readFile");
    const countBeforeSync = emitted.length;
    const syncRes = await instance.invokeAction("sync_now");
    expect(syncRes.ok).toBe(true);

    // Neither incoming sync nor unopted chats should read attachment bytes from disk!
    expect(readSpy).not.toHaveBeenCalled();

    const liveBatch = emitted.slice(countBeforeSync);
    expect(
      liveBatch.some((e) => e.event.sourceEventId === "msg-live-excl"),
    ).toBe(false);

    const noAttEvent = liveBatch.find((e) => e.event.sourceEventId === "msg-live-no-att");
    expect(noAttEvent).toBeDefined();
    expect(noAttEvent!.attachments).toBeUndefined();

    const withAttEvent = liveBatch.find((e) => e.event.sourceEventId === "msg-live-with-att");
    expect(withAttEvent).toBeDefined();
    expect(withAttEvent!.attachments).toHaveLength(1);
    expect(withAttEvent!.attachments![0]!.attachmentId).toBe("att-guid-on");
    expect(readSpy).not.toHaveBeenCalled();

    // Now invoke readBytes() lazily as Outgoing would:
    const lazyBytes = await withAttEvent!.attachments![0]!.readBytes();
    expect(readSpy).toHaveBeenCalledTimes(1);
    expect(Buffer.from(lazyBytes)).toEqual(pngBytes);

    // Dynamic read-time checks: pausing or disabling/excluding chat rejects readBytes() without disk I/O
    expect((await instance.invokeAction("pause")).ok).toBe(true);
    await expect(withAttEvent!.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "attachment_paused",
    });
    expect(readSpy).toHaveBeenCalledTimes(1);
    expect((await instance.invokeAction("resume")).ok).toBe(true);

    await instance.filters!.toggleChatAttachments(attChatGuid, false);
    await expect(withAttEvent!.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "attachment_disabled",
    });
    expect(readSpy).toHaveBeenCalledTimes(1);

    await instance.filters!.toggleChatAttachments(attChatGuid, true);
    expect(Buffer.from(await withAttEvent!.attachments![0]!.readBytes())).toEqual(pngBytes);
    expect(readSpy).toHaveBeenCalledTimes(2);

    // Test backfill mode via set_sync_settings
    const beforeBackfill = emitted.length;
    const setRes = await instance.invokeAction("set_sync_settings", {
      mode: "backfill",
      backfillDays: "3",
    });
    expect(setRes).toEqual({ ok: true, data: { mode: "backfill", backfillDays: 3 } });
    const backfillEvents = emitted.slice(beforeBackfill).map((e) => e.event);
    expect(backfillEvents[0]?.kind).toBe("history.started");
    expect(backfillEvents[backfillEvents.length - 1]?.kind).toBe("history.completed");
    expect(backfillEvents.some((e) => e.sourceEventId === "msg-pre-1")).toBe(true);
    expect(backfillEvents.some((e) => e.sourceEventId === "msg-excl-pre")).toBe(false);

    // Test edit & resync_now
    nowMs += 5_000;
    db.prepare("UPDATE message SET text = ?, date_edited = ? WHERE guid = ?").run(
      "Edited live message",
      unixMsToCocoaNanoseconds(nowMs),
      "msg-live-no-att",
    );
    const beforeResync = emitted.length;
    expect((await instance.invokeAction("resync_now")).ok).toBe(true);
    const resyncEvents = emitted.slice(beforeResync).map((e) => e.event);
    expect(
      resyncEvents.some(
        (e) =>
          e.kind === "message.edited" &&
          e.targetSourceEventId === "msg-live-no-att" &&
          e.message.text === "Edited live message",
      ),
    ).toBe(true);

    // Test exportDiagnostics
    const diag = await instance.exportDiagnostics!();
    SanitizedDiagnosticsSnapshotSchema.parse(diag);
    expect(diag.counters.uploadedEvents).toBeGreaterThan(0);

    // Test stop() cleanup & lazy handle rejection post-stop
    unsubEvents();
    unsubState();
    const stateCountAtStop = stateSnapshots.length;
    await instance.stop();
    await instance.stop();
    expect(stateSnapshots.length).toBe(stateCountAtStop);

    await expect(withAttEvent!.attachments![0]!.readBytes()).rejects.toMatchObject({
      code: "attachment_source_stopped",
    });
  });

  it("handles FDA denial/recovery, contacts actions, pause/resume, and invalid action payloads cleanly", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-am-actions-"));
    tempDirs.push(baseDir);
    const tempChatDb = createTempChatDbPath("mnevie-am-fda-db-");
    cleanups.push(tempChatDb.cleanup);
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    cleanups.push(() => {
      db.close();
    });

    let allowFda = false;
    let contactsStatus: "not_determined" | "authorized" = "not_determined";

    const macCtx = makeMacContext(path.join(baseDir, "plugin"), {
      autoStartSync: true,
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      chatDbPath: tempChatDb.dbPath,
      checkFullDiskAccessImpl: () =>
        allowFda
          ? { ok: true, status: "granted" }
          : {
              ok: false,
              status: "full_disk_access_denied",
              errorCode: "full_disk_access_denied",
              settingsUrl:
                "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
              message: "Denied",
            },
      contactsAdapter: {
        getAuthorizationStatus: async () => contactsStatus,
        requestAccess: async () => {
          contactsStatus = "authorized";
          return "authorized";
        },
        loadContacts: async () => ({
          status: contactsStatus,
          contacts:
            contactsStatus === "authorized"
              ? [{ externalId: "c1", displayName: "Sam", phones: ["+15550002222"], emails: [] }]
              : [],
        }),
        getSettingsUrl: () =>
          "x-apple.systempreferences:com.apple.preference.security?Privacy_Contacts",
      },
    });
    cleanups.push(macCtx.cleanup);

    const instance = await appleMessagesIncomingPlugin.create(macCtx.context);
    cleanups.push(() => instance.stop());

    await instance.start();
    const deniedSnap = assertValidConnectorSnapshot(instance.getSnapshot());
    expect(deniedSnap.status).toBe("requires_reconnect");
    expect(deniedSnap.statusLabel).toBe("Needs Full Disk Access");

    // Open privacy settings actions
    expect((await instance.invokeAction("open_fda_settings")).ok).toBe(true);
    expect((await instance.invokeAction("open_contacts_settings")).ok).toBe(true);
    expect(macCtx.openSettingsCalls).toEqual(["full_disk_access", "contacts"]);

    // Grant FDA & probe
    allowFda = true;
    const probeRes = await instance.invokeAction("probe_fda");
    expect(probeRes).toEqual({
      ok: true,
      data: { fdaStatus: "granted", schemaSupported: true },
    });
    expect(instance.getSnapshot().status).toBe("connected");

    // Contacts actions
    const reqRes = await instance.invokeAction("request_contacts");
    expect(reqRes).toEqual({
      ok: true,
      data: { contactsStatus: "authorized", contactsCount: 1 },
    });
    const refreshContactsRes = await instance.invokeAction("refresh_contacts");
    expect(refreshContactsRes.ok).toBe(true);
    const skipRes = await instance.invokeAction("skip_contacts");
    expect(skipRes).toEqual({ ok: true, data: { contactsStatus: "skipped" } });

    // Pause / resume
    expect((await instance.invokeAction("pause")).ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("paused");
    expect((await instance.invokeAction("resume")).ok).toBe(true);
    expect(instance.getSnapshot().status).toBe("connected");

    // Invalid sync settings
    const badSync = await instance.invokeAction("set_sync_settings", {
      mode: "backfill",
      backfillDays: 99,
    });
    expect(badSync.ok).toBe(false);
    expect(badSync.errorCode).toBe("invalid_sync_settings");
  });

  it("enforces local opt_in mode by dropping un-included chats and emitting once included", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-am-optin-"));
    tempDirs.push(baseDir);
    const tempChatDb = createTempChatDbPath("mnevie-am-optin-db-");
    cleanups.push(tempChatDb.cleanup);

    let nowMs = Date.parse("2026-12-01T12:00:00.000Z");
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    cleanups.push(() => {
      db.close();
    });

    const chatAllowed = "iMessage;-;+15551110001";
    const chatDropped = "iMessage;-;+15551110002";

    seedChatAndMessage(db, {
      chatGuid: chatAllowed,
      chatIdentifier: "+15551110001",
      chatStyle: 45,
      handleIdStr: "+15551110001",
      msgGuid: "optin-pre-1",
      msgText: "Initial allowed",
      dateMs: nowMs - 10_000,
    });
    seedChatAndMessage(db, {
      chatGuid: chatDropped,
      chatIdentifier: "+15551110002",
      chatStyle: 45,
      handleIdStr: "+15551110002",
      msgGuid: "optin-pre-2",
      msgText: "Initial dropped",
      dateMs: nowMs - 10_000,
    });

    const macCtx = makeMacContext(path.join(baseDir, "plugin"), {
      autoStartSync: true,
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter: makeContactsAdapter("not_determined"),
      checkFullDiskAccessImpl: () => ({ ok: true, status: "granted" }),
      now: () => nowMs,
    });
    cleanups.push(macCtx.cleanup);

    const instance = await appleMessagesIncomingPlugin.create(macCtx.context);
    cleanups.push(() => instance.stop());

    const emitted: NormalizedIncomingEvent[] = [];
    instance.onEvents((batch) => {
      emitted.push(...batch);
    });

    await instance.start();
    await instance.filters!.setFilterMode("opt_in");
    await instance.filters!.toggleChatExcluded(chatAllowed, false);

    const filterState = assertValidIncomingFilterState(instance.filters!.getFilterState());
    expect(filterState.filterMode).toBe("opt_in");
    expect(filterState.includedCount).toBe(1);
    expect(filterState.excludedCount).toBe(1);

    nowMs += 5_000;
    seedChatAndMessage(db, {
      chatGuid: chatAllowed,
      chatIdentifier: "+15551110001",
      chatStyle: 45,
      handleIdStr: "+15551110001",
      msgGuid: "optin-live-keep",
      msgText: "Allowed in opt_in",
      dateMs: nowMs,
    });
    seedChatAndMessage(db, {
      chatGuid: chatDropped,
      chatIdentifier: "+15551110002",
      chatStyle: 45,
      handleIdStr: "+15551110002",
      msgGuid: "optin-live-drop",
      msgText: "Dropped in opt_in",
      dateMs: nowMs,
    });

    const beforeSync = emitted.length;
    expect((await instance.invokeAction("sync_now")).ok).toBe(true);
    const liveEvents = emitted.slice(beforeSync).map((e) => e.event);
    expect(liveEvents.some((e) => e.sourceEventId === "optin-live-keep")).toBe(true);
    expect(liveEvents.some((e) => e.sourceEventId === "optin-live-drop")).toBe(false);
  });
});
