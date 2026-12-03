import crypto from "node:crypto";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  SanitizedDiagnosticsSnapshotSchema,
  hasSevenOrMoreDigits,
} from "@mnevie/connector-kit/diagnostics";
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
import { IngestionApiClientError } from "@mnevie/ingestion-client";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import {
  TextingToIngestMapper,
  createLiveSyncWindow,
  extractTextingAttachmentDescriptors,
} from "../src/mapper/texting-to-ingest.js";
import {
  LocalAttachmentError,
  detectSupportedMimeTypeFromBytes,
  resolveLocalAttachmentPath,
  resolveTextingEventAttachments,
} from "../src/media/texting-attachment-uploader.js";
import {
  TEXTING_CONNECTOR_VERSION,
  startTextingConnectorService,
} from "../src/runtime/texting-connector-service.js";
import { unixMsToCocoaNanoseconds } from "../src/reader/chat-db-reader.js";
import {
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function createTestAdapters(baseDir: string): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore: createInMemorySecretStore(),
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter(),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

function makeNoContactsAdapter(status: "authorized" | "denied" = "denied"): ContactsLookupPort {
  return {
    getAuthorizationStatus: async () => status,
    requestAccess: async () => status,
    loadContacts: async () => ({ status, contacts: [] }),
    getSettingsUrl: () => null,
  };
}

function makePngBytes(label: string): Buffer {
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    Buffer.from(label, "utf8"),
  ]);
}

function makePdfBytes(label: string): Buffer {
  return Buffer.from(`%PDF-1.7\n%${label}\n`, "utf8");
}

function makeJpegBytes(label: string): Buffer {
  return Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe0]), Buffer.from(label, "utf8")]);
}

function makeWebpBytes(): Buffer {
  return Buffer.from([
    0x52, 0x49, 0x46, 0x46, 0x10, 0x00, 0x00, 0x00,
    0x57, 0x45, 0x42, 0x50, 0x56, 0x50, 0x38, 0x20,
  ]);
}

function makeHeicBytes(brand = "heic"): Buffer {
  return Buffer.concat([
    Buffer.from([0x00, 0x00, 0x00, 0x18]),
    Buffer.from("ftyp", "ascii"),
    Buffer.from(brand, "ascii"),
    Buffer.from("heic-payload", "utf8"),
  ]);
}

function makeIcsBytes(): Buffer {
  return Buffer.from(
    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nSUMMARY:Sync\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
    "utf8",
  );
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

describe("Texting D15 Attachment Upload Pipeline", () => {
  it("enforces strict path containment, ~ expansion, prefix escape rejection, and runtime symlink escape blocking", () => {
    const rootParent = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-att-root-"));
    tempDirs.push(rootParent);
    const attachmentsRoot = path.join(rootParent, "Attachments");
    const evilSiblingRoot = path.join(rootParent, "AttachmentsEvil");
    const nestedDir = path.join(attachmentsRoot, "ab", "cd", "ATT-1");
    fs.mkdirSync(nestedDir, { recursive: true });
    fs.mkdirSync(evilSiblingRoot, { recursive: true });

    const validFile = path.join(nestedDir, "photo.png");
    fs.writeFileSync(validFile, makePngBytes("contained"));
    const evilSiblingFile = path.join(evilSiblingRoot, "leak.png");
    fs.writeFileSync(evilSiblingFile, makePngBytes("sibling-leak"));
    const parentSecretFile = path.join(rootParent, "chat.db");
    fs.writeFileSync(parentSecretFile, "secret");

    // Runtime symlink inside Attachments pointing outside root (cleaned up in afterEach)
    const escapeLink = path.join(nestedDir, "escape-link.png");
    fs.symlinkSync(evilSiblingFile, escapeLink);

    // 1. Valid ~/Library/Messages/Attachments/... path
    const okTilde = resolveLocalAttachmentPath(
      "~/Library/Messages/Attachments/ab/cd/ATT-1/photo.png",
      attachmentsRoot,
    );
    expect(okTilde.realTarget).toBe(fs.realpathSync(validFile));
    expect(okTilde.stat.isFile()).toBe(true);

    // 2. Valid relative path inside root
    const okRel = resolveLocalAttachmentPath("ab/cd/ATT-1/photo.png", attachmentsRoot);
    expect(okRel.realTarget).toBe(fs.realpathSync(validFile));

    // 3. Reject missing/NUL/empty
    expect(() => resolveLocalAttachmentPath(null, attachmentsRoot)).toThrowError(
      LocalAttachmentError,
    );
    expect(() => resolveLocalAttachmentPath("a\0b.png", attachmentsRoot)).toThrowError(
      /invalid NUL/i,
    );

    // 4. Reject .. traversal
    expect(() =>
      resolveLocalAttachmentPath("~/Library/Messages/Attachments/../../../etc/passwd", attachmentsRoot),
    ).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );
    expect(() => resolveLocalAttachmentPath("../chat.db", attachmentsRoot)).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );

    // 5. Reject sibling prefix escape (/AttachmentsEvil)
    expect(() => resolveLocalAttachmentPath(evilSiblingFile, attachmentsRoot)).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );

    // 6. Reject absolute outside path and ~/ outside Attachments
    expect(() => resolveLocalAttachmentPath("/etc/passwd", attachmentsRoot)).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );
    expect(() => resolveLocalAttachmentPath("~/Desktop/secret.png", attachmentsRoot)).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );

    // 7. Reject symlink escaping root
    expect(() =>
      resolveLocalAttachmentPath(
        "~/Library/Messages/Attachments/ab/cd/ATT-1/escape-link.png",
        attachmentsRoot,
      ),
    ).toThrowError(
      expect.objectContaining({ code: "attachment_path_outside_root" }),
    );

    // 8. Reject directory and missing file
    expect(() =>
      resolveLocalAttachmentPath("~/Library/Messages/Attachments/ab/cd/ATT-1", attachmentsRoot),
    ).toThrowError(expect.objectContaining({ code: "attachment_not_a_file" }));
    expect(() =>
      resolveLocalAttachmentPath("~/Library/Messages/Attachments/ab/cd/ATT-1/missing.png", attachmentsRoot),
    ).toThrowError(expect.objectContaining({ code: "attachment_not_found" }));
  });

  it("detects supported magic bytes when mimeType is absent and rejects unsupported/spoofed payloads", () => {
    expect(detectSupportedMimeTypeFromBytes(makePdfBytes("doc"))).toBe("application/pdf");
    expect(detectSupportedMimeTypeFromBytes(makePngBytes("png"))).toBe("image/png");
    expect(detectSupportedMimeTypeFromBytes(makeJpegBytes("jpg"))).toBe("image/jpeg");
    expect(detectSupportedMimeTypeFromBytes(makeWebpBytes())).toBe("image/webp");
    expect(detectSupportedMimeTypeFromBytes(makeHeicBytes("heic"))).toBe("image/heic");
    expect(detectSupportedMimeTypeFromBytes(makeHeicBytes("mif1"))).toBe("image/heic");
    expect(detectSupportedMimeTypeFromBytes(makeIcsBytes())).toBe("text/calendar");

    // Spoofed/unsupported bytes (MZ exe, NUL byte in ICS, truncated)
    expect(detectSupportedMimeTypeFromBytes(Buffer.from("MZ\x90\x00exe"))).toBeUndefined();
    expect(
      detectSupportedMimeTypeFromBytes(Buffer.from("BEGIN:VCALENDAR\0END:VCALENDAR", "utf8")),
    ).toBeUndefined();
  });

  it("enforces size-before-MIME (413/payload_too_large before readFile & MIME check), 0-byte empty_file, and zero fs I/O for non-opted chats", async () => {
    const rootDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-size-mime-"));
    tempDirs.push(rootDir);
    const attDir = path.join(rootDir, "ab");
    fs.mkdirSync(attDir, { recursive: true });

    const oversizedMp4 = path.join(attDir, "huge-video.mp4");
    fs.writeFileSync(oversizedMp4, Buffer.alloc(0));
    fs.truncateSync(oversizedMp4, 25 * 1024 * 1024 + 10);

    const emptyPng = path.join(attDir, "empty.png");
    fs.writeFileSync(emptyPng, Buffer.alloc(0));

    const nonOptedPng = path.join(attDir, "non-opted.png");
    fs.writeFileSync(nonOptedPng, makePngBytes("should-never-be-read"));

    const readFileSpy = vi.spyOn(fs.promises, "readFile");
    const statSpy = vi.spyOn(fs, "statSync");
    const createMediaUpload = vi.fn();

    const nowMs = Date.parse("2026-12-01T15:00:00.000Z");
    const mapper = new TextingToIngestMapper({
      now: () => nowMs,
      syncWindow: createLiveSyncWindow(new Date(nowMs - 60_000)),
      policy: {
        attachmentsEnabledConversationIds: ["iMessage;-;+15551110001"],
      },
    });

    const optedRow = {
      rowId: 101,
      guid: "MSG-SIZE-MIME-1",
      text: "Check these",
      decodedAttributedBody: null,
      resolvedText: "Check these",
      handleId: 1,
      service: "iMessage",
      dateCocoa: unixMsToCocoaNanoseconds(nowMs),
      occurredAtIso: new Date(nowMs).toISOString(),
      dateEditedCocoa: 0,
      editedAtIso: null,
      dateRetractedCocoa: 0,
      retractedAtIso: null,
      isFromMe: false,
      associatedMessageGuid: null,
      associatedMessageType: 0,
      associatedMessageEmoji: null,
      threadOriginatorGuid: null,
      replyToGuid: null,
      dateReadCocoa: 0,
      dateDeliveredCocoa: 0,
      cacheHasAttachments: true,
      itemType: 0,
      groupActionType: 0,
      destinationCallerId: null,
      account: null,
      chatRowId: 1,
      chatGuid: "iMessage;-;+15551110001",
      chatIdentifier: "+15551110001",
      chatServiceName: "iMessage",
      chatDisplayName: null,
      chatStyle: 45,
      chatGroupId: null,
      chatLastAddressedHandle: null,
      chatAccountLogin: null,
      handleIdentifier: "+15551110001",
      handleService: "iMessage",
      handleUncanonicalizedId: null,
      handleCountry: null,
      attachments: [
        {
          messageRowId: 101,
          rowId: 1,
          guid: "ATT-HUGE-MP4",
          filename: "~/Library/Messages/Attachments/ab/huge-video.mp4",
          mimeType: "video/mp4",
          uti: "public.mpeg-4",
          transferName: "huge-video.mp4",
          totalBytes: 25 * 1024 * 1024 + 10,
          isSticker: false,
        },
        {
          messageRowId: 101,
          rowId: 2,
          guid: "ATT-EMPTY-PNG",
          filename: "~/Library/Messages/Attachments/ab/empty.png",
          mimeType: "image/png",
          uti: "public.png",
          transferName: "empty.png",
          totalBytes: 0,
          isSticker: false,
        },
      ],
    };

    const nonOptedRow = {
      ...optedRow,
      rowId: 102,
      guid: "MSG-NON-OPTED-1",
      chatRowId: 2,
      chatGuid: "iMessage;-;+15552220002",
      chatIdentifier: "+15552220002",
      handleIdentifier: "+15552220002",
      attachments: [
        {
          messageRowId: 102,
          rowId: 3,
          guid: "ATT-NON-OPTED",
          filename: "~/Library/Messages/Attachments/ab/non-opted.png",
          mimeType: "image/png",
          uti: "public.png",
          transferName: "non-opted.png",
          totalBytes: 25,
          isSticker: false,
        },
      ],
    };

    const events = [
      ...mapper.mapMessageRow(nonOptedRow),
      ...mapper.mapMessageRow(optedRow),
    ];
    expect(events).toHaveLength(2);
    const errorCodes: string[] = [];

    // 1. Non-opted only: zero statSync, zero readFile, zero createMediaUpload
    const nonOptedEvents = mapper.mapMessageRow(nonOptedRow);
    const nonOptedDescs = extractTextingAttachmentDescriptors([nonOptedRow], nonOptedEvents);
    const nonOptedRes = await resolveTextingEventAttachments(nonOptedEvents, nonOptedDescs, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: { createMediaUpload },
      handleApiError: async () => ({ handled: false, action: "none" }),
      onAttachmentError: (code) => errorCodes.push(code),
    });
    expect(nonOptedRes.aborted).toBe(false);
    expect(statSpy).not.toHaveBeenCalled();
    expect(readFileSpy).not.toHaveBeenCalled();
    expect(createMediaUpload).not.toHaveBeenCalled();
    const nonOptedCreated = nonOptedRes.events[0] as {
      message: { attachments?: Array<Record<string, unknown>> };
    };
    expect(nonOptedCreated.message.attachments?.[0]).toEqual({
      kind: "image",
      uploaded: false,
      mimeType: "image/png",
      fileName: "non-opted.png",
      sizeBytes: 25,
    });
    expect(nonOptedCreated.message.attachments?.[0]?.mediaRef).toBeUndefined();
    expect(nonOptedCreated.message.attachments?.[0]?.sha256).toBeUndefined();

    // 2. Opted chat with oversized mp4 + empty png: payload_too_large BEFORE MIME, zero readFile
    const optedEvents = mapper.mapMessageRow(optedRow);
    const optedDescs = extractTextingAttachmentDescriptors([optedRow], optedEvents);
    const optedRes = await resolveTextingEventAttachments(optedEvents, optedDescs, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: { createMediaUpload },
      handleApiError: async () => ({ handled: false, action: "none" }),
      onAttachmentError: (code) => errorCodes.push(code),
    });
    expect(optedRes.aborted).toBe(false);
    expect(errorCodes).toEqual(["payload_too_large", "empty_file"]);
    expect(readFileSpy).not.toHaveBeenCalled();
    expect(createMediaUpload).not.toHaveBeenCalled();
  });

  it("uploads opted-in attachments end-to-end across live, edit, backfill, magic-byte fallback, heif->heic, PUT headers-only, and causal ingestChain order", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-d15-e2e-"));
    tempDirs.push(baseDir);
    const attRoot = path.join(baseDir, "Attachments");
    const attSub = path.join(attRoot, "11", "22", "ATT-LIVE");
    fs.mkdirSync(attSub, { recursive: true });

    const heifBytes = makeHeicBytes("heic");
    const pngBytes = makePngBytes("magic-no-mime");
    const pdfBytes = makePdfBytes("edited-doc");
    const icsBytes = makeIcsBytes();

    fs.writeFileSync(path.join(attSub, "photo.heic"), heifBytes);
    fs.writeFileSync(path.join(attSub, "unknown-ext.bin"), pngBytes);
    fs.writeFileSync(path.join(attSub, "edited.pdf"), pdfBytes);
    fs.writeFileSync(path.join(attSub, "invite.ics"), icsBytes);

    const tempChatDb = createTempChatDbPath("mnevie-txt-d15-db-");
    cleanups.push(tempChatDb.cleanup);
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    cleanups.push(() => {
      db.close();
    });

    const nowMs = Date.parse("2026-12-01T16:00:00.000Z");
    const optedChatGuid = "iMessage;-;+15551112222";
    const nonOptedChatGuid = "iMessage;-;+15553334444";
    const excludedChatGuid = "iMessage;+;chat999";

    db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run("+15551112222", "iMessage");
    db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run("+15553334444", "iMessage");

    db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, account_login) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(optedChatGuid, 45, "+15551112222", "iMessage", null, "p:+15550001111");
    db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
    ).run(nonOptedChatGuid, 45, "+15553334444", "iMessage", null);
    db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
    ).run(excludedChatGuid, 43, "chat999", "iMessage", "Excluded Chat");

    db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (1, 1), (2, 2), (3, 1)").run();

    // Seed 1 historical message with attachment for backfill test
    const backfillDateCocoa = unixMsToCocoaNanoseconds(nowMs - 3_600_000);
    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("HIST-ICS-1", "Calendar invite", 1, "iMessage", backfillDateCocoa, 0, 1);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 1, ?)").run(
      backfillDateCocoa,
    );
    db.prepare(
      "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(
      "ATT-HIST-ICS",
      "~/Library/Messages/Attachments/11/22/ATT-LIVE/invite.ics",
      "text/calendar",
      "com.apple.ical.ics",
      "invite.ics",
      icsBytes.byteLength,
    );
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (1, 1)").run();

    const server = new InMemoryIngestionMockServer();
    const instId = "inst_txt_d15_1";
    const bearer = ["test", "txt", "d15", "tok01"].join("_");
    server.seedInstallation({
      installationId: instId,
      provider: "imessage",
      captureEnabled: true,
      generation: 1,
      minClientVersion: TEXTING_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [excludedChatGuid],
      attachmentsEnabledConversationIds: [optedChatGuid],
      status: "connected",
    });
    server.seedToken({
      token: bearer,
      installationId: instId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const mediaUploadGrants: Array<Record<string, unknown>> = [];
    const putRequests: Array<{
      url: string;
      hasAuthorization: boolean;
      headers: Record<string, string>;
      bodyLen: number;
    }> = [];

    let releaseSlowGrant!: () => void;
    const slowGrantGate = new Promise<void>((resolve) => {
      releaseSlowGrant = resolve;
    });
    let grantFirstSlowOnce = true;

    const adapters = createTestAdapters(baseDir);
    const svc = await startTextingConnectorService({
      adapters,
      secretStore: adapters.secretStore,
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      chatDbPath: tempChatDb.dbPath,
      attachmentsRootDir: attRoot,
      contactsAdapter: makeNoContactsAdapter("denied"),
      now: () => nowMs,
      syncWindow: {
        mode: "backfill",
        fromAt: new Date(nowMs - 86_400_000),
        toAt: new Date(nowMs + 86_400_000),
        reason: "initial_catchup",
      },
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.startsWith("https://storage.googleapis.test/upload/")) {
          const reqHeaders = new Headers(init?.headers);
          const headersObj: Record<string, string> = {};
          reqHeaders.forEach((v, k) => {
            headersObj[k.toLowerCase()] = v;
          });
          const bodyLen = init?.body ? Buffer.from(init.body as Uint8Array).byteLength : 0;
          putRequests.push({
            url,
            hasAuthorization: reqHeaders.has("authorization"),
            headers: headersObj,
            bodyLen,
          });
          return new Response("", { status: 200 });
        }
        if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
          const parsedBody = JSON.parse(String(init.body ?? "{}")) as Record<string, unknown>;
          if (parsedBody.fileName === "photo.heic" && grantFirstSlowOnce) {
            grantFirstSlowOnce = false;
            await slowGrantGate;
          }
          mediaUploadGrants.push(parsedBody);
          const ref = `med_txt_${mediaUploadGrants.length}`;
          return new Response(
            JSON.stringify({
              mediaRef: ref,
              uploadUrl: `https://storage.googleapis.test/upload/${ref}`,
              expiresAt: new Date(nowMs + 600_000).toISOString(),
              headers: {
                "Content-Type": String(parsedBody.mimeType ?? "application/octet-stream"),
                "x-goog-content-length-range": `0,${String(parsedBody.sizeBytes ?? 0)}`,
              },
              maxBytes: 25 * 1024 * 1024,
            }),
            { status: 201, headers: { "Content-Type": "application/json" } },
          );
        }
        return await server.handleRequest(new Request(input, init));
      },
    });
    cleanups.push(() => svc.stop());

    // Initial backfill resolved and spooled the .ics attachment
    expect(mediaUploadGrants).toHaveLength(1);
    expect(mediaUploadGrants[0]?.mimeType).toBe("text/calendar");

    // Insert 2 live messages: (1) slow HEIF attachment in opted chat, (2) fast text in opted chat,
    // plus (3) non-opted attachment, (4) excluded attachment, (5) NULL-mime magic-byte PNG attachment
    const tLive1 = unixMsToCocoaNanoseconds(nowMs + 10_000);
    const tLive2 = unixMsToCocoaNanoseconds(nowMs + 11_000);
    const tNonOpted = unixMsToCocoaNanoseconds(nowMs + 12_000);
    const tExcl = unixMsToCocoaNanoseconds(nowMs + 13_000);
    const tMagic = unixMsToCocoaNanoseconds(nowMs + 14_000);

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("LIVE-SLOW-HEIF", "Look at this HEIF", 1, "iMessage", tLive1, 0, 1);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 2, ?)").run(tLive1);
    db.prepare(
      "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(
      "ATT-LIVE-HEIF",
      "~/Library/Messages/Attachments/11/22/ATT-LIVE/photo.heic",
      "Image/HEIF; charset=utf-8",
      "public.heif",
      "photo.heic",
      heifBytes.byteLength,
    );
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (2, 2)").run();

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
    ).run("LIVE-FAST-TEXT", "Following up", 1, "iMessage", tLive2, 0);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 3, ?)").run(tLive2);

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("LIVE-NON-OPTED", "Non opted photo", 2, "iMessage", tNonOpted, 0, 1);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (2, 4, ?)").run(tNonOpted);
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (4, 2)").run();

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("LIVE-EXCLUDED", "Excluded photo", 1, "iMessage", tExcl, 0, 1);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (3, 5, ?)").run(tExcl);
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (5, 2)").run();

    db.prepare(
      "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, cache_has_attachments) VALUES (?, ?, ?, ?, ?, ?, ?)",
    ).run("LIVE-MAGIC-PNG", "No mime column", 1, "iMessage", tMagic, 0, 1);
    db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 6, ?)").run(tMagic);
    db.prepare(
      "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(
      "ATT-MAGIC-PNG",
      "~/Library/Messages/Attachments/11/22/ATT-LIVE/unknown-ext.bin",
      null,
      null,
      null,
      pngBytes.byteLength,
    );
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (6, 3)").run();

    const syncPromise = svc.syncNow();
    await vi.waitFor(() => {
      expect(putRequests).toHaveLength(1); // Only backfill .ics completed so far; LIVE-SLOW-HEIF blocked on slowGrantGate
    });
    // Causal ingestChain check: LIVE-FAST-TEXT must NOT jump ahead of LIVE-SLOW-HEIF
    expect(
      svc.store!.peekHeadSpoolEvents(100).some((e) => e.sourceEventId === "LIVE-FAST-TEXT"),
    ).toBe(false);

    releaseSlowGrant();
    await syncPromise;

    // Also test message.edited attachment via consistency resync (D22 + D15)
    const editedCocoa = unixMsToCocoaNanoseconds(nowMs + 20_000);
    db.prepare("UPDATE message SET text = ?, date_edited = ? WHERE guid = ?").run(
      "Updated with PDF",
      editedCocoa,
      "LIVE-FAST-TEXT",
    );
    db.prepare(
      "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(
      "ATT-EDIT-PDF",
      "~/Library/Messages/Attachments/11/22/ATT-LIVE/edited.pdf",
      "application/pdf",
      "com.adobe.pdf",
      "edited.pdf",
      pdfBytes.byteLength,
    );
    db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (3, 4)").run();

    await svc.resyncNow();

    const drainRes = await svc.runtime!.drainNow();
    expect(drainRes.drained).toBeGreaterThanOrEqual(8);

    // Total uploads: 1 (backfill ics) + 1 (slow heif->heic) + 1 (magic png) + 1 (edited pdf) = 4
    expect(mediaUploadGrants).toHaveLength(4);
    expect(mediaUploadGrants.map((g) => g.mimeType)).toEqual([
      "text/calendar",
      "image/heic",
      "image/png",
      "application/pdf",
    ]);

    // Every PUT used ONLY grant.headers (zero Authorization)
    expect(putRequests).toHaveLength(4);
    for (const put of putRequests) {
      expect(put.hasAuthorization).toBe(false);
      expect(put.headers["x-goog-content-length-range"]).toMatch(/^0,\d+$/);
    }

    const stored = server.getStoredEvents(instId);
    const createdIds = stored.map((s) => s.sourceEventId);
    const slowIdx = createdIds.indexOf("LIVE-SLOW-HEIF");
    const fastIdx = createdIds.indexOf("LIVE-FAST-TEXT");
    expect(slowIdx).toBeGreaterThan(-1);
    expect(fastIdx).toBeGreaterThan(slowIdx);

    const slowEvt = stored[slowIdx]!.event as {
      message: { attachments?: Array<{ uploaded: boolean; mediaRef?: string; mimeType?: string; sha256?: string }> };
    };
    expect(slowEvt.message.attachments?.[0]).toMatchObject({
      uploaded: true,
      mimeType: "image/heic",
      sha256: crypto.createHash("sha256").update(heifBytes).digest("hex"),
    });
    expect(slowEvt.message.attachments?.[0]?.mediaRef).toMatch(/^med_txt_/);

    // Non-opted chat has sanitized uploaded: false placeholder (no mediaRef/sha256)
    const nonOptedEvt = stored.find((s) => s.sourceEventId === "LIVE-NON-OPTED")?.event as {
      message: { attachments?: Array<Record<string, unknown>> };
    };
    expect(nonOptedEvt.message.attachments?.[0]?.uploaded).toBe(false);
    expect(nonOptedEvt.message.attachments?.[0]?.mediaRef).toBeUndefined();
    expect(nonOptedEvt.message.attachments?.[0]?.sha256).toBeUndefined();

    // Excluded chat has zero message events
    expect(stored.some((s) => s.sourceEventId === "LIVE-EXCLUDED")).toBe(false);

    // Edited message uploaded PDF
    const editedEvt = stored.find(
      (s) => s.event.kind === "message.edited" && s.event.targetSourceEventId === "LIVE-FAST-TEXT",
    )?.event as {
      message: { attachments?: Array<{ uploaded: boolean; mimeType?: string; mediaRef?: string }> };
    };
    expect(editedEvt.message.attachments?.[0]).toMatchObject({
      uploaded: true,
      mimeType: "application/pdf",
    });
  });

  it("delegates 401/403/426 errors via handleApiError and degrades non-fatal attachment errors to sanitized placeholders without PII in diagnostics", async () => {
    const rootDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-att-errs-"));
    tempDirs.push(rootDir);
    const attSub = path.join(rootDir, "err");
    fs.mkdirSync(attSub, { recursive: true });
    const pngBytes = makePngBytes("err-test");
    fs.writeFileSync(path.join(attSub, "test.png"), pngBytes);

    const nowMs = Date.parse("2026-12-01T17:00:00.000Z");
    const mapper = new TextingToIngestMapper({
      now: () => nowMs,
      syncWindow: createLiveSyncWindow(new Date(nowMs - 60_000)),
      policy: {
        attachmentsEnabledConversationIds: ["iMessage;-;+15551110001"],
      },
    });
    const row = {
      rowId: 201,
      guid: "MSG-ERR-1",
      text: "Attachment error path",
      decodedAttributedBody: null,
      resolvedText: "Attachment error path",
      handleId: 1,
      service: "iMessage",
      dateCocoa: unixMsToCocoaNanoseconds(nowMs),
      occurredAtIso: new Date(nowMs).toISOString(),
      dateEditedCocoa: 0,
      editedAtIso: null,
      dateRetractedCocoa: 0,
      retractedAtIso: null,
      isFromMe: false,
      associatedMessageGuid: null,
      associatedMessageType: 0,
      associatedMessageEmoji: null,
      threadOriginatorGuid: null,
      replyToGuid: null,
      dateReadCocoa: 0,
      dateDeliveredCocoa: 0,
      cacheHasAttachments: true,
      itemType: 0,
      groupActionType: 0,
      destinationCallerId: null,
      account: null,
      chatRowId: 1,
      chatGuid: "iMessage;-;+15551110001",
      chatIdentifier: "+15551110001",
      chatServiceName: "iMessage",
      chatDisplayName: null,
      chatStyle: 45,
      chatGroupId: null,
      chatLastAddressedHandle: null,
      chatAccountLogin: null,
      handleIdentifier: "+15551110001",
      handleService: "iMessage",
      handleUncanonicalizedId: null,
      handleCountry: null,
      attachments: [
        {
          messageRowId: 201,
          rowId: 10,
          guid: "ATT-ERR-1",
          filename: "~/Library/Messages/Attachments/err/test.png",
          mimeType: "image/png",
          uti: "public.png",
          transferName: "test.png",
          totalBytes: pngBytes.byteLength,
          isSticker: false,
        },
      ],
    };

    const events = mapper.mapMessageRow(row);
    const descriptors = extractTextingAttachmentDescriptors([row], events);

    // 1. 401 -> retry_once succeeds
    let calls401 = 0;
    const retryErrors: string[] = [];
    const res401 = await resolveTextingEventAttachments(events, descriptors, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: {
        createMediaUpload: async () => {
          calls401 += 1;
          if (calls401 === 1) {
            throw new IngestionApiClientError({
              status: 401,
              code: "unauthenticated",
              message: "Token expired",
            });
          }
          return {
            mediaRef: "med_retry_ok",
            uploadUrl: "https://storage.googleapis.test/upload/retry-ok",
            expiresAt: new Date(nowMs + 60_000).toISOString(),
            headers: { "Content-Type": "image/png" },
            maxBytes: 25 * 1024 * 1024,
          };
        },
      },
      handleApiError: async () => ({ handled: true, action: "retry_once" }),
      onAttachmentError: (c) => retryErrors.push(c),
      fetchImpl: async () => new Response("", { status: 200 }),
      now: () => nowMs,
    });
    expect(res401.aborted).toBe(false);
    expect(calls401).toBe(2);
    expect(retryErrors).toEqual([]);
    const okEvt = res401.events[0] as { message: { attachments?: Array<{ uploaded: boolean; mediaRef?: string }> } };
    expect(okEvt.message.attachments?.[0]).toMatchObject({ uploaded: true, mediaRef: "med_retry_ok" });

    // 2. 403 stale_generation -> handleApiError halts runtime and aborts batch
    let halted = false;
    const res403 = await resolveTextingEventAttachments(events, descriptors, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => !halted,
      isRuntimeHalted: () => halted,
      client: {
        createMediaUpload: async () => {
          throw new IngestionApiClientError({
            status: 403,
            code: "stale_generation",
            message: "Takeover",
          });
        },
      },
      handleApiError: async () => {
        halted = true;
        return { handled: true, action: "wiped", reason: "stale_generation", takeover: true };
      },
    });
    expect(res403.aborted).toBe(true);
    expect(res403.events).toEqual([]);

    // 3. 426 connector_too_old -> handleApiError pauses without wipe and falls back to placeholder
    let paused = false;
    const err426: string[] = [];
    const res426 = await resolveTextingEventAttachments(events, descriptors, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => !paused,
      isRuntimeHalted: () => false,
      client: {
        createMediaUpload: async () => {
          throw new IngestionApiClientError({
            status: 426,
            code: "connector_too_old",
            message: "Upgrade required",
          });
        },
      },
      handleApiError: async () => {
        paused = true;
        return { handled: true, action: "paused_update_required", minClientVersion: "9.9.9" };
      },
      onAttachmentError: (c) => err426.push(c),
    });
    expect(res426.aborted).toBe(false);
    expect(err426).toHaveLength(1);
    const ph426 = res426.events[0] as { message: { attachments?: Array<Record<string, unknown>> } };
    expect(ph426.message.attachments?.[0]?.uploaded).toBe(false);
    expect(ph426.message.attachments?.[0]?.mediaRef).toBeUndefined();

    // 4. GCS PUT 403 failure degrades cleanly to sanitized placeholder and zero PII in diagnostics
    const gcsErrors: string[] = [];
    const resGcs = await resolveTextingEventAttachments(events, descriptors, {
      attachmentsRootDir: rootDir,
      isMapperAttachmentsEnabled: (c) => mapper.isConversationAttachmentsEnabled(c),
      getCachedPolicy: () => null,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: {
        createMediaUpload: async () => ({
          mediaRef: "med_gcs_fail",
          uploadUrl: "https://storage.googleapis.test/upload/fail?sig=15551234567",
          expiresAt: new Date(nowMs + 60_000).toISOString(),
          headers: { "Content-Type": "image/png" },
          maxBytes: 25 * 1024 * 1024,
        }),
      },
      handleApiError: async () => ({ handled: false, action: "none" }),
      onAttachmentError: (c) => gcsErrors.push(c),
      fetchImpl: async () => new Response("Forbidden", { status: 403 }),
      now: () => nowMs,
    });
    expect(resGcs.aborted).toBe(false);
    expect(gcsErrors).toHaveLength(1);
    expect(hasSevenOrMoreDigits(gcsErrors[0]!)).toBe(false);

    // Also verify diagnostics snapshot from live service remains PII-free after attachment errors
    const svcDir = path.join(rootDir, "svc");
    fs.mkdirSync(svcDir, { recursive: true });
    const tempDb = createTempChatDbPath("mnevie-txt-diag-");
    cleanups.push(tempDb.cleanup);
    const db = createSyntheticChatDb(tempDb.dbPath, "sonoma_14");
    db.close();
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_diag_att",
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
      token: "tok_diag_att",
      installationId: "inst_diag_att",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });
    const adapters = createTestAdapters(svcDir);
    const svc = await startTextingConnectorService({
      adapters,
      secretStore: adapters.secretStore,
      personalToken: "tok_diag_att",
      chatDbPath: tempDb.dbPath,
      contactsAdapter: makeNoContactsAdapter("denied"),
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
    cleanups.push(() => svc.stop());
    const exported = await svc.exportDiagnostics();
    const parsed = SanitizedDiagnosticsSnapshotSchema.parse(exported.snapshot);
    expect(hasSevenOrMoreDigits(JSON.stringify(parsed.recentErrors))).toBe(false);
    if (parsed.errorCode) {
      expect(hasSevenOrMoreDigits(parsed.errorCode)).toBe(false);
    }
    expect(gcsErrors).toEqual(["gcs_upload_failed"]);
  });

  it("emits identity.observed (source: address_book) on resumeCapture() and server onResumeCapture when Contacts were authorized while paused", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-resume-contacts-"));
    tempDirs.push(baseDir);
    const tempChatDb = createTempChatDbPath("mnevie-txt-resume-db-");
    cleanups.push(tempChatDb.cleanup);
    const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");
    db.close();

    const server = new InMemoryIngestionMockServer();
    const instId = "inst_resume_contacts";
    const tok = "tok_resume_contacts";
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

    const contactsAdapter: ContactsLookupPort = {
      getAuthorizationStatus: async () => "authorized",
      requestAccess: async () => "authorized",
      loadContacts: async () => ({
        status: "authorized",
        contacts: [
          {
            externalId: "contact-resume-1",
            displayName: "Sam Resumed",
            phones: ["+15557778888"],
            emails: ["sam.resumed@example.com"],
          },
        ],
      }),
      getSettingsUrl: () => null,
    };

    const adapters = createTestAdapters(baseDir);
    // Pre-seed localCapturePaused = true before service starts
    const svc1 = await startTextingConnectorService({
      adapters,
      secretStore: adapters.secretStore,
      personalToken: tok,
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter: makeNoContactsAdapter("denied"),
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
    await svc1.pauseCapture();
    await svc1.stop();

    // Restart while still locally paused, now with authorized Contacts
    const svc2 = await startTextingConnectorService({
      adapters,
      secretStore: adapters.secretStore,
      personalToken: tok,
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter,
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
    cleanups.push(() => svc2.stop());

    // While paused, identity.observed (address_book) MUST NOT be emitted yet
    await svc2.runtime!.drainNow();
    expect(
      server
        .getStoredEvents(instId)
        .some((e) => e.event.kind === "identity.observed" && e.event.source === "address_book"),
    ).toBe(false);

    // On resumeCapture(), syncContactsInternal() emits identity.observed (address_book)
    await svc2.resumeCapture();
    await svc2.runtime!.drainNow();
    const emitted = server
      .getStoredEvents(instId)
      .filter((e) => e.event.kind === "identity.observed" && e.event.source === "address_book");
    expect(emitted).toHaveLength(1);
    expect(emitted[0]!.event).toMatchObject({
      kind: "identity.observed",
      source: "address_book",
      subject: { displayName: "Sam Resumed" },
    });

    // Also verify server-side captureEnabled false -> true (onResumeCapture) emits address_book contacts
    const baseDirSrv = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-srv-resume-"));
    tempDirs.push(baseDirSrv);
    const srvInstId = "inst_srv_resume_contacts";
    const srvTok = "tok_srv_resume_contacts";
    server.seedInstallation({
      installationId: srvInstId,
      provider: "imessage",
      captureEnabled: false,
      generation: 1,
      minClientVersion: TEXTING_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "paused",
    });
    server.seedToken({
      token: srvTok,
      installationId: srvInstId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });
    const adaptersSrv = createTestAdapters(baseDirSrv);
    const svcSrv = await startTextingConnectorService({
      adapters: adaptersSrv,
      secretStore: adaptersSrv.secretStore,
      personalToken: srvTok,
      chatDbPath: tempChatDb.dbPath,
      contactsAdapter,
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
    cleanups.push(() => svcSrv.stop());

    await svcSrv.runtime!.drainNow();
    expect(
      server
        .getStoredEvents(srvInstId)
        .some((e) => e.event.kind === "identity.observed" && e.event.source === "address_book"),
    ).toBe(false);

    server.seedInstallation({
      installationId: srvInstId,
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
    await svcSrv.refreshPolicy();
    await svcSrv.runtime!.drainNow();
    const srvEmitted = server
      .getStoredEvents(srvInstId)
      .filter((e) => e.event.kind === "identity.observed" && e.event.source === "address_book");
    expect(srvEmitted).toHaveLength(1);
    expect(srvEmitted[0]!.event).toMatchObject({
      kind: "identity.observed",
      source: "address_book",
      subject: { displayName: "Sam Resumed" },
    });
  });
});
