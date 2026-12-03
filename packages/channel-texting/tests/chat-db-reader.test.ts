import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import { describe, expect, it } from "vitest";
import {
  COCOA_EPOCH_OFFSET_SEC,
  ChatDbAccessError,
  ChatDbReader,
  ChatDbSchemaUnsupportedError,
  checkFullDiskAccess,
  cocoaTimestampToDate,
  cocoaTimestampToIso,
  getDefaultChatDbPath,
  unixMsToCocoaNanoseconds,
} from "../src/index.js";
import {
  buildTypedstreamBuffer,
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

describe("read-only chat.db reader, FDA probe, Cocoa timestamps & WAL consistency", () => {
  it("resolves default ~/Library/Messages/chat.db path cleanly", () => {
    const defaultPath = getDefaultChatDbPath();
    expect(
      defaultPath.endsWith(path.join("Library", "Messages", "chat.db")),
    ).toBe(true);
  });

  it("converts Cocoa nanosecond, second, and bigint timestamps accurately", () => {
    expect(cocoaTimestampToDate(null)).toBeNull();
    expect(cocoaTimestampToDate(undefined)).toBeNull();
    expect(cocoaTimestampToDate(0)).toBeNull();
    expect(cocoaTimestampToDate(0n)).toBeNull();
    expect(cocoaTimestampToIso(Number.NaN)).toBeNull();

    const targetMs = Date.UTC(2026, 2, 15, 14, 30, 45, 0);
    const cocoaSec = (targetMs - COCOA_EPOCH_OFFSET_SEC * 1000) / 1000;
    const cocoaNs = unixMsToCocoaNanoseconds(targetMs);

    expect(cocoaTimestampToIso(cocoaSec)).toBe("2026-03-15T14:30:45.000Z");
    expect(cocoaTimestampToIso(cocoaNs)).toBe("2026-03-15T14:30:45.000Z");
    expect(cocoaTimestampToIso(BigInt(cocoaNs))).toBe("2026-03-15T14:30:45.000Z");
  });

  it("distinguishes chat_db_not_found, full_disk_access_denied, database_corrupt, and granted in checkFullDiskAccess", () => {
    const tmp = createTempChatDbPath("mnevie-fda-");
    try {
      const missing = checkFullDiskAccess(tmp.dbPath);
      expect(missing).toMatchObject({
        ok: false,
        status: "chat_db_not_found",
        errorCode: "chat_db_not_found",
      });

      const dirProbe = checkFullDiskAccess(tmp.dir);
      expect(dirProbe).toMatchObject({
        ok: false,
        status: "chat_db_invalid",
        errorCode: "chat_db_invalid",
      });

      // Corrupt non-SQLite file
      fs.writeFileSync(tmp.dbPath, "corrupt-bytes-not-sqlite", "utf8");
      const corruptProbe = checkFullDiskAccess(tmp.dbPath);
      expect(corruptProbe).toMatchObject({
        ok: false,
        status: "database_corrupt",
        errorCode: "chat_db_corrupt",
      });

      // Unreadable file -> full_disk_access_denied (unless running as root)
      if (typeof process.getuid === "function" && process.getuid() !== 0) {
        fs.chmodSync(tmp.dbPath, 0o000);
        const deniedProbe = checkFullDiskAccess(tmp.dbPath);
        expect(deniedProbe).toMatchObject({
          ok: false,
          status: "full_disk_access_denied",
          errorCode: "full_disk_access_denied",
          settingsUrl:
            "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
        });
        fs.chmodSync(tmp.dbPath, 0o644);
      }

      // Valid synthetic WAL SQLite DB
      fs.rmSync(tmp.dbPath, { force: true });
      const db = createSyntheticChatDb(tmp.dbPath, "sequoia_15");
      db.close();
      expect(checkFullDiskAccess(tmp.dbPath)).toEqual({
        ok: true,
        status: "granted",
      });
    } finally {
      tmp.cleanup();
    }
  });

  it("throws ChatDbAccessError on missing DB and ChatDbSchemaUnsupportedError on drifted schema", () => {
    const tmp = createTempChatDbPath("mnevie-open-err-");
    try {
      expect(() => ChatDbReader.open({ dbPath: tmp.dbPath })).toThrow(
        ChatDbAccessError,
      );

      const drifted = new Database(tmp.dbPath);
      drifted.exec("CREATE TABLE message (ROWID INTEGER PRIMARY KEY, guid TEXT);");
      drifted.close();

      let caught: unknown;
      try {
        ChatDbReader.open({ dbPath: tmp.dbPath });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(ChatDbSchemaUnsupportedError);
      const err = caught as ChatDbSchemaUnsupportedError;
      expect(err.errorCode).toBe("schema_unsupported");
      expect(err.action).toBe("requires_update");
      expect(err.installationStatus).toBe("requires_reconnect");
    } finally {
      tmp.cleanup();
    }
  });

  it("reads WAL commits live without ?immutable=1, decodes attributedBody, and scans mutated/late-join rows", () => {
    const tmp = createTempChatDbPath("mnevie-reader-wal-");
    const writer = createSyntheticChatDb(tmp.dbPath, "sequoia_15", {
      walMode: true,
    });
    let reader: ChatDbReader | undefined;

    try {
      const t0 = Date.UTC(2026, 2, 20, 10, 0, 0);
      const t1 = t0 + 60_000;
      const t2 = t0 + 120_000;
      const c0 = unixMsToCocoaNanoseconds(t0);
      const c1 = unixMsToCocoaNanoseconds(t1);
      const c2 = unixMsToCocoaNanoseconds(t2);

      writer
        .prepare("INSERT INTO handle (id, service) VALUES (?, ?)")
        .run("+15557654321", "iMessage");
      writer
        .prepare("INSERT INTO handle (id, service) VALUES (?, ?)")
        .run("bob@example.com", "iMessage");

      writer
        .prepare(
          "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, account_login, last_addressed_handle) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .run(
          "iMessage;-;+15557654321",
          45,
          "+15557654321",
          "iMessage",
          null,
          "p:+15550001111",
          "+15550001111",
        );
      writer
        .prepare(
          "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, account_login) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .run(
          "any;+;chat999000",
          43,
          "chat999000",
          "iMessage",
          "Weekend Crew",
          "p:+15550001111",
        );

      writer
        .prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)")
        .run(1, 1);
      writer
        .prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)")
        .run(2, 1);
      writer
        .prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)")
        .run(2, 2);

      const attrBlob = buildTypedstreamBuffer("Decoded from attributedBody 🎉");
      writer
        .prepare(
          "INSERT INTO message (guid, text, attributedBody, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .run("msg-1", null, attrBlob, 1, "iMessage", c0, 0);
      writer
        .prepare(
          "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
        )
        .run(1, 1, c0);

      // Attachment on message 1
      writer
        .prepare(
          "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .run(
          "att-1",
          "~/Library/Messages/Attachments/photo.heic",
          "image/heif",
          "public.heic",
          "photo.heic",
          4096,
        );
      writer
        .prepare(
          "INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?, ?)",
        )
        .run(1, 1);

      reader = ChatDbReader.open({ dbPath: tmp.dbPath });
      expect(reader.capabilities.hasAssociatedMessageEmoji).toBe(true);

      const chats = reader.listChats();
      expect(chats).toHaveLength(2);
      const participantsMap = reader.getParticipantsForChatIds([1, 2]);
      expect(participantsMap.get(2)?.map((h) => h.id)).toEqual([
        "+15557654321",
        "bob@example.com",
      ]);

      const initialMsgs = reader.readMessagesAfterRowId({ afterRowId: 0 });
      expect(initialMsgs).toHaveLength(1);
      expect(initialMsgs[0]?.resolvedText).toBe("Decoded from attributedBody 🎉");
      expect(initialMsgs[0]?.attachments).toHaveLength(1);
      expect(initialMsgs[0]?.attachments[0]?.transferName).toBe("photo.heic");

      // Concurrent WAL insert AFTER reader opened (uncheckpointed in -wal!)
      writer
        .prepare(
          "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .run("msg-2", "Live WAL message", 0, "iMessage", c1, 1);
      writer
        .prepare(
          "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
        )
        .run(2, 2, c1);

      // Edit msg-1 in-place without advancing ROWID
      writer
        .prepare("UPDATE message SET text = ?, date_edited = ? WHERE ROWID = 1")
        .run("Edited body text", c2);

      expect(reader.getMaxMessageRowId()).toBe(2);
      const nextMsgs = reader.readMessagesAfterRowId({ afterRowId: 1 });
      expect(nextMsgs).toHaveLength(1);
      expect(nextMsgs[0]?.guid).toBe("msg-2");
      expect(nextMsgs[0]?.isFromMe).toBe(true);

      const mutated = reader.readMutatedMessagesInWindow({
        maxRowId: 2,
        minDateCocoaRaw: unixMsToCocoaNanoseconds(t0 - 86_400_000),
        tailRowLookback: 0,
      });
      expect(mutated).toHaveLength(1);
      expect(mutated[0]?.guid).toBe("msg-1");
      expect(mutated[0]?.text).toBe("Edited body text");
      expect(mutated[0]?.editedAtIso).toBe(new Date(t2).toISOString());
    } finally {
      reader?.close();
      writer.close();
      tmp.cleanup();
    }
  });

  it("falls back to decoded attributedBody when message.text is empty, whitespace-only, or U+FFFC-only", () => {
    const tmp = createTempChatDbPath("mnevie-reader-text-fallback-");
    const writer = createSyntheticChatDb(tmp.dbPath, "sequoia_15", {
      walMode: true,
    });
    let reader: ChatDbReader | undefined;

    try {
      const t0 = Date.UTC(2026, 3, 5, 9, 0, 0);
      const c0 = unixMsToCocoaNanoseconds(t0);
      const blob = buildTypedstreamBuffer("Hello Mnevie");

      writer
        .prepare("INSERT INTO handle (id, service) VALUES (?, ?)")
        .run("+15557654321", "iMessage");
      writer
        .prepare(
          "INSERT INTO chat (guid, style, chat_identifier, service_name, account_login, last_addressed_handle) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .run(
          "iMessage;-;+15557654321",
          45,
          "+15557654321",
          "iMessage",
          "p:+15550001111",
          "+15550001111",
        );

      const cases: Array<{ guid: string; text: string }> = [
        { guid: "msg-empty-text", text: "" },
        { guid: "msg-fffc-text", text: "\uFFFC" },
        { guid: "msg-ws-fffc-text", text: "  \uFFFC \t " },
      ];
      for (let i = 0; i < cases.length; i += 1) {
        const c = cases[i]!;
        const rowId = i + 1;
        writer
          .prepare(
            "INSERT INTO message (guid, text, attributedBody, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
          )
          .run(c.guid, c.text, blob, 1, "iMessage", c0 + i * 1_000_000_000, 0);
        writer
          .prepare(
            "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
          )
          .run(1, rowId, c0 + i * 1_000_000_000);
      }

      reader = ChatDbReader.open({ dbPath: tmp.dbPath });
      const rows = reader.readMessagesAfterRowId({ afterRowId: 0 });
      expect(rows).toHaveLength(3);
      for (const row of rows) {
        expect(row.decodedAttributedBody).toBe("Hello Mnevie");
        expect(row.resolvedText).toBe("Hello Mnevie");
      }
    } finally {
      reader?.close();
      writer.close();
      tmp.cleanup();
    }
  });
});
