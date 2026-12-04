import Database from "better-sqlite3-multiple-ciphers";
import { describe, expect, it } from "vitest";
import { verifySupportedChatDbSchema } from "../src/index.js";
import {
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

describe("chat.db schema signature guard", () => {
  it("supports macOS 14 Sonoma schema without associated_message_emoji", () => {
    const tmp = createTempChatDbPath("mnevie-schema-14-");
    const db = createSyntheticChatDb(tmp.dbPath, "sonoma_14");
    try {
      const result = verifySupportedChatDbSchema(db);
      expect(result.supported).toBe(true);
      if (result.supported) {
        expect(result.schemaFamily).toBe("sonoma_14");
        expect(result.clientVersion).toBe(17_003);
        expect(result.capabilities.hasAssociatedMessageEmoji).toBe(false);
        expect(result.capabilities.hasReplyToGuid).toBe(false);
        expect(result.capabilities.hasThreadOriginatorGuid).toBe(true);
      }
    } finally {
      db.close();
      tmp.cleanup();
    }
  });

  it("supports macOS 15 Sequoia and macOS 26 Tahoe schemas with feature-detected optional columns", () => {
    const tmp15 = createTempChatDbPath("mnevie-schema-15-");
    const db15 = createSyntheticChatDb(tmp15.dbPath, "sequoia_15");
    try {
      const result = verifySupportedChatDbSchema(db15);
      expect(result.supported).toBe(true);
      if (result.supported) {
        expect(result.schemaFamily).toBe("sequoia_15_plus");
        expect(result.clientVersion).toBe(18_001);
        expect(result.capabilities.hasAssociatedMessageEmoji).toBe(true);
        expect(result.capabilities.hasReplyToGuid).toBe(true);
        expect(result.capabilities.hasChatAccountLogin).toBe(true);
      }
    } finally {
      db15.close();
      tmp15.cleanup();
    }

    const tmp26 = createTempChatDbPath("mnevie-schema-26-");
    const db26 = createSyntheticChatDb(tmp26.dbPath, "tahoe_26");
    try {
      const result = verifySupportedChatDbSchema(db26);
      expect(result.supported).toBe(true);
      if (result.supported) {
        expect(result.schemaFamily).toBe("tahoe_26");
        expect(result.clientVersion).toBe(19_500);
        expect(result.capabilities.hasAssociatedMessageEmoji).toBe(true);
      }
    } finally {
      db26.close();
      tmp26.cleanup();
    }
  });

  it("validates required columns case-insensitively and compiles queries without reading message rows", () => {
    const tmp = createTempChatDbPath("mnevie-schema-case-");
    const db = createSyntheticChatDb(tmp.dbPath, "sequoia_15");
    try {
      // Insert a synthetic row and ensure verifySupportedChatDbSchema never queries it
      db.prepare(
        "INSERT INTO message (guid, text, date, is_from_me) VALUES (?, ?, ?, ?)",
      ).run("msg-only-compile", "Should not be read during guard", 780_000_000_000_000_000, 0);

      let selectMessageRan = false;
      const origPrepare = db.prepare.bind(db);
      const wrappedDb = Object.create(db) as InstanceType<typeof Database>;
      wrappedDb.prepare = ((sql: string) => {
        const stmt = origPrepare(sql);
        if (sql.includes("FROM message m")) {
          const origAll = stmt.all.bind(stmt);
          stmt.all = ((...args: unknown[]) => {
            selectMessageRan = true;
            return origAll(...args);
          }) as typeof stmt.all;
        }
        return stmt;
      }) as typeof db.prepare;

      const res = verifySupportedChatDbSchema(wrappedDb);
      expect(res.supported).toBe(true);
      expect(selectMessageRan).toBe(false);
    } finally {
      db.close();
      tmp.cleanup();
    }
  });

  it("fails closed with schema_unsupported when required tables or columns are missing", () => {
    const tmpMissingTable = createTempChatDbPath("mnevie-schema-drift-tbl-");
    const dbTbl = createSyntheticChatDb(tmpMissingTable.dbPath, "sequoia_15");
    try {
      dbTbl.exec("DROP TABLE attachment;");
      const res = verifySupportedChatDbSchema(dbTbl);
      expect(res.supported).toBe(false);
      if (!res.supported) {
        expect(res.errorCode).toBe("schema_unsupported");
        expect(res.action).toBe("requires_update");
        expect(res.installationStatus).toBe("requires_reconnect");
        expect(res.missingTables).toContain("attachment");
      }
    } finally {
      dbTbl.close();
      tmpMissingTable.cleanup();
    }

    const tmpMissingCol = createTempChatDbPath("mnevie-schema-drift-col-");
    const dbCol = new Database(tmpMissingCol.dbPath);
    try {
      dbCol.exec(`
        CREATE TABLE handle (ROWID INTEGER PRIMARY KEY, id TEXT, service TEXT);
        CREATE TABLE chat (ROWID INTEGER PRIMARY KEY, guid TEXT, chat_identifier TEXT, service_name TEXT, display_name TEXT, style INTEGER);
        CREATE TABLE message (ROWID INTEGER PRIMARY KEY, guid TEXT, text TEXT, attributedBody BLOB, handle_id INTEGER, service TEXT, date INTEGER, date_edited INTEGER, is_from_me INTEGER, associated_message_guid TEXT, associated_message_type INTEGER);
        CREATE TABLE attachment (ROWID INTEGER PRIMARY KEY, guid TEXT, filename TEXT, mime_type TEXT, uti TEXT, transfer_name TEXT, total_bytes INTEGER);
        CREATE TABLE chat_handle_join (chat_id INTEGER, handle_id INTEGER);
        CREATE TABLE chat_message_join (chat_id INTEGER, message_id INTEGER);
        CREATE TABLE message_attachment_join (message_id INTEGER, attachment_id INTEGER);
      `);
      const res = verifySupportedChatDbSchema(dbCol);
      expect(res.supported).toBe(false);
      if (!res.supported) {
        expect(res.errorCode).toBe("schema_unsupported");
        expect(res.action).toBe("requires_update");
        expect(res.installationStatus).toBe("requires_reconnect");
        expect(res.missingColumns).toEqual([
          { table: "message", column: "date_retracted" },
        ]);
      }
    } finally {
      dbCol.close();
      tmpMissingCol.cleanup();
    }
  });

  it("fails closed on unsupported or malformed _ClientVersion", () => {
    const tmpOld = createTempChatDbPath("mnevie-schema-old-ver-");
    const dbOld = createSyntheticChatDb(tmpOld.dbPath, "sonoma_14", {
      clientVersionOverride: "14000",
    });
    try {
      const res = verifySupportedChatDbSchema(dbOld);
      expect(res.supported).toBe(false);
      if (!res.supported) {
        expect(res.errorCode).toBe("schema_unsupported");
        expect(res.clientVersion).toBe(14_000);
      }
    } finally {
      dbOld.close();
      tmpOld.cleanup();
    }

    const tmpBad = createTempChatDbPath("mnevie-schema-bad-ver-");
    const dbBad = createSyntheticChatDb(tmpBad.dbPath, "sequoia_15", {
      clientVersionOverride: "not-a-number",
    });
    try {
      const res = verifySupportedChatDbSchema(dbBad);
      expect(res.supported).toBe(false);
      if (!res.supported) {
        expect(res.errorCode).toBe("schema_unsupported");
        expect(res.reason).toContain("Malformed _ClientVersion");
      }
    } finally {
      dbBad.close();
      tmpBad.cleanup();
    }
  });
});
