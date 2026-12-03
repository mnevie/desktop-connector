import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";

export type SyntheticMacOsSchemaVariant = "sonoma_14" | "sequoia_15" | "tahoe_26";

export function buildTypedstreamBuffer(text: string): Buffer {
  const textBytes = Buffer.from(text, "utf8");
  let lenBuf: Buffer;
  if (textBytes.length < 0x80) {
    lenBuf = Buffer.from([textBytes.length]);
  } else if (textBytes.length <= 0xffff) {
    lenBuf = Buffer.allocUnsafe(3);
    lenBuf[0] = 0x81;
    lenBuf.writeUInt16LE(textBytes.length, 1);
  } else {
    lenBuf = Buffer.allocUnsafe(5);
    lenBuf[0] = 0x82;
    lenBuf.writeUInt32LE(textBytes.length, 1);
  }

  return Buffer.concat([
    Buffer.from([
      0x04, 0x0b, 0x73, 0x74, 0x72, 0x65, 0x61, 0x6d, 0x74, 0x79, 0x70, 0x65,
      0x64, 0x81, 0xe8, 0x03, 0x84, 0x01, 0x40, 0x84, 0x84, 0x84, 0x12,
    ]),
    Buffer.from("NSAttributedString", "ascii"),
    Buffer.from([0x00, 0x84, 0x84, 0x08]),
    Buffer.from("NSObject", "ascii"),
    Buffer.from([0x00, 0x85, 0x92, 0x84, 0x84, 0x84, 0x08]),
    Buffer.from("NSString", "ascii"),
    Buffer.from([0x01, 0x94, 0x84, 0x01, 0x2b]),
    lenBuf,
    textBytes,
    Buffer.from([0x86, 0x84, 0x02, 0x69, 0x49, 0x01, 0x01, 0x86]),
  ]);
}

export function createTempChatDbPath(prefix = "mnevie-txt-db-"): {
  dir: string;
  dbPath: string;
  cleanup: () => void;
} {
  const dir = fs.mkdtempSync(path.join(tmpdir(), prefix));
  const dbPath = path.join(dir, "chat.db");
  return {
    dir,
    dbPath,
    cleanup: () => {
      try {
        fs.chmodSync(dbPath, 0o644);
      } catch {
        // ignore if already removed
      }
      try {
        fs.rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
      } catch {
        // ignore transient Windows EBUSY handle release race on temp cleanup
      }
    },
  };
}

export function createSyntheticChatDb(
  dbPath: string,
  variant: SyntheticMacOsSchemaVariant = "sequoia_15",
  options: { walMode?: boolean; clientVersionOverride?: string } = {},
): InstanceType<typeof Database> {
  const db = new Database(dbPath);
  if (options.walMode !== false) {
    db.pragma("journal_mode = WAL");
  }

  const hasEmojiCol = variant === "sequoia_15" || variant === "tahoe_26";
  const hasTahoeExtras = variant === "tahoe_26";

  const clientVersion =
    options.clientVersionOverride ??
    (variant === "sonoma_14"
      ? "17003"
      : variant === "sequoia_15"
        ? "18001"
        : "19500");

  db.exec(`
    CREATE TABLE _SqliteDatabaseProperties (
      key TEXT PRIMARY KEY,
      value TEXT
    );
    INSERT INTO _SqliteDatabaseProperties (key, value) VALUES
      ('_ClientVersion', '${clientVersion}'),
      ('DBVersion', '16000');

    CREATE TABLE handle (
      ROWID INTEGER PRIMARY KEY AUTOINCREMENT,
      id TEXT NOT NULL,
      country TEXT,
      service TEXT NOT NULL,
      uncanonicalized_id TEXT
    );

    CREATE TABLE chat (
      ROWID INTEGER PRIMARY KEY AUTOINCREMENT,
      guid TEXT UNIQUE NOT NULL,
      style INTEGER NOT NULL,
      chat_identifier TEXT NOT NULL,
      service_name TEXT NOT NULL,
      display_name TEXT,
      group_id TEXT,
      last_addressed_handle TEXT,
      account_login TEXT
    );

    CREATE TABLE message (
      ROWID INTEGER PRIMARY KEY AUTOINCREMENT,
      guid TEXT UNIQUE NOT NULL,
      text TEXT,
      attributedBody BLOB,
      handle_id INTEGER DEFAULT 0,
      service TEXT,
      date INTEGER DEFAULT 0,
      date_read INTEGER DEFAULT 0,
      date_delivered INTEGER DEFAULT 0,
      date_edited INTEGER DEFAULT 0,
      date_retracted INTEGER DEFAULT 0,
      is_from_me INTEGER DEFAULT 0,
      cache_has_attachments INTEGER DEFAULT 0,
      item_type INTEGER DEFAULT 0,
      group_action_type INTEGER DEFAULT 0,
      associated_message_guid TEXT,
      associated_message_type INTEGER DEFAULT 0,
      ${hasEmojiCol ? "associated_message_emoji TEXT," : ""}
      ${hasEmojiCol || hasTahoeExtras ? "reply_to_guid TEXT," : ""}
      thread_originator_guid TEXT,
      destination_caller_id TEXT,
      account TEXT
    );

    CREATE TABLE attachment (
      ROWID INTEGER PRIMARY KEY AUTOINCREMENT,
      guid TEXT UNIQUE NOT NULL,
      filename TEXT,
      mime_type TEXT,
      uti TEXT,
      transfer_name TEXT,
      total_bytes INTEGER DEFAULT 0,
      is_sticker INTEGER DEFAULT 0
    );

    CREATE TABLE chat_handle_join (
      chat_id INTEGER NOT NULL,
      handle_id INTEGER NOT NULL
    );

    CREATE TABLE chat_message_join (
      chat_id INTEGER NOT NULL,
      message_id INTEGER NOT NULL,
      message_date INTEGER DEFAULT 0
    );

    CREATE TABLE message_attachment_join (
      message_id INTEGER NOT NULL,
      attachment_id INTEGER NOT NULL
    );
  `);

  return db;
}
