import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import type { SecretStore } from "@mnevie/connector-kit/platform";
import {
  EncryptedDatabaseError,
  SQLITE_DEK_SECRET_KEY,
  type EncryptedConnectorStore,
} from "@mnevie/connector-kit/storage";
import { z } from "zod";
import type {
  GoogleMessagesSessionRecord,
  GoogleMessagesSyncCursor,
} from "../types.js";

export const GMESSAGES_SESSION_NAMESPACE = "gmessages_session" as const;
export const GMESSAGES_SESSION_KEY = "session_v1" as const;
export const GMESSAGES_SYNC_CURSOR_NAMESPACE = "gmessages_sync_cursor" as const;
export const GMESSAGES_SYNC_CURSOR_KEY = "cursor_v1" as const;

const HEX_256_REGEX = /^[0-9a-f]{64}$/i;

export const GoogleMessagesSessionRecordSchema: z.ZodType<GoogleMessagesSessionRecord> = z.object({
  pairKey: z.string().min(1),
  sessionToken: z.string().min(1),
  deviceId: z.string().min(1),
  mobileId: z.string().min(1),
  pairedAtIso: z.string().min(1),
  accountPhoneE164: z.string().nullable().optional(),
  accountDisplayName: z.string().nullable().optional(),
  ecdhPrivateKeyPem: z.string().nullable().optional(),
  ecdhPublicKeyPem: z.string().nullable().optional(),
  serverPublicKeyBase64: z.string().nullable().optional(),
});

export const GoogleMessagesSyncCursorSchema: z.ZodType<GoogleMessagesSyncCursor> = z.object({
  lastSyncAtMs: z.number().int().nonnegative(),
  syncWindow: z.enum(["live", "backfill"]),
  backfillDays: z.number().int().min(1).max(7).optional(),
  lastConversationCursor: z.string().nullable().optional(),
  lastMessageCursor: z.string().nullable().optional(),
});

export interface OpenGoogleMessagesSessionStoreOptions {
  store: EncryptedConnectorStore;
  secretStore: SecretStore;
  dekSecretKey?: string;
  now?: () => number;
}

function extractSqliteCode(err: unknown): string | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

export class EncryptedGoogleMessagesSessionStore {
  readonly dbPath: string;
  private db: Database.Database | null;
  private readonly now: () => number;

  private constructor(options: {
    dbPath: string;
    db: Database.Database;
    now: () => number;
  }) {
    this.dbPath = options.dbPath;
    this.db = options.db;
    this.now = options.now;
  }

  static async open(
    options: OpenGoogleMessagesSessionStoreOptions,
  ): Promise<EncryptedGoogleMessagesSessionStore> {
    if (options.store.isClosed()) {
      throw new EncryptedDatabaseError(
        "database_closed",
        "Cannot open EncryptedGoogleMessagesSessionStore when parent EncryptedConnectorStore is closed.",
      );
    }

    const dbPath = path.resolve(options.store.dbPath);
    const dekSecretKey = options.dekSecretKey ?? SQLITE_DEK_SECRET_KEY;
    const now = options.now ?? (() => Date.now());

    if (!fs.existsSync(dbPath)) {
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        "Encrypted SQLite database file does not exist.",
      );
    }

    const dekHex = await options.secretStore.getSecret(dekSecretKey);
    if (!dekHex) {
      throw new EncryptedDatabaseError(
        "missing_dek",
        "Encrypted local database exists on disk but its encryption key is missing from OS SecretStore.",
      );
    }

    const normalizedDek = dekHex.trim().toLowerCase();
    if (!HEX_256_REGEX.test(normalizedDek)) {
      throw new EncryptedDatabaseError(
        "invalid_dek",
        "Database encryption key in SecretStore must be a 256-bit (64-hex) key.",
      );
    }

    let db: Database.Database;
    try {
      db = new Database(dbPath);
    } catch (err) {
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        `Failed to open encrypted session database: ${err instanceof Error ? err.message : String(err)}`,
        { sqliteCode: extractSqliteCode(err), cause: err },
      );
    }

    try {
      db.pragma("cipher = 'chacha20'");
      db.pragma(`key = "x'${normalizedDek}'"`);
      db.prepare("SELECT count(*) AS cnt FROM sqlite_master").get();
      const quickCheckRows = db.pragma("quick_check(1)", { simple: true }) as string;
      if (quickCheckRows !== "ok") {
        throw new EncryptedDatabaseError(
          "wrong_key_or_corrupt",
          `Google Messages session database integrity check failed: ${String(quickCheckRows)}`,
        );
      }
      db.pragma("temp_store = MEMORY");
      db.pragma("journal_mode = WAL");
      db.pragma("synchronous = FULL");
      db.pragma("foreign_keys = ON");
      db.pragma("busy_timeout = 5000");

      const tableExists = db
        .prepare(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'provider_state_kv'",
        )
        .get() as { name?: string } | undefined;
      if (!tableExists?.name) {
        throw new EncryptedDatabaseError(
          "wrong_key_or_corrupt",
          "Encrypted database is missing provider_state_kv table.",
        );
      }
    } catch (err) {
      try {
        db.close();
      } catch {
        // Ignore close failure during fail-closed teardown.
      }
      if (err instanceof EncryptedDatabaseError) {
        throw err;
      }
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        `Encrypted Google Messages session database verification failed: ${err instanceof Error ? err.message : String(err)}`,
        { sqliteCode: extractSqliteCode(err), cause: err },
      );
    }

    return new EncryptedGoogleMessagesSessionStore({ dbPath, db, now });
  }

  isClosed(): boolean {
    return !this.db || !this.db.open;
  }

  private requireDb(): Database.Database {
    if (!this.db || !this.db.open) {
      throw new EncryptedDatabaseError(
        "database_closed",
        "EncryptedGoogleMessagesSessionStore is closed.",
      );
    }
    return this.db;
  }

  loadSession(): GoogleMessagesSessionRecord | null {
    const db = this.requireDb();
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(GMESSAGES_SESSION_NAMESPACE, GMESSAGES_SESSION_KEY) as
      | { value_json: string }
      | undefined;
    if (!row?.value_json) {
      return null;
    }
    try {
      const parsed = GoogleMessagesSessionRecordSchema.safeParse(JSON.parse(row.value_json));
      return parsed.success ? parsed.data : null;
    } catch {
      return null;
    }
  }

  saveSession(session: GoogleMessagesSessionRecord): void {
    const validated = GoogleMessagesSessionRecordSchema.parse(session);
    const db = this.requireDb();
    const updatedAtMs = this.now();
    db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    ).run(GMESSAGES_SESSION_NAMESPACE, GMESSAGES_SESSION_KEY, JSON.stringify(validated), updatedAtMs);
  }

  hasSession(): boolean {
    return this.loadSession() !== null;
  }

  loadSyncCursor(): GoogleMessagesSyncCursor | null {
    const db = this.requireDb();
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(GMESSAGES_SYNC_CURSOR_NAMESPACE, GMESSAGES_SYNC_CURSOR_KEY) as
      | { value_json: string }
      | undefined;
    if (!row?.value_json) {
      return null;
    }
    try {
      const parsed = GoogleMessagesSyncCursorSchema.safeParse(JSON.parse(row.value_json));
      return parsed.success ? parsed.data : null;
    } catch {
      return null;
    }
  }

  saveSyncCursor(cursor: GoogleMessagesSyncCursor): void {
    const validated = GoogleMessagesSyncCursorSchema.parse(cursor);
    const db = this.requireDb();
    const updatedAtMs = this.now();
    db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    ).run(
      GMESSAGES_SYNC_CURSOR_NAMESPACE,
      GMESSAGES_SYNC_CURSOR_KEY,
      JSON.stringify(validated),
      updatedAtMs,
    );
  }

  /**
   * Clears pairing keys, session token, and sync cursor while preserving
   * user preferences and chat catalog unless wipeLocalState() is invoked.
   */
  clearSession(): { deletedRows: number } {
    const db = this.requireDb();
    const tx = db.transaction(() => {
      const sessionDel = db
        .prepare("DELETE FROM provider_state_kv WHERE namespace = ?")
        .run(GMESSAGES_SESSION_NAMESPACE);
      const cursorDel = db
        .prepare("DELETE FROM provider_state_kv WHERE namespace = ?")
        .run(GMESSAGES_SYNC_CURSOR_NAMESPACE);
      return sessionDel.changes + cursorDel.changes;
    });
    return { deletedRows: tx() };
  }

  close(): void {
    if (this.db && this.db.open) {
      this.db.close();
    }
    this.db = null;
  }
}
