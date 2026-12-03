import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import type { SecretStore } from "@mnevie/connector-kit/platform";
import {
  EncryptedDatabaseError,
  SQLITE_DEK_SECRET_KEY,
  type EncryptedConnectorStore,
} from "@mnevie/connector-kit/storage";
import { normalizeTextingConversationId } from "./texting-prefs.js";

const HEX_256_REGEX = /^[0-9a-f]{64}$/i;

export interface OpenTextingSpoolStoreOptions {
  store: EncryptedConnectorStore;
  secretStore: SecretStore;
  dekSecretKey?: string;
}

export interface SpoolPurgeResult {
  deletedEvents: number;
  scrubbedConversations: number;
}

function extractSqliteCode(err: unknown): string | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

export class TextingSpoolStore {
  readonly dbPath: string;
  private db: Database.Database | null;

  private constructor(options: { dbPath: string; db: Database.Database }) {
    this.dbPath = options.dbPath;
    this.db = options.db;
  }

  static async open(options: OpenTextingSpoolStoreOptions): Promise<TextingSpoolStore> {
    if (options.store.isClosed()) {
      throw new EncryptedDatabaseError(
        "database_closed",
        "Cannot open TextingSpoolStore when parent EncryptedConnectorStore is closed.",
      );
    }

    const dbPath = path.resolve(options.store.dbPath);
    const dekSecretKey = options.dekSecretKey ?? SQLITE_DEK_SECRET_KEY;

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
        `Failed to open encrypted spool database: ${err instanceof Error ? err.message : String(err)}`,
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
          `Spool database integrity check failed: ${String(quickCheckRows)}`,
        );
      }
      db.pragma("temp_store = MEMORY");
      db.pragma("journal_mode = WAL");
      db.pragma("synchronous = FULL");
      db.pragma("foreign_keys = ON");
      db.pragma("busy_timeout = 5000");

      const tableExists = db
        .prepare(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'outbound_spool'",
        )
        .get() as { name?: string } | undefined;
      if (!tableExists?.name) {
        throw new EncryptedDatabaseError(
          "wrong_key_or_corrupt",
          "Encrypted database is missing outbound_spool table.",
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
        `Encrypted spool database verification failed: ${err instanceof Error ? err.message : String(err)}`,
        { sqliteCode: extractSqliteCode(err), cause: err },
      );
    }

    return new TextingSpoolStore({ dbPath, db });
  }

  isClosed(): boolean {
    return !this.db || !this.db.open;
  }

  private requireDb(): Database.Database {
    if (!this.db || !this.db.open) {
      throw new EncryptedDatabaseError("database_closed", "TextingSpoolStore is closed.");
    }
    return this.db;
  }

  purgeExcludedConversationFromSpool(conversationExternalId: string): SpoolPurgeResult {
    return this.purgeExcludedConversationsFromSpool([conversationExternalId]);
  }

  purgeExcludedConversationsFromSpool(
    conversationExternalIds: Iterable<string>,
  ): SpoolPurgeResult {
    const excludedSet = new Set<string>();
    for (const id of conversationExternalIds) {
      const normalized = normalizeTextingConversationId(id);
      if (normalized) {
        excludedSet.add(normalized);
      }
    }
    if (excludedSet.size === 0) {
      return { deletedEvents: 0, scrubbedConversations: 0 };
    }
    return this.purgeSpoolWhere((convId) => excludedSet.has(convId));
  }

  purgeNonIncludedConversationsFromSpool(
    includedConversationIds: Iterable<string>,
  ): SpoolPurgeResult {
    const includedSet = new Set<string>();
    for (const id of includedConversationIds) {
      const normalized = normalizeTextingConversationId(id);
      if (normalized) {
        includedSet.add(normalized);
      }
    }
    return this.purgeSpoolWhere((convId) => !includedSet.has(convId));
  }

  private purgeSpoolWhere(shouldPurge: (convId: string) => boolean): SpoolPurgeResult {
    const db = this.requireDb();
    const tx = db.transaction(() => {
      const rows = db
        .prepare("SELECT seq, kind, payload_json FROM outbound_spool ORDER BY seq ASC")
        .all() as Array<{ seq: number; kind: string; payload_json: string }>;

      const deleteStmt = db.prepare("DELETE FROM outbound_spool WHERE seq = ?");
      const updateStmt = db.prepare(
        "UPDATE outbound_spool SET payload_json = ?, byte_size = ? WHERE seq = ?",
      );

      let deletedEvents = 0;
      let scrubbedConversations = 0;

      for (const row of rows) {
        let parsed: Record<string, unknown>;
        try {
          parsed = JSON.parse(row.payload_json) as Record<string, unknown>;
        } catch {
          continue;
        }
        const conv = parsed.conversation as Record<string, unknown> | undefined;
        const convId =
          typeof conv?.externalId === "string"
            ? normalizeTextingConversationId(conv.externalId)
            : "";
        if (!convId || !shouldPurge(convId)) {
          continue;
        }

        if (row.kind === "conversation.upserted") {
          const alreadyScrubbed =
            parsed.excluded === true &&
            !("members" in parsed) &&
            !("membersAdded" in parsed) &&
            !("membersRemoved" in parsed) &&
            !("rosterComplete" in parsed);
          if (alreadyScrubbed) {
            continue;
          }
          const title =
            typeof conv?.title === "string" && conv.title.trim() ? conv.title.trim() : undefined;
          const scrubbed = {
            sourceEventId: parsed.sourceEventId,
            kind: "conversation.upserted",
            occurredAt: parsed.occurredAt,
            mode: parsed.mode,
            conversation: {
              externalId: convId,
              type: conv?.type,
              ...(title ? { title } : {}),
            },
            excluded: true,
          };
          const nextJson = JSON.stringify(scrubbed);
          updateStmt.run(nextJson, Buffer.byteLength(nextJson, "utf8"), row.seq);
          scrubbedConversations += 1;
        } else if (
          row.kind === "message.created" ||
          row.kind === "message.edited" ||
          row.kind === "message.deleted" ||
          row.kind === "reaction.set"
        ) {
          const res = deleteStmt.run(row.seq);
          deletedEvents += res.changes;
        }
      }

      return { deletedEvents, scrubbedConversations };
    });

    return tx();
  }

  close(): void {
    if (this.db) {
      if (this.db.open) {
        this.db.close();
      }
      this.db = null;
    }
  }
}
