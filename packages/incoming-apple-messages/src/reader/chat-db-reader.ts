import fs from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import { getPermissionSettingsUrl } from "@mnevie/connector-kit/platform";
import { decodeAttributedBodyText } from "../decoder/typedstream.js";
import {
  verifySupportedChatDbSchema,
  type ChatDbCapabilities,
  type ChatDbSchemaFamily,
  type ChatDbSchemaUnsupportedResult,
  type CompiledChatDbQueries,
  type SqliteDatabase,
  type VerifySchemaOptions,
} from "./schema-guard.js";

export const COCOA_EPOCH_OFFSET_SEC = 978_307_200;
export const COCOA_NS_THRESHOLD = 1_000_000_000_000;
const DEFAULT_BUSY_TIMEOUT_MS = 2_500;
const DEFAULT_MAX_BUSY_RETRIES = 3;
const DEFAULT_TAIL_ROW_LOOKBACK = 64;
const DEFAULT_LOOKBACK_DAYS = 7;
const SQLITE_IN_CHUNK_SIZE = 500;

const MIN_VALID_UNIX_MS = Date.UTC(1990, 0, 1);
const MAX_VALID_UNIX_MS = Date.UTC(2200, 0, 1);

export function getDefaultChatDbPath(): string {
  return path.join(homedir(), "Library", "Messages", "chat.db");
}

export function cocoaTimestampToDate(
  raw: number | bigint | null | undefined,
): Date | null {
  if (raw === null || raw === undefined) {
    return null;
  }

  let unixMs: number;
  if (typeof raw === "bigint") {
    if (raw === 0n) {
      return null;
    }
    const abs = raw < 0n ? -raw : raw;
    if (abs >= BigInt(COCOA_NS_THRESHOLD)) {
      unixMs = Number(raw / 1_000_000n) + COCOA_EPOCH_OFFSET_SEC * 1000;
    } else {
      unixMs = Number(raw) * 1000 + COCOA_EPOCH_OFFSET_SEC * 1000;
    }
  } else {
    if (!Number.isFinite(raw) || raw === 0) {
      return null;
    }
    if (Math.abs(raw) >= COCOA_NS_THRESHOLD) {
      unixMs = Math.trunc(raw / 1_000_000) + COCOA_EPOCH_OFFSET_SEC * 1000;
    } else {
      unixMs = Math.round(raw * 1000) + COCOA_EPOCH_OFFSET_SEC * 1000;
    }
  }

  if (
    !Number.isFinite(unixMs) ||
    unixMs < MIN_VALID_UNIX_MS ||
    unixMs > MAX_VALID_UNIX_MS
  ) {
    return null;
  }

  const date = new Date(unixMs);
  return Number.isFinite(date.getTime()) ? date : null;
}

export function cocoaTimestampToIso(
  raw: number | bigint | null | undefined,
): string | null {
  const date = cocoaTimestampToDate(raw);
  return date ? date.toISOString() : null;
}

export function unixMsToCocoaNanoseconds(unixMs: number): number {
  if (!Number.isFinite(unixMs)) {
    throw new Error(`Invalid unixMs timestamp: ${String(unixMs)}`);
  }
  return Math.trunc((unixMs - COCOA_EPOCH_OFFSET_SEC * 1000) * 1_000_000);
}

export type FullDiskAccessProbeFailure =
  | {
      ok: false;
      status: "full_disk_access_denied";
      errorCode: "full_disk_access_denied";
      settingsUrl: string;
      message: string;
    }
  | {
      ok: false;
      status: "chat_db_not_found";
      errorCode: "chat_db_not_found";
      message: string;
    }
  | {
      ok: false;
      status: "chat_db_invalid";
      errorCode: "chat_db_invalid";
      message: string;
    }
  | {
      ok: false;
      status: "database_busy";
      errorCode: "chat_db_busy";
      message: string;
    }
  | {
      ok: false;
      status: "database_corrupt";
      errorCode: "chat_db_corrupt";
      message: string;
    };

export type FullDiskAccessProbeResult =
  | {
      ok: true;
      status: "granted";
    }
  | FullDiskAccessProbeFailure;

function extractErrorCode(err: unknown): string {
  if (typeof err === "object" && err !== null && "code" in err) {
    return String((err as { code?: unknown }).code ?? "");
  }
  return "";
}

function isBusyError(err: unknown): boolean {
  const code = extractErrorCode(err);
  return code === "SQLITE_BUSY" || code === "SQLITE_LOCKED";
}

function getMacFullDiskAccessSettingsUrl(): string {
  return (
    getPermissionSettingsUrl("full_disk_access", "macos") ??
    "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles"
  );
}

/**
 * Probes Apple Full Disk Access on `chat.db` by combining `fs.statSync` with
 * an actual read-only SQLite open + `SELECT 1 AS ok FROM sqlite_master LIMIT 1`.
 * Never reads any user message rows.
 */
export function checkFullDiskAccess(
  dbPath: string = getDefaultChatDbPath(),
  options: { timeoutMs?: number } = {},
): FullDiskAccessProbeResult {
  let stat: fs.Stats;
  try {
    stat = fs.statSync(dbPath);
  } catch (err) {
    const code = extractErrorCode(err);
    const message = err instanceof Error ? err.message : String(err);
    if (code === "ENOENT") {
      return {
        ok: false,
        status: "chat_db_not_found",
        errorCode: "chat_db_not_found",
        message: `Messages database not found at ${dbPath}`,
      };
    }
    if (code === "EPERM" || code === "EACCES") {
      return {
        ok: false,
        status: "full_disk_access_denied",
        errorCode: "full_disk_access_denied",
        settingsUrl: getMacFullDiskAccessSettingsUrl(),
        message,
      };
    }
    return {
      ok: false,
      status: "chat_db_invalid",
      errorCode: "chat_db_invalid",
      message,
    };
  }

  if (!stat.isFile()) {
    return {
      ok: false,
      status: "chat_db_invalid",
      errorCode: "chat_db_invalid",
      message: `Path is not a regular file: ${dbPath}`,
    };
  }

  let db: SqliteDatabase | undefined;
  try {
    db = new Database(dbPath, {
      readonly: true,
      fileMustExist: true,
      timeout: options.timeoutMs ?? DEFAULT_BUSY_TIMEOUT_MS,
    });
    db.pragma("query_only = ON");
    db.prepare("SELECT 1 AS ok FROM sqlite_master LIMIT 1").get();
    return { ok: true, status: "granted" };
  } catch (err) {
    const code = extractErrorCode(err);
    const message = err instanceof Error ? err.message : String(err);
    if (
      code === "SQLITE_AUTH" ||
      code === "SQLITE_CANTOPEN" ||
      code === "SQLITE_PERM" ||
      code === "EPERM" ||
      code === "EACCES"
    ) {
      return {
        ok: false,
        status: "full_disk_access_denied",
        errorCode: "full_disk_access_denied",
        settingsUrl: getMacFullDiskAccessSettingsUrl(),
        message,
      };
    }
    if (isBusyError(err)) {
      return {
        ok: false,
        status: "database_busy",
        errorCode: "chat_db_busy",
        message,
      };
    }
    if (code === "SQLITE_CORRUPT" || code === "SQLITE_NOTADB") {
      return {
        ok: false,
        status: "database_corrupt",
        errorCode: "chat_db_corrupt",
        message,
      };
    }
    return {
      ok: false,
      status: "full_disk_access_denied",
      errorCode: "full_disk_access_denied",
      settingsUrl: getMacFullDiskAccessSettingsUrl(),
      message,
    };
  } finally {
    try {
      db?.close();
    } catch {
      // ignore close errors during probe cleanup
    }
  }
}

export class ChatDbAccessError extends Error {
  readonly probe: FullDiskAccessProbeFailure;
  readonly errorCode: FullDiskAccessProbeFailure["errorCode"];

  constructor(probe: FullDiskAccessProbeFailure) {
    super(probe.message);
    this.name = "ChatDbAccessError";
    this.probe = probe;
    this.errorCode = probe.errorCode;
  }
}

export class ChatDbSchemaUnsupportedError extends Error {
  readonly details: ChatDbSchemaUnsupportedResult;
  readonly errorCode = "schema_unsupported" as const;
  readonly action = "requires_update" as const;
  readonly installationStatus = "requires_reconnect" as const;

  constructor(details: ChatDbSchemaUnsupportedResult) {
    super(details.reason);
    this.name = "ChatDbSchemaUnsupportedError";
    this.details = details;
  }
}

export interface ChatDbChatRow {
  rowId: number;
  guid: string;
  chatIdentifier: string;
  serviceName: string | null;
  displayName: string | null;
  style: number;
  groupId: string | null;
  lastAddressedHandle: string | null;
  accountLogin: string | null;
}

export interface ChatDbHandleRow {
  chatRowId?: number;
  rowId: number;
  id: string;
  service: string | null;
  uncanonicalizedId: string | null;
  country: string | null;
}

export interface ChatDbAttachmentRow {
  messageRowId: number;
  rowId: number;
  guid: string;
  filename: string | null;
  mimeType: string | null;
  uti: string | null;
  transferName: string | null;
  totalBytes: number | null;
  isSticker: boolean;
}

export interface ChatDbMessageRow {
  rowId: number;
  guid: string;
  text: string | null;
  decodedAttributedBody: string | null;
  resolvedText: string | null;
  handleId: number;
  service: string | null;
  dateCocoa: number | bigint | null;
  occurredAtIso: string | null;
  dateEditedCocoa: number | bigint | null;
  editedAtIso: string | null;
  dateRetractedCocoa: number | bigint | null;
  retractedAtIso: string | null;
  isFromMe: boolean;
  associatedMessageGuid: string | null;
  associatedMessageType: number;
  associatedMessageEmoji: string | null;
  threadOriginatorGuid: string | null;
  replyToGuid: string | null;
  dateReadCocoa: number | bigint | null;
  dateDeliveredCocoa: number | bigint | null;
  cacheHasAttachments: boolean;
  itemType: number;
  groupActionType: number;
  destinationCallerId: string | null;
  account: string | null;
  chatRowId: number | null;
  chatGuid: string | null;
  chatIdentifier: string | null;
  chatServiceName: string | null;
  chatDisplayName: string | null;
  chatStyle: number | null;
  chatGroupId: string | null;
  chatLastAddressedHandle: string | null;
  chatAccountLogin: string | null;
  handleIdentifier: string | null;
  handleService: string | null;
  handleUncanonicalizedId: string | null;
  handleCountry: string | null;
  attachments: ChatDbAttachmentRow[];
}

interface RawMessageQueryRow {
  rowId: number;
  guid: string;
  text: string | null;
  attributedBody: Buffer | Uint8Array | null;
  handleId: number | null;
  service: string | null;
  dateCocoa: number | bigint | null;
  dateEditedCocoa: number | bigint | null;
  dateRetractedCocoa: number | bigint | null;
  isFromMe: number | null;
  associatedMessageGuid: string | null;
  associatedMessageType: number | null;
  associatedMessageEmoji: string | null;
  threadOriginatorGuid: string | null;
  replyToGuid: string | null;
  dateReadCocoa: number | bigint | null;
  dateDeliveredCocoa: number | bigint | null;
  cacheHasAttachments: number | null;
  itemType: number | null;
  groupActionType: number | null;
  destinationCallerId: string | null;
  account: string | null;
  chatRowId: number | null;
  chatGuid: string | null;
  chatIdentifier: string | null;
  chatServiceName: string | null;
  chatDisplayName: string | null;
  chatStyle: number | null;
  chatGroupId: string | null;
  chatLastAddressedHandle: string | null;
  chatAccountLogin: string | null;
  handleIdentifier: string | null;
  handleService: string | null;
  handleUncanonicalizedId: string | null;
  handleCountry: string | null;
}

interface RawAttachmentQueryRow {
  messageRowId: number;
  rowId: number;
  guid: string;
  filename: string | null;
  mimeType: string | null;
  uti: string | null;
  transferName: string | null;
  totalBytes: number | null;
  isSticker: number | null;
}

function normalizeMessageText(raw: string | null | undefined): string | null {
  if (typeof raw !== "string") {
    return null;
  }
  const cleaned = raw.replace(/\uFFFC/g, "").trim();
  return cleaned.length > 0 ? cleaned : null;
}

export interface ChatDbReaderOpenOptions {
  dbPath?: string;
  busyTimeoutMs?: number;
  maxBusyRetries?: number;
  schemaOptions?: VerifySchemaOptions;
  onBusyRetry?: (attempt: number, err: unknown) => void;
}

export interface ReadMessagesAfterRowIdOptions {
  afterRowId: number;
  minDateCocoaRaw?: number | null;
  limit?: number;
}

export interface ReadMutatedMessagesWindowOptions {
  maxRowId: number;
  minDateCocoaRaw?: number;
  minMutationCocoaRaw?: number | null;
  lookbackDays?: number;
  tailRowLookback?: number;
  limit?: number;
}

export class ChatDbReader {
  private readonly db: SqliteDatabase;
  private readonly queries: CompiledChatDbQueries;
  private readonly maxBusyRetries: number;
  private readonly onBusyRetry?: (attempt: number, err: unknown) => void;
  private closed = false;

  readonly dbPath: string;
  readonly capabilities: ChatDbCapabilities;
  readonly schemaFamily: ChatDbSchemaFamily;
  readonly clientVersion: number | null;
  readonly dbVersion: string | null;

  private constructor(params: {
    db: SqliteDatabase;
    dbPath: string;
    capabilities: ChatDbCapabilities;
    schemaFamily: ChatDbSchemaFamily;
    clientVersion: number | null;
    dbVersion: string | null;
    queries: CompiledChatDbQueries;
    maxBusyRetries: number;
    onBusyRetry?: (attempt: number, err: unknown) => void;
  }) {
    this.db = params.db;
    this.dbPath = params.dbPath;
    this.capabilities = params.capabilities;
    this.schemaFamily = params.schemaFamily;
    this.clientVersion = params.clientVersion;
    this.dbVersion = params.dbVersion;
    this.queries = params.queries;
    this.maxBusyRetries = params.maxBusyRetries;
    this.onBusyRetry = params.onBusyRetry;
  }

  /**
   * Opens `chat.db` in strictly read-only, WAL-safe mode (without `?immutable=1`),
   * enforces `PRAGMA query_only = ON`, and verifies the schema signature fail-closed.
   */
  static open(options: ChatDbReaderOpenOptions = {}): ChatDbReader {
    const dbPath = options.dbPath ?? getDefaultChatDbPath();
    const busyTimeoutMs = options.busyTimeoutMs ?? DEFAULT_BUSY_TIMEOUT_MS;
    const probe = checkFullDiskAccess(dbPath, { timeoutMs: busyTimeoutMs });
    if (!probe.ok) {
      throw new ChatDbAccessError(probe);
    }

    const db = new Database(dbPath, {
      readonly: true,
      fileMustExist: true,
      timeout: busyTimeoutMs,
    });

    try {
      db.pragma("query_only = ON");
      const schemaResult = verifySupportedChatDbSchema(db, options.schemaOptions);
      if (!schemaResult.supported) {
        throw new ChatDbSchemaUnsupportedError(schemaResult);
      }

      return new ChatDbReader({
        db,
        dbPath,
        capabilities: schemaResult.capabilities,
        schemaFamily: schemaResult.schemaFamily,
        clientVersion: schemaResult.clientVersion,
        dbVersion: schemaResult.dbVersion,
        queries: schemaResult.queries,
        maxBusyRetries: options.maxBusyRetries ?? DEFAULT_MAX_BUSY_RETRIES,
        onBusyRetry: options.onBusyRetry,
      });
    } catch (err) {
      try {
        db.close();
      } catch {
        // ignore close failure
      }
      throw err;
    }
  }

  private assertOpen(): void {
    if (this.closed || !this.db.open) {
      throw new Error("ChatDbReader is closed");
    }
  }

  private withBusyRetry<T>(fn: () => T): T {
    this.assertOpen();
    let attempt = 0;
    while (true) {
      try {
        return fn();
      } catch (err) {
        if (!isBusyError(err) || attempt >= this.maxBusyRetries) {
          throw err;
        }
        attempt += 1;
        this.onBusyRetry?.(attempt, err);
      }
    }
  }

  listChats(options: { limit?: number; offset?: number } = {}): ChatDbChatRow[] {
    const limit = Math.max(1, Math.trunc(options.limit ?? 500));
    const offset = Math.max(0, Math.trunc(options.offset ?? 0));
    return this.withBusyRetry(() =>
      this.db
        .prepare<[number, number], ChatDbChatRow>(this.queries.listChatsSql)
        .all(limit, offset),
    );
  }

  getChatParticipants(chatRowId: number): ChatDbHandleRow[] {
    return this.withBusyRetry(() =>
      this.db
        .prepare<[number], ChatDbHandleRow>(this.queries.getChatParticipantsSql)
        .all(chatRowId),
    );
  }

  getParticipantsForChatIds(
    chatRowIds: readonly number[],
  ): Map<number, ChatDbHandleRow[]> {
    const result = new Map<number, ChatDbHandleRow[]>();
    if (chatRowIds.length === 0) {
      return result;
    }

    const uniqueIds = Array.from(new Set(chatRowIds));
    for (let i = 0; i < uniqueIds.length; i += SQLITE_IN_CHUNK_SIZE) {
      const chunk = uniqueIds.slice(i, i + SQLITE_IN_CHUNK_SIZE);
      const placeholders = chunk.map(() => "?").join(", ");
      const sql = this.queries.getParticipantsForChatIdsTemplate.replace(
        "__PLACEHOLDERS__",
        placeholders,
      );
      const rows = this.withBusyRetry(() =>
        this.db.prepare<number[], ChatDbHandleRow>(sql).all(...chunk),
      );
      for (const row of rows) {
        const chatId = row.chatRowId;
        if (chatId === undefined) continue;
        const list = result.get(chatId);
        if (list) {
          list.push(row);
        } else {
          result.set(chatId, [row]);
        }
      }
    }
    return result;
  }

  getMaxMessageRowId(): number {
    return this.withBusyRetry(() => {
      const row = this.db
        .prepare<[], { maxRowId: number }>(this.queries.getMaxMessageRowIdSql)
        .get();
      return row?.maxRowId ?? 0;
    });
  }

  readAttachmentsForMessageIds(
    messageRowIds: readonly number[],
  ): Map<number, ChatDbAttachmentRow[]> {
    const result = new Map<number, ChatDbAttachmentRow[]>();
    if (messageRowIds.length === 0) {
      return result;
    }

    const uniqueIds = Array.from(new Set(messageRowIds));
    for (let i = 0; i < uniqueIds.length; i += SQLITE_IN_CHUNK_SIZE) {
      const chunk = uniqueIds.slice(i, i + SQLITE_IN_CHUNK_SIZE);
      const placeholders = chunk.map(() => "?").join(", ");
      const sql = this.queries.readAttachmentsForMessageIdsTemplate.replace(
        "__PLACEHOLDERS__",
        placeholders,
      );
      const rows = this.withBusyRetry(() =>
        this.db.prepare<number[], RawAttachmentQueryRow>(sql).all(...chunk),
      );
      for (const row of rows) {
        const mapped: ChatDbAttachmentRow = {
          messageRowId: row.messageRowId,
          rowId: row.rowId,
          guid: row.guid,
          filename: row.filename,
          mimeType: row.mimeType,
          uti: row.uti,
          transferName: row.transferName,
          totalBytes: row.totalBytes,
          isSticker: Boolean(row.isSticker),
        };
        const existing = result.get(row.messageRowId);
        if (existing) {
          existing.push(mapped);
        } else {
          result.set(row.messageRowId, [mapped]);
        }
      }
    }
    return result;
  }

  private hydrateMessageRows(rawRows: RawMessageQueryRow[]): ChatDbMessageRow[] {
    if (rawRows.length === 0) {
      return [];
    }
    const attachmentsByMessageId = this.readAttachmentsForMessageIds(
      rawRows.map((r) => r.rowId),
    );

    return rawRows.map((row) => {
      const decodedAttributedBody = decodeAttributedBodyText(row.attributedBody);
      const resolvedText =
        normalizeMessageText(row.text) ?? decodedAttributedBody ?? null;
      return {
        rowId: row.rowId,
        guid: row.guid,
        text: row.text,
        decodedAttributedBody,
        resolvedText,
        handleId: row.handleId ?? 0,
        service: row.service,
        dateCocoa: row.dateCocoa,
        occurredAtIso: cocoaTimestampToIso(row.dateCocoa),
        dateEditedCocoa: row.dateEditedCocoa,
        editedAtIso: cocoaTimestampToIso(row.dateEditedCocoa),
        dateRetractedCocoa: row.dateRetractedCocoa,
        retractedAtIso: cocoaTimestampToIso(row.dateRetractedCocoa),
        isFromMe: Boolean(row.isFromMe),
        associatedMessageGuid: row.associatedMessageGuid,
        associatedMessageType: row.associatedMessageType ?? 0,
        associatedMessageEmoji: row.associatedMessageEmoji,
        threadOriginatorGuid: row.threadOriginatorGuid,
        replyToGuid: row.replyToGuid,
        dateReadCocoa: row.dateReadCocoa,
        dateDeliveredCocoa: row.dateDeliveredCocoa,
        cacheHasAttachments: Boolean(row.cacheHasAttachments),
        itemType: row.itemType ?? 0,
        groupActionType: row.groupActionType ?? 0,
        destinationCallerId: row.destinationCallerId,
        account: row.account,
        chatRowId: row.chatRowId,
        chatGuid: row.chatGuid,
        chatIdentifier: row.chatIdentifier,
        chatServiceName: row.chatServiceName,
        chatDisplayName: row.chatDisplayName,
        chatStyle: row.chatStyle,
        chatGroupId: row.chatGroupId,
        chatLastAddressedHandle: row.chatLastAddressedHandle,
        chatAccountLogin: row.chatAccountLogin,
        handleIdentifier: row.handleIdentifier,
        handleService: row.handleService,
        handleUncanonicalizedId: row.handleUncanonicalizedId,
        handleCountry: row.handleCountry,
        attachments: attachmentsByMessageId.get(row.rowId) ?? [],
      };
    });
  }

  /**
   * Incremental ROWID cursor read for newly inserted messages (`m.ROWID > afterRowId`).
   */
  readMessagesAfterRowId(
    options: ReadMessagesAfterRowIdOptions,
  ): ChatDbMessageRow[] {
    const afterRowId = Math.max(0, Math.trunc(options.afterRowId));
    const minDate = options.minDateCocoaRaw ?? null;
    const limit = Math.max(1, Math.trunc(options.limit ?? 200));
    const rawRows = this.withBusyRetry(() =>
      this.db
        .prepare<[number, number | null, number | null, number], RawMessageQueryRow>(
          this.queries.readMessagesAfterRowIdSql,
        )
        .all(afterRowId, minDate, minDate, limit),
    );
    return this.hydrateMessageRows(rawRows);
  }

  /**
   * Bounded consistency resync window for previously seen ROWIDs (`<= maxRowId`)
   * that were edited (`date_edited != 0`) or unsent (`date_retracted != 0`), plus
   * an optional `tailRowLookback` window to catch delayed `chat_message_join` rows.
   */
  readMutatedMessagesInWindow(
    options: ReadMutatedMessagesWindowOptions,
  ): ChatDbMessageRow[] {
    const maxRowId = Math.max(0, Math.trunc(options.maxRowId));
    const lookbackDays = options.lookbackDays ?? DEFAULT_LOOKBACK_DAYS;
    const minDateCocoaRaw =
      options.minDateCocoaRaw ??
      unixMsToCocoaNanoseconds(Date.now() - lookbackDays * 86_400_000);
    const minMutation = options.minMutationCocoaRaw ?? null;
    const tailRowLookback = Math.max(
      0,
      Math.trunc(options.tailRowLookback ?? DEFAULT_TAIL_ROW_LOOKBACK),
    );
    const tailThresholdRowId = Math.max(0, maxRowId - tailRowLookback);
    const limit = Math.max(1, Math.trunc(options.limit ?? 500));

    const rawRows = this.withBusyRetry(() =>
      this.db
        .prepare<
          [
            number,
            number,
            number | null,
            number | null,
            number | null,
            number | null,
            number,
            number,
          ],
          RawMessageQueryRow
        >(this.queries.readMutatedMessagesInWindowSql)
        .all(
          maxRowId,
          minDateCocoaRaw,
          minMutation,
          minMutation,
          minMutation,
          minMutation,
          tailThresholdRowId,
          limit,
        ),
    );
    return this.hydrateMessageRows(rawRows);
  }

  close(): void {
    if (!this.closed) {
      this.closed = true;
      if (this.db.open) {
        this.db.close();
      }
    }
  }
}
