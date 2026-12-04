import type Database from "better-sqlite3-multiple-ciphers";

export type SqliteDatabase = Database.Database;

export const MIN_SUPPORTED_CLIENT_VERSION = 16_000;

export const REQUIRED_CHAT_DB_TABLES = [
  "message",
  "chat",
  "handle",
  "attachment",
  "chat_handle_join",
  "chat_message_join",
  "message_attachment_join",
] as const;

export type RequiredChatDbTable = (typeof REQUIRED_CHAT_DB_TABLES)[number];

export const REQUIRED_CHAT_DB_COLUMNS: Record<RequiredChatDbTable, readonly string[]> = {
  message: [
    "rowid",
    "guid",
    "text",
    "attributedbody",
    "handle_id",
    "service",
    "date",
    "date_edited",
    "date_retracted",
    "is_from_me",
    "associated_message_guid",
    "associated_message_type",
  ],
  chat: ["rowid", "guid", "chat_identifier", "service_name", "display_name", "style"],
  handle: ["rowid", "id", "service"],
  attachment: [
    "rowid",
    "guid",
    "filename",
    "mime_type",
    "uti",
    "transfer_name",
    "total_bytes",
  ],
  chat_handle_join: ["chat_id", "handle_id"],
  chat_message_join: ["chat_id", "message_id"],
  message_attachment_join: ["message_id", "attachment_id"],
};

export const OPTIONAL_CHAT_DB_COLUMNS = {
  message: [
    "associated_message_emoji",
    "thread_originator_guid",
    "reply_to_guid",
    "date_read",
    "date_delivered",
    "cache_has_attachments",
    "item_type",
    "group_action_type",
    "destination_caller_id",
    "account",
  ],
  chat: ["group_id", "last_addressed_handle", "account_login"],
  attachment: ["is_sticker"],
  handle: ["uncanonicalized_id", "country"],
} as const;

export type ChatDbSchemaFamily =
  | "sonoma_14"
  | "sequoia_15_plus"
  | "tahoe_26"
  | "unknown";

export interface ChatDbCapabilities {
  hasAssociatedMessageEmoji: boolean;
  hasThreadOriginatorGuid: boolean;
  hasReplyToGuid: boolean;
  hasDateRead: boolean;
  hasDateDelivered: boolean;
  hasCacheHasAttachments: boolean;
  hasItemType: boolean;
  hasGroupActionType: boolean;
  hasDestinationCallerId: boolean;
  hasAccount: boolean;
  hasChatGroupId: boolean;
  hasChatLastAddressedHandle: boolean;
  hasChatAccountLogin: boolean;
  hasIsSticker: boolean;
  hasHandleUncanonicalizedId: boolean;
  hasHandleCountry: boolean;
}

export interface CompiledChatDbQueries {
  listChatsSql: string;
  getChatParticipantsSql: string;
  getParticipantsForChatIdsTemplate: string;
  getMaxMessageRowIdSql: string;
  readMessagesAfterRowIdSql: string;
  readMutatedMessagesInWindowSql: string;
  readAttachmentsForMessageIdsTemplate: string;
}

export interface ChatDbSchemaInspection {
  tables: Set<string>;
  columnsByTable: Record<string, Set<string>>;
  missingTables: string[];
  missingColumns: Array<{ table: string; column: string }>;
  hasPropertiesTable: boolean;
  clientVersionRaw: string | null;
  clientVersion: number | null;
  clientVersionMalformed: boolean;
  dbVersion: string | null;
  capabilities: ChatDbCapabilities;
  schemaFamily: ChatDbSchemaFamily;
}

export interface VerifySchemaOptions {
  minClientVersion?: number;
  maxClientVersion?: number;
  requirePropertiesTable?: boolean;
}

export interface ChatDbSchemaSupportedResult {
  supported: true;
  schemaFamily: ChatDbSchemaFamily;
  clientVersion: number | null;
  dbVersion: string | null;
  capabilities: ChatDbCapabilities;
  queries: CompiledChatDbQueries;
}

export interface ChatDbSchemaUnsupportedResult {
  supported: false;
  errorCode: "schema_unsupported";
  action: "requires_update";
  installationStatus: "requires_reconnect";
  reason: string;
  missingTables: string[];
  missingColumns: Array<{ table: string; column: string }>;
  clientVersion: number | null;
  dbVersion: string | null;
}

export type ChatDbSchemaCheckResult =
  | ChatDbSchemaSupportedResult
  | ChatDbSchemaUnsupportedResult;

interface SqliteMasterRow {
  name: string;
}

interface PragmaTableInfoRow {
  name: string;
}

interface SqlitePropertyRow {
  key: string;
  value: unknown;
}

function hasCol(
  columnsByTable: Record<string, Set<string>>,
  table: string,
  column: string,
): boolean {
  return columnsByTable[table]?.has(column.toLowerCase()) ?? false;
}

function classifySchemaFamily(
  capabilities: ChatDbCapabilities,
  clientVersion: number | null,
  missingTables: string[],
  missingColumns: Array<{ table: string; column: string }>,
): ChatDbSchemaFamily {
  if (missingTables.length > 0 || missingColumns.length > 0) {
    return "unknown";
  }
  if (capabilities.hasAssociatedMessageEmoji) {
    if (clientVersion !== null && clientVersion >= 19_000) {
      return "tahoe_26";
    }
    return "sequoia_15_plus";
  }
  return "sonoma_14";
}

export function buildChatDbQueries(
  capabilities: ChatDbCapabilities,
): CompiledChatDbQueries {
  const listChatsSql = [
    "SELECT",
    "  c.ROWID AS rowId,",
    "  c.guid AS guid,",
    "  c.chat_identifier AS chatIdentifier,",
    "  c.service_name AS serviceName,",
    "  c.display_name AS displayName,",
    "  c.style AS style,",
    capabilities.hasChatGroupId ? "  c.group_id AS groupId," : "  NULL AS groupId,",
    capabilities.hasChatLastAddressedHandle
      ? "  c.last_addressed_handle AS lastAddressedHandle,"
      : "  NULL AS lastAddressedHandle,",
    capabilities.hasChatAccountLogin
      ? "  c.account_login AS accountLogin"
      : "  NULL AS accountLogin",
    "FROM chat c",
    "ORDER BY c.ROWID ASC",
    "LIMIT ? OFFSET ?",
  ].join("\n");

  const participantSelect = [
    "SELECT",
    "  chj.chat_id AS chatRowId,",
    "  h.ROWID AS rowId,",
    "  h.id AS id,",
    "  h.service AS service,",
    capabilities.hasHandleUncanonicalizedId
      ? "  h.uncanonicalized_id AS uncanonicalizedId,"
      : "  NULL AS uncanonicalizedId,",
    capabilities.hasHandleCountry ? "  h.country AS country" : "  NULL AS country",
    "FROM chat_handle_join chj",
    "INNER JOIN handle h ON h.ROWID = chj.handle_id",
  ];

  const getChatParticipantsSql = [
    ...participantSelect,
    "WHERE chj.chat_id = ?",
    "ORDER BY h.ROWID ASC",
  ].join("\n");

  const getParticipantsForChatIdsTemplate = [
    ...participantSelect,
    "WHERE chj.chat_id IN (__PLACEHOLDERS__)",
    "ORDER BY chj.chat_id ASC, h.ROWID ASC",
  ].join("\n");

  const getMaxMessageRowIdSql =
    "SELECT COALESCE(MAX(ROWID), 0) AS maxRowId FROM message";

  const messageSelectClause = [
    "SELECT",
    "  m.ROWID AS rowId,",
    "  m.guid AS guid,",
    "  m.text AS text,",
    "  m.attributedBody AS attributedBody,",
    "  m.handle_id AS handleId,",
    "  m.service AS service,",
    "  m.date AS dateCocoa,",
    "  m.date_edited AS dateEditedCocoa,",
    "  m.date_retracted AS dateRetractedCocoa,",
    "  m.is_from_me AS isFromMe,",
    "  m.associated_message_guid AS associatedMessageGuid,",
    "  m.associated_message_type AS associatedMessageType,",
    capabilities.hasAssociatedMessageEmoji
      ? "  m.associated_message_emoji AS associatedMessageEmoji,"
      : "  NULL AS associatedMessageEmoji,",
    capabilities.hasThreadOriginatorGuid
      ? "  m.thread_originator_guid AS threadOriginatorGuid,"
      : "  NULL AS threadOriginatorGuid,",
    capabilities.hasReplyToGuid
      ? "  m.reply_to_guid AS replyToGuid,"
      : "  NULL AS replyToGuid,",
    capabilities.hasDateRead
      ? "  m.date_read AS dateReadCocoa,"
      : "  NULL AS dateReadCocoa,",
    capabilities.hasDateDelivered
      ? "  m.date_delivered AS dateDeliveredCocoa,"
      : "  NULL AS dateDeliveredCocoa,",
    capabilities.hasCacheHasAttachments
      ? "  m.cache_has_attachments AS cacheHasAttachments,"
      : "  0 AS cacheHasAttachments,",
    capabilities.hasItemType ? "  m.item_type AS itemType," : "  0 AS itemType,",
    capabilities.hasGroupActionType
      ? "  m.group_action_type AS groupActionType,"
      : "  0 AS groupActionType,",
    capabilities.hasDestinationCallerId
      ? "  m.destination_caller_id AS destinationCallerId,"
      : "  NULL AS destinationCallerId,",
    capabilities.hasAccount ? "  m.account AS account," : "  NULL AS account,",
    "  c.ROWID AS chatRowId,",
    "  c.guid AS chatGuid,",
    "  c.chat_identifier AS chatIdentifier,",
    "  c.service_name AS chatServiceName,",
    "  c.display_name AS chatDisplayName,",
    "  c.style AS chatStyle,",
    capabilities.hasChatGroupId
      ? "  c.group_id AS chatGroupId,"
      : "  NULL AS chatGroupId,",
    capabilities.hasChatLastAddressedHandle
      ? "  c.last_addressed_handle AS chatLastAddressedHandle,"
      : "  NULL AS chatLastAddressedHandle,",
    capabilities.hasChatAccountLogin
      ? "  c.account_login AS chatAccountLogin,"
      : "  NULL AS chatAccountLogin,",
    "  h.id AS handleIdentifier,",
    "  h.service AS handleService,",
    capabilities.hasHandleUncanonicalizedId
      ? "  h.uncanonicalized_id AS handleUncanonicalizedId,"
      : "  NULL AS handleUncanonicalizedId,",
    capabilities.hasHandleCountry
      ? "  h.country AS handleCountry"
      : "  NULL AS handleCountry",
    "FROM message m",
    "LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID",
    "LEFT JOIN chat c ON c.ROWID = cmj.chat_id",
    "LEFT JOIN handle h ON h.ROWID = m.handle_id",
  ].join("\n");

  const readMessagesAfterRowIdSql = [
    messageSelectClause,
    "WHERE m.ROWID > ? AND (? IS NULL OR m.date >= ?)",
    "ORDER BY m.ROWID ASC, cmj.chat_id ASC",
    "LIMIT ?",
  ].join("\n");

  const readMutatedMessagesInWindowSql = [
    messageSelectClause,
    "WHERE m.ROWID <= ? AND (",
    "  (",
    "    m.date >= ?",
    "    AND (",
    "      (m.date_edited IS NOT NULL AND m.date_edited != 0 AND (? IS NULL OR m.date_edited >= ?))",
    "      OR (m.date_retracted IS NOT NULL AND m.date_retracted != 0 AND (? IS NULL OR m.date_retracted >= ?))",
    "    )",
    "  )",
    "  OR m.ROWID > ?",
    ")",
    "ORDER BY m.ROWID ASC, cmj.chat_id ASC",
    "LIMIT ?",
  ].join("\n");

  const readAttachmentsForMessageIdsTemplate = [
    "SELECT",
    "  maj.message_id AS messageRowId,",
    "  a.ROWID AS rowId,",
    "  a.guid AS guid,",
    "  a.filename AS filename,",
    "  a.mime_type AS mimeType,",
    "  a.uti AS uti,",
    "  a.transfer_name AS transferName,",
    "  a.total_bytes AS totalBytes,",
    capabilities.hasIsSticker ? "  a.is_sticker AS isSticker" : "  0 AS isSticker",
    "FROM message_attachment_join maj",
    "INNER JOIN attachment a ON a.ROWID = maj.attachment_id",
    "WHERE maj.message_id IN (__PLACEHOLDERS__)",
    "ORDER BY maj.message_id ASC, a.ROWID ASC",
  ].join("\n");

  return {
    listChatsSql,
    getChatParticipantsSql,
    getParticipantsForChatIdsTemplate,
    getMaxMessageRowIdSql,
    readMessagesAfterRowIdSql,
    readMutatedMessagesInWindowSql,
    readAttachmentsForMessageIdsTemplate,
  };
}

/**
 * Inspects `chat.db` structure via `sqlite_master`, `PRAGMA table_info`, and
 * `_SqliteDatabaseProperties` without querying any message, handle, or chat rows.
 */
export function inspectChatDbSchema(db: SqliteDatabase): ChatDbSchemaInspection {
  const tableRows = db
    .prepare<[], SqliteMasterRow>(
      "SELECT name FROM sqlite_master WHERE type = 'table'",
    )
    .all();

  const tables = new Set<string>();
  const actualTableNameByLower = new Map<string, string>();
  for (const row of tableRows) {
    const lower = row.name.toLowerCase();
    tables.add(lower);
    if (!actualTableNameByLower.has(lower)) {
      actualTableNameByLower.set(lower, row.name);
    }
  }

  const columnsByTable: Record<string, Set<string>> = {};
  const missingTables: string[] = [];
  const missingColumns: Array<{ table: string; column: string }> = [];

  for (const reqTable of REQUIRED_CHAT_DB_TABLES) {
    const actualName = actualTableNameByLower.get(reqTable);
    if (!actualName) {
      missingTables.push(reqTable);
      continue;
    }

    const escaped = actualName.replace(/"/g, '""');
    const colRows = db
      .prepare<[], PragmaTableInfoRow>(`PRAGMA table_info("${escaped}")`)
      .all();
    const colSet = new Set(colRows.map((c) => c.name.toLowerCase()));
    columnsByTable[reqTable] = colSet;

    for (const reqCol of REQUIRED_CHAT_DB_COLUMNS[reqTable]) {
      if (!colSet.has(reqCol.toLowerCase())) {
        missingColumns.push({ table: reqTable, column: reqCol });
      }
    }
  }

  const capabilities: ChatDbCapabilities = {
    hasAssociatedMessageEmoji: hasCol(
      columnsByTable,
      "message",
      "associated_message_emoji",
    ),
    hasThreadOriginatorGuid: hasCol(
      columnsByTable,
      "message",
      "thread_originator_guid",
    ),
    hasReplyToGuid: hasCol(columnsByTable, "message", "reply_to_guid"),
    hasDateRead: hasCol(columnsByTable, "message", "date_read"),
    hasDateDelivered: hasCol(columnsByTable, "message", "date_delivered"),
    hasCacheHasAttachments: hasCol(
      columnsByTable,
      "message",
      "cache_has_attachments",
    ),
    hasItemType: hasCol(columnsByTable, "message", "item_type"),
    hasGroupActionType: hasCol(columnsByTable, "message", "group_action_type"),
    hasDestinationCallerId: hasCol(
      columnsByTable,
      "message",
      "destination_caller_id",
    ),
    hasAccount: hasCol(columnsByTable, "message", "account"),
    hasChatGroupId: hasCol(columnsByTable, "chat", "group_id"),
    hasChatLastAddressedHandle: hasCol(
      columnsByTable,
      "chat",
      "last_addressed_handle",
    ),
    hasChatAccountLogin: hasCol(columnsByTable, "chat", "account_login"),
    hasIsSticker: hasCol(columnsByTable, "attachment", "is_sticker"),
    hasHandleUncanonicalizedId: hasCol(
      columnsByTable,
      "handle",
      "uncanonicalized_id",
    ),
    hasHandleCountry: hasCol(columnsByTable, "handle", "country"),
  };

  const propertiesTableActual = actualTableNameByLower.get(
    "_sqlitedatabaseproperties",
  );
  const hasPropertiesTable = Boolean(propertiesTableActual);
  let clientVersionRaw: string | null = null;
  let clientVersion: number | null = null;
  let clientVersionMalformed = false;
  let dbVersion: string | null = null;

  if (propertiesTableActual) {
    const escapedProps = propertiesTableActual.replace(/"/g, '""');
    try {
      const propRows = db
        .prepare<[], SqlitePropertyRow>(
          `SELECT key, value FROM "${escapedProps}"`,
        )
        .all();
      for (const prop of propRows) {
        if (prop.key === "_ClientVersion" && prop.value !== null && prop.value !== undefined) {
          clientVersionRaw = String(prop.value).trim();
          if (/^\d+$/.test(clientVersionRaw)) {
            clientVersion = Number.parseInt(clientVersionRaw, 10);
          } else {
            clientVersionMalformed = true;
          }
        } else if (prop.key === "DBVersion" && prop.value !== null && prop.value !== undefined) {
          dbVersion = String(prop.value).trim();
        }
      }
    } catch {
      clientVersionMalformed = true;
    }
  }

  const schemaFamily = classifySchemaFamily(
    capabilities,
    clientVersion,
    missingTables,
    missingColumns,
  );

  return {
    tables,
    columnsByTable,
    missingTables,
    missingColumns,
    hasPropertiesTable,
    clientVersionRaw,
    clientVersion,
    clientVersionMalformed,
    dbVersion,
    capabilities,
    schemaFamily,
  };
}

/**
 * Validates the opened `chat.db` schema and fails closed on unknown schema drift
 * or unsupported `_ClientVersion`, returning `schema_unsupported` / `requires_update`.
 */
export function verifySupportedChatDbSchema(
  db: SqliteDatabase,
  options: VerifySchemaOptions = {},
): ChatDbSchemaCheckResult {
  const minClientVersion =
    options.minClientVersion ?? MIN_SUPPORTED_CLIENT_VERSION;
  const inspection = inspectChatDbSchema(db);

  const fail = (reason: string): ChatDbSchemaUnsupportedResult => ({
    supported: false,
    errorCode: "schema_unsupported",
    action: "requires_update",
    installationStatus: "requires_reconnect",
    reason,
    missingTables: inspection.missingTables,
    missingColumns: inspection.missingColumns,
    clientVersion: inspection.clientVersion,
    dbVersion: inspection.dbVersion,
  });

  if (inspection.missingTables.length > 0) {
    return fail(
      `Missing required chat.db tables: ${inspection.missingTables.join(", ")}`,
    );
  }

  if (inspection.missingColumns.length > 0) {
    const formatted = inspection.missingColumns
      .map((c) => `${c.table}.${c.column}`)
      .join(", ");
    return fail(`Missing required chat.db columns: ${formatted}`);
  }

  if (options.requirePropertiesTable && !inspection.hasPropertiesTable) {
    return fail("Missing required _SqliteDatabaseProperties metadata table");
  }

  if (inspection.clientVersionMalformed) {
    return fail(
      `Malformed _ClientVersion in _SqliteDatabaseProperties: ${inspection.clientVersionRaw ?? "unreadable"}`,
    );
  }

  if (inspection.clientVersion !== null) {
    if (inspection.clientVersion < minClientVersion) {
      return fail(
        `Unsupported chat.db _ClientVersion ${inspection.clientVersion} (< ${minClientVersion})`,
      );
    }
    if (
      options.maxClientVersion !== undefined &&
      inspection.clientVersion > options.maxClientVersion
    ) {
      return fail(
        `Unsupported newer chat.db _ClientVersion ${inspection.clientVersion} (> ${options.maxClientVersion})`,
      );
    }
  } else if (options.requirePropertiesTable) {
    return fail("Missing _ClientVersion in _SqliteDatabaseProperties");
  }

  const queries = buildChatDbQueries(inspection.capabilities);
  const statementsToCompile = [
    queries.listChatsSql,
    queries.getChatParticipantsSql,
    queries.getParticipantsForChatIdsTemplate.replace("__PLACEHOLDERS__", "?"),
    queries.getMaxMessageRowIdSql,
    queries.readMessagesAfterRowIdSql,
    queries.readMutatedMessagesInWindowSql,
    queries.readAttachmentsForMessageIdsTemplate.replace("__PLACEHOLDERS__", "?"),
  ];

  try {
    for (const sql of statementsToCompile) {
      // Compile-only verification; zero rows are read here.
      db.prepare(sql);
    }
  } catch (err) {
    const detail = err instanceof Error ? err.message : String(err);
    return fail(`Compiled chat.db SELECT validation failed: ${detail}`);
  }

  return {
    supported: true,
    schemaFamily: inspection.schemaFamily,
    clientVersion: inspection.clientVersion,
    dbVersion: inspection.dbVersion,
    capabilities: inspection.capabilities,
    queries,
  };
}
