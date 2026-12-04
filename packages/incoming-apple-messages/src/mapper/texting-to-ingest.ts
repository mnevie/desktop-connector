import crypto from "node:crypto";
import { sanitizeErrorCode } from "@mnevie/connector-kit/diagnostics";
import { normalizeMediaMimeType } from "@mnevie/connector-kit/media";
import {
  LATE_ARRIVAL_THRESHOLD_SEC,
  TypedIdentifierSchema,
  type AccountProfileEvent,
  type ActorParticipant,
  type AttachmentKind,
  type ConversationRef,
  type ConversationType,
  type ConversationUpsertedEvent,
  type DeliveryMode,
  type HistoryCompletedEvent,
  type HistoryStartedEvent,
  type IdentityObservedEvent,
  type IngestEvent,
  type MessageAttachment,
  type MessageContentType,
  type MessageCreatedEvent,
  type MessageDeletedEvent,
  type MessageEditedEvent,
  type MessageTransport,
  type ReactionSetEvent,
  type TypedIdentifier,
} from "@mnevie/ingestion-protocol";
import {
  cocoaTimestampToDate,
  type ChatDbAttachmentRow,
  type ChatDbChatRow,
  type ChatDbHandleRow,
  type ChatDbMessageRow,
} from "../reader/chat-db-reader.js";

export const MIN_BACKFILL_DAYS = 1;
export const MAX_BACKFILL_DAYS = 7;

const MAX_EXTERNAL_ID_LEN = 512;
const MAX_DISPLAY_NAME_LEN = 256;
const MAX_TEXT_LEN = 100_000;
const MAX_GROUP_TITLE_HANDLES = 4;

const E164_MIN_7_DIGITS_REGEX = /^\+[1-9]\d{6,14}$/;
const SHORT_CODE_DIGITS_REGEX = /^\+?\d{1,6}$/;
const APPLE_PART_PREFIX_REGEX = /^(?:p:\d+\/|bp:)/i;
const ACCOUNT_LOGIN_PREFIX_REGEX = /^([pe]):(.*)$/i;

const STANDARD_TAPBACK_EMOJI: Readonly<Record<number, string>> = {
  2000: "❤️",
  2001: "👍",
  2002: "👎",
  2003: "😂",
  2004: "‼️",
  2005: "❓",
  3000: "❤️",
  3001: "👍",
  3002: "👎",
  3003: "😂",
  3004: "‼️",
  3005: "❓",
};

export type SyncWindowConfig =
  | {
      mode: "live";
      connectedAt: Date;
    }
  | {
      mode: "backfill";
      fromAt: Date;
      toAt: Date;
      reason?: "initial_catchup" | "migration_backfill" | "reconnect_resync";
    };

export function createLiveSyncWindow(
  connectedAt = new Date(),
): SyncWindowConfig {
  return {
    mode: "live",
    connectedAt,
  };
}

export function createBackfillSyncWindow(
  days: number,
  options: {
    now?: Date;
    reason?: "initial_catchup" | "migration_backfill" | "reconnect_resync";
  } = {},
): SyncWindowConfig {
  if (
    !Number.isFinite(days) ||
    days < MIN_BACKFILL_DAYS ||
    days > MAX_BACKFILL_DAYS
  ) {
    throw new Error(
      `Backfill window must be between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS} days (received ${String(days)}).`,
    );
  }
  const toAt = options.now ?? new Date();
  const fromAt = new Date(toAt.getTime() - Math.round(days * 86_400 * 1000));
  return {
    mode: "backfill",
    fromAt,
    toAt,
    reason: options.reason ?? "initial_catchup",
  };
}

export interface UnknownTransportInfo {
  rawService: string | null;
  fallback: "sms";
}

export interface TextingContactRecord {
  externalId: string;
  displayName?: string | null;
  phones?: readonly string[];
  emails?: readonly string[];
}

export interface TextingSelfAccount {
  externalId: string;
  displayName?: string;
  identifiers: TypedIdentifier[];
}

export interface TextingMapperPolicyContext {
  excludedConversationIds?: ReadonlySet<string> | readonly string[];
  includedConversationIds?: ReadonlySet<string> | readonly string[];
  attachmentsEnabledConversationIds?: ReadonlySet<string> | readonly string[];
  filterMode?: "opt_out" | "opt_in";
  syncFrom?: string | null;
  lateArrivalThresholdSec?: number;
}

export interface TextingMapperOptions {
  now?: () => number;
  syncWindow?: SyncWindowConfig;
  policy?: TextingMapperPolicyContext;
  selfAccount?: {
    accountLogin?: string | null;
    lastAddressedHandle?: string | null;
    displayName?: string | null;
  };
  contacts?: ReadonlyArray<TextingContactRecord>;
  onUnknownTransport?: (info: UnknownTransportInfo) => void;
}

function toNonEmptyString(
  value: unknown,
  maxLen: number,
): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  return trimmed.length > maxLen ? trimmed.slice(0, maxLen) : trimmed;
}

function cleanBodyText(value: string | null | undefined): string | undefined {
  if (typeof value !== "string") return undefined;
  return toNonEmptyString(value.replace(/\uFFFC/g, ""), MAX_TEXT_LEN);
}

function shortHash(value: string): string {
  return crypto.createHash("sha256").update(value).digest("hex").slice(0, 8);
}

export function formatMetadataSourceEventId(params: {
  prefix: string;
  externalId: string;
  digest: string;
  sourceEventNonce?: string | number;
}): string {
  const rawNonce =
    params.sourceEventNonce === undefined
      ? ""
      : String(params.sourceEventNonce).trim().slice(0, 64);
  const suffix = rawNonce ? `:${params.digest}:${rawNonce}` : `:${params.digest}`;
  const full = `${params.prefix}:${params.externalId}${suffix}`;
  if (full.length <= MAX_EXTERNAL_ID_LEN) {
    return full;
  }
  const hashedId = shortHash(params.externalId);
  const compact = `${params.prefix}:${hashedId}${suffix}`;
  if (compact.length <= MAX_EXTERNAL_ID_LEN) {
    return compact;
  }
  const maxPrefixLen = Math.max(
    1,
    MAX_EXTERNAL_ID_LEN - 1 - hashedId.length - suffix.length,
  );
  return `${params.prefix.slice(0, maxPrefixLen)}:${hashedId}${suffix}`.slice(
    0,
    MAX_EXTERNAL_ID_LEN,
  );
}

function toReadonlySet(
  input: ReadonlySet<string> | readonly string[] | undefined,
): ReadonlySet<string> {
  if (!input) return new Set();
  return input instanceof Set ? input : new Set(input);
}

/**
 * Resolves per-message `transport` from `message.service` -> `chat.service_name`.
 * Never returns `"texting"`; unknown services fall back to `"sms"` with sanitized telemetry.
 */
export function resolveTextingTransport(
  messageService?: string | null,
  chatServiceName?: string | null,
  onUnknownTransport?: (info: UnknownTransportInfo) => void,
): MessageTransport {
  const candidate =
    toNonEmptyString(messageService, 64) ??
    toNonEmptyString(chatServiceName, 64) ??
    null;

  if (candidate) {
    const lower = candidate.toLowerCase();
    if (lower === "imessage") return "imessage";
    if (lower === "rcs") return "rcs";
    if (lower === "sms") return "sms";
  }

  onUnknownTransport?.({
    rawService: candidate ? sanitizeErrorCode(candidate) : null,
    fallback: "sms",
  });
  return "sms";
}

/**
 * Strips Apple's `p:<handle>` / `e:<email>` prefix from `chat.account_login`.
 */
export function parseAccountLogin(raw?: string | null): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const match = ACCOUNT_LOGIN_PREFIX_REGEX.exec(trimmed);
  const extracted = (match ? match[2] : trimmed)?.trim() ?? "";
  return extracted.length > 0 ? extracted : null;
}

/**
 * Strips Apple's `p:<idx>/` and `bp:` prefixes from `associated_message_guid` /
 * `thread_originator_guid` / `reply_to_guid`.
 */
export function stripApplePartPrefix(raw?: string | null): string | null {
  if (typeof raw !== "string") return null;
  let current = raw.trim();
  if (!current) return null;
  // Strip chained prefixes (e.g. `p:0/bp:...` or `bp:GUID`) safely.
  for (let i = 0; i < 3; i += 1) {
    const next = current.replace(APPLE_PART_PREFIX_REGEX, "");
    if (next === current) break;
    current = next.trim();
  }
  return current.length > 0 ? current.slice(0, MAX_EXTERNAL_ID_LEN) : null;
}

export interface NormalizedHandleResult {
  normalizedHandle: string;
  identifiers: TypedIdentifier[];
  isAutomatedGuess: boolean;
}

export function normalizeTextingHandle(rawHandle: string): string {
  const trimmed = rawHandle.trim();
  if (!trimmed) return "";
  if (trimmed.includes("@")) {
    const emailLower = trimmed.toLowerCase();
    if (
      TypedIdentifierSchema.safeParse({ type: "email", value: emailLower }).success
    ) {
      return emailLower;
    }
  }
  const strippedPhone = trimmed.replace(/[\s().-]/g, "");
  if (E164_MIN_7_DIGITS_REGEX.test(strippedPhone)) {
    return strippedPhone;
  }
  return trimmed;
}

export function buildIdentifiersForHandle(
  rawHandle: string,
): NormalizedHandleResult {
  const trimmed = rawHandle.trim();
  if (!trimmed) {
    return {
      normalizedHandle: "unknown",
      identifiers: [{ type: "provider_user_id", value: "apple_handle:unknown" }],
      isAutomatedGuess: false,
    };
  }

  if (trimmed.includes("@")) {
    const emailLower = trimmed.toLowerCase();
    if (
      TypedIdentifierSchema.safeParse({ type: "email", value: emailLower }).success
    ) {
      return {
        normalizedHandle: emailLower,
        identifiers: [{ type: "email", value: emailLower }],
        isAutomatedGuess: false,
      };
    }
  }

  const strippedPhone = trimmed.replace(/[\s().-]/g, "");
  if (E164_MIN_7_DIGITS_REGEX.test(strippedPhone)) {
    return {
      normalizedHandle: strippedPhone,
      identifiers: [{ type: "phone_e164", value: strippedPhone }],
      isAutomatedGuess: false,
    };
  }

  // Short codes (<=6 digits), alphanumeric sender IDs, or non-E.164 handles
  const encoded = encodeURIComponent(trimmed);
  const value = `apple_handle:${encoded}`.slice(0, 320);
  const isShortCodeOrAlpha =
    SHORT_CODE_DIGITS_REGEX.test(strippedPhone) || /[A-Za-z]/.test(trimmed);

  return {
    normalizedHandle: trimmed,
    identifiers: [{ type: "provider_user_id", value }],
    isAutomatedGuess: isShortCodeOrAlpha,
  };
}

export function resolveConversationType(params: {
  guid?: string | null;
  chatIdentifier?: string | null;
  style?: number | null;
}): ConversationType {
  if (params.style === 43) {
    return "group";
  }
  if (params.style === 45) {
    return "direct";
  }
  const guid = params.guid ?? "";
  const chatId = params.chatIdentifier ?? "";
  if (guid.includes(";+;") || chatId.startsWith("chat")) {
    return "group";
  }
  return "direct";
}

function inferAttachmentKind(attachment: ChatDbAttachmentRow): AttachmentKind {
  const mime = (attachment.mimeType ?? "").toLowerCase();
  const uti = (attachment.uti ?? "").toLowerCase();
  const fileName = (
    attachment.transferName ??
    attachment.filename ??
    ""
  ).toLowerCase();

  if (attachment.isSticker || uti.includes("sticker")) {
    return "sticker";
  }
  if (mime === "text/calendar" || uti.includes("ical") || fileName.endsWith(".ics")) {
    return "calendar_invite";
  }
  if (
    mime === "text/vcard" ||
    mime === "text/x-vcard" ||
    uti.includes("vcard") ||
    fileName.endsWith(".vcf")
  ) {
    return "contact";
  }
  if (mime.startsWith("image/") || uti.startsWith("public.image") || uti.includes("heic")) {
    return "image";
  }
  if (mime.startsWith("video/") || uti.startsWith("public.movie") || uti.startsWith("public.video")) {
    return "video";
  }
  if (mime.startsWith("audio/") || uti.startsWith("public.audio")) {
    return "audio";
  }
  if (
    mime.startsWith("application/") ||
    mime.startsWith("text/") ||
    uti.includes("pdf") ||
    uti.includes("document")
  ) {
    return "document";
  }
  return "other";
}

function inferContentType(
  text: string | undefined,
  attachments: readonly MessageAttachment[],
): MessageContentType {
  if (text) {
    return "text";
  }
  const firstKind = attachments[0]?.kind;
  switch (firstKind) {
    case "image":
    case "sticker":
      return "image";
    case "video":
      return "video";
    case "audio":
      return "audio";
    case "contact":
      return "contact";
    case "document":
    case "calendar_invite":
    case "other":
    default:
      return "document";
  }
}

export function resolveAttachmentPlaceholder(
  attachment: ChatDbAttachmentRow,
): MessageAttachment {
  const kind = inferAttachmentKind(attachment);
  const rawMime = toNonEmptyString(attachment.mimeType, 128);
  const normalizedMime = rawMime ? normalizeMediaMimeType(rawMime) : "";
  const rawName =
    toNonEmptyString(attachment.transferName, 256) ??
    (attachment.filename
      ? toNonEmptyString(attachment.filename.split("/").pop(), 256)
      : undefined);
  const sizeBytes =
    typeof attachment.totalBytes === "number" &&
    Number.isFinite(attachment.totalBytes) &&
    attachment.totalBytes >= 0
      ? Math.trunc(attachment.totalBytes)
      : undefined;

  return {
    kind,
    uploaded: false,
    ...(normalizedMime ? { mimeType: normalizedMime } : {}),
    ...(rawName ? { fileName: rawName } : {}),
    ...(sizeBytes !== undefined ? { sizeBytes } : {}),
  };
}

function resolveTapback(
  associatedMessageType: number,
  associatedMessageEmoji?: string | null,
): { action: "add" | "remove"; emoji: string } | null {
  const isAdd = associatedMessageType >= 2000 && associatedMessageType <= 2006;
  const isRemove = associatedMessageType >= 3000 && associatedMessageType <= 3006;
  if (!isAdd && !isRemove) {
    return null;
  }

  let emoji = STANDARD_TAPBACK_EMOJI[associatedMessageType];
  if (emoji === undefined) {
    // 2006 / 3006 custom emoji tapback (macOS 15+)
    emoji = (associatedMessageEmoji ?? "").trim().slice(0, 32);
  }

  const action: "add" | "remove" = isAdd ? "add" : "remove";
  if (action === "add" && emoji.length === 0) {
    return null;
  }

  return { action, emoji };
}

function buildSelfFallback(): TextingSelfAccount {
  return {
    externalId: "self:local",
    identifiers: [{ type: "provider_user_id", value: "apple_self:local" }],
  };
}

function buildSelfAccountFromHandle(
  rawHandle: string | null | undefined,
  displayName?: string | null,
): TextingSelfAccount | null {
  const parsed = parseAccountLogin(rawHandle);
  if (!parsed) return null;
  const { normalizedHandle, identifiers } = buildIdentifiersForHandle(parsed);
  const cleanName = toNonEmptyString(displayName, MAX_DISPLAY_NAME_LEN);
  return {
    externalId: `self:${normalizedHandle}`.slice(0, MAX_EXTERNAL_ID_LEN),
    ...(cleanName ? { displayName: cleanName } : {}),
    identifiers,
  };
}

function resolveSelfAccountFromHandles(params: {
  accountLogin?: string | null;
  lastAddressedHandle?: string | null;
  displayName?: string | null;
}): TextingSelfAccount | null {
  return (
    buildSelfAccountFromHandle(params.accountLogin, params.displayName) ??
    buildSelfAccountFromHandle(params.lastAddressedHandle, params.displayName)
  );
}

export class TextingToIngestMapper {
  private readonly now: () => number;
  private syncWindow: SyncWindowConfig;
  private policy: TextingMapperPolicyContext;
  private excludedIds: ReadonlySet<string>;
  private includedIds: ReadonlySet<string>;
  private attachmentsEnabledIds: ReadonlySet<string>;
  private selfAccount: TextingSelfAccount | null;
  private readonly contactsByHandle = new Map<string, string>();
  private readonly onUnknownTransport?: (info: UnknownTransportInfo) => void;
  private historySeq = 0;

  constructor(options: TextingMapperOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.syncWindow = options.syncWindow ?? createLiveSyncWindow(new Date(this.now()));
    this.policy = options.policy ?? {};
    this.excludedIds = toReadonlySet(this.policy.excludedConversationIds);
    this.includedIds = toReadonlySet(this.policy.includedConversationIds);
    this.attachmentsEnabledIds = toReadonlySet(
      this.policy.attachmentsEnabledConversationIds,
    );
    this.onUnknownTransport = options.onUnknownTransport;

    this.selfAccount = options.selfAccount
      ? resolveSelfAccountFromHandles({
          accountLogin: options.selfAccount.accountLogin,
          lastAddressedHandle: options.selfAccount.lastAddressedHandle,
          displayName: options.selfAccount.displayName,
        })
      : null;

    if (options.contacts) {
      this.setAddressBookContacts(options.contacts);
    }
  }

  setSyncWindow(syncWindow: SyncWindowConfig): void {
    this.syncWindow = syncWindow;
  }

  setPolicy(policy: TextingMapperPolicyContext): void {
    this.policy = policy;
    this.excludedIds = toReadonlySet(policy.excludedConversationIds);
    this.includedIds = toReadonlySet(policy.includedConversationIds);
    this.attachmentsEnabledIds = toReadonlySet(
      policy.attachmentsEnabledConversationIds,
    );
  }

  setSelfAccount(params: {
    accountLogin?: string | null;
    lastAddressedHandle?: string | null;
    displayName?: string | null;
  }): void {
    this.selfAccount = resolveSelfAccountFromHandles(params);
  }

  setAddressBookContacts(contacts: ReadonlyArray<TextingContactRecord>): void {
    this.contactsByHandle.clear();
    for (const contact of contacts) {
      const name = toNonEmptyString(contact.displayName, MAX_DISPLAY_NAME_LEN);
      if (!name) continue;
      for (const phone of contact.phones ?? []) {
        const norm = normalizeTextingHandle(phone);
        if (norm) this.contactsByHandle.set(norm, name);
      }
      for (const email of contact.emails ?? []) {
        const norm = normalizeTextingHandle(email);
        if (norm) this.contactsByHandle.set(norm, name);
      }
    }
  }

  isConversationExcluded(conversationExternalId: string): boolean {
    if (this.policy.filterMode === "opt_in") {
      return !this.includedIds.has(conversationExternalId);
    }
    return this.excludedIds.has(conversationExternalId);
  }

  isConversationAttachmentsEnabled(conversationExternalId: string): boolean {
    const normalized = conversationExternalId.trim();
    if (!normalized || this.isConversationExcluded(normalized)) {
      return false;
    }
    return this.attachmentsEnabledIds.has(normalized);
  }

  private resolveDeliveryMode(
    occurredAt: Date,
    explicitMode?: DeliveryMode,
  ): DeliveryMode {
    if (explicitMode) return explicitMode;
    const lateThresholdSec =
      this.policy.lateArrivalThresholdSec ?? LATE_ARRIVAL_THRESHOLD_SEC;
    const ageSec = (this.now() - occurredAt.getTime()) / 1000;
    if (ageSec > lateThresholdSec) {
      return "backfill";
    }
    return this.syncWindow.mode === "backfill" ? "backfill" : "live";
  }

  private isTimestampAllowed(
    occurredAt: Date,
    fromHistorySync: boolean,
  ): boolean {
    const ts = occurredAt.getTime();
    if (this.policy.syncFrom) {
      const syncFromMs = Date.parse(this.policy.syncFrom);
      if (Number.isFinite(syncFromMs) && ts < syncFromMs) {
        return false;
      }
    }
    if (this.syncWindow.mode === "live") {
      if (fromHistorySync) return false;
      return ts >= this.syncWindow.connectedAt.getTime();
    }
    return (
      ts >= this.syncWindow.fromAt.getTime() &&
      ts <= this.syncWindow.toAt.getTime()
    );
  }

  private isSelfHandle(normalizedHandle: string): boolean {
    if (!this.selfAccount) return false;
    return this.selfAccount.identifiers.some(
      (id) => id.value === normalizedHandle,
    );
  }

  private resolveSelfParticipant(params: {
    chatAccountLogin?: string | null;
    chatLastAddressedHandle?: string | null;
  }): ActorParticipant {
    const perChat =
      resolveSelfAccountFromHandles({
        accountLogin: params.chatAccountLogin,
        lastAddressedHandle: params.chatLastAddressedHandle,
        displayName: this.selfAccount?.displayName,
      }) ?? this.selfAccount;

    const resolved = perChat ?? buildSelfFallback();
    return {
      externalId: resolved.externalId,
      ...(resolved.displayName ? { displayName: resolved.displayName } : {}),
      isSelf: true,
      identifiers: resolved.identifiers,
    };
  }

  private resolveRemoteParticipant(
    rawHandle: string | null | undefined,
    fallbackId?: string,
  ): ActorParticipant {
    const candidate = toNonEmptyString(rawHandle, 320) ?? fallbackId ?? "unknown";
    const { normalizedHandle, identifiers, isAutomatedGuess } =
      buildIdentifiersForHandle(candidate);
    const displayName = this.contactsByHandle.get(normalizedHandle);

    return {
      externalId: normalizedHandle.slice(0, MAX_EXTERNAL_ID_LEN),
      ...(displayName ? { displayName } : {}),
      ...(isAutomatedGuess ? { isAutomated: true } : {}),
      identifiers,
    };
  }

  mapAccountProfile(params: {
    accountLogin?: string | null;
    lastAddressedHandle?: string | null;
    displayName?: string | null;
    serviceName?: string | null;
    mode?: DeliveryMode;
    occurredAt?: Date;
    sourceEventNonce?: string | number;
  }): AccountProfileEvent | null {
    const resolved = resolveSelfAccountFromHandles({
      accountLogin: params.accountLogin,
      lastAddressedHandle: params.lastAddressedHandle,
      displayName: params.displayName,
    });
    if (!resolved) {
      return null;
    }

    const transport = resolveTextingTransport(
      params.serviceName ?? "iMessage",
      null,
      this.onUnknownTransport,
    );
    const occurredAt = params.occurredAt ?? new Date(this.now());
    const mode = this.resolveDeliveryMode(occurredAt, params.mode);
    const digest = shortHash(
      JSON.stringify({
        transport,
        externalId: resolved.externalId,
        displayName: resolved.displayName ?? null,
        identifiers: resolved.identifiers,
      }),
    );

    return {
      sourceEventId: formatMetadataSourceEventId({
        prefix: `txt_acct:${transport}`,
        externalId: resolved.externalId,
        digest,
        sourceEventNonce: params.sourceEventNonce,
      }),
      kind: "account.profile",
      occurredAt: occurredAt.toISOString(),
      mode,
      transport,
      account: {
        externalId: resolved.externalId,
        ...(resolved.displayName ? { displayName: resolved.displayName } : {}),
        identifiers: resolved.identifiers,
      },
    };
  }

  mapAddressBookContacts(
    contacts: ReadonlyArray<TextingContactRecord>,
    options: {
      transport?: MessageTransport;
      mode?: DeliveryMode;
      occurredAt?: Date;
      sourceEventNonce?: string | number;
    } = {},
  ): IdentityObservedEvent[] {
    const transport = options.transport ?? "imessage";
    const occurredAt = options.occurredAt ?? new Date(this.now());
    const mode = this.resolveDeliveryMode(occurredAt, options.mode);
    const events: IdentityObservedEvent[] = [];

    for (const contact of contacts) {
      const seen = new Set<string>();
      const identifiers: TypedIdentifier[] = [];

      for (const phone of contact.phones ?? []) {
        const built = buildIdentifiersForHandle(phone);
        for (const id of built.identifiers) {
          if (id.type === "phone_e164" && !seen.has(`${id.type}:${id.value}`)) {
            seen.add(`${id.type}:${id.value}`);
            identifiers.push(id);
          }
        }
      }
      for (const email of contact.emails ?? []) {
        const built = buildIdentifiersForHandle(email);
        for (const id of built.identifiers) {
          if (id.type === "email" && !seen.has(`${id.type}:${id.value}`)) {
            seen.add(`${id.type}:${id.value}`);
            identifiers.push(id);
          }
        }
      }

      if (identifiers.length === 0) {
        continue;
      }

      const cappedIdentifiers = identifiers.slice(0, 20);
      const externalId =
        toNonEmptyString(contact.externalId, MAX_EXTERNAL_ID_LEN) ??
        cappedIdentifiers[0]!.value;
      const displayName = toNonEmptyString(
        contact.displayName,
        MAX_DISPLAY_NAME_LEN,
      );
      const digest = shortHash(
        JSON.stringify({
          externalId,
          displayName: displayName ?? null,
          identifiers: cappedIdentifiers,
        }),
      );

      events.push({
        sourceEventId: formatMetadataSourceEventId({
          prefix: "txt_id:address_book",
          externalId,
          digest,
          sourceEventNonce: options.sourceEventNonce,
        }),
        kind: "identity.observed",
        occurredAt: occurredAt.toISOString(),
        mode,
        transport,
        source: "address_book",
        subject: {
          externalId,
          ...(displayName ? { displayName } : {}),
          identifiers: cappedIdentifiers,
        },
      });
    }

    return events;
  }

  mapProviderIdentity(
    rawHandle: string,
    options: {
      service?: string | null;
      displayName?: string | null;
      mode?: DeliveryMode;
      occurredAt?: Date;
    } = {},
  ): IdentityObservedEvent {
    const transport = resolveTextingTransport(
      options.service ?? "iMessage",
      null,
      this.onUnknownTransport,
    );
    const occurredAt = options.occurredAt ?? new Date(this.now());
    const mode = this.resolveDeliveryMode(occurredAt, options.mode);
    const { normalizedHandle, identifiers } = buildIdentifiersForHandle(rawHandle);
    const displayName =
      toNonEmptyString(options.displayName, MAX_DISPLAY_NAME_LEN) ??
      this.contactsByHandle.get(normalizedHandle);
    const externalId = normalizedHandle.slice(0, MAX_EXTERNAL_ID_LEN);
    const digest = shortHash(
      JSON.stringify({
        externalId,
        displayName: displayName ?? null,
        identifiers,
      }),
    );

    return {
      sourceEventId: `txt_id:provider_map:${externalId}:${digest}`.slice(
        0,
        MAX_EXTERNAL_ID_LEN,
      ),
      kind: "identity.observed",
      occurredAt: occurredAt.toISOString(),
      mode,
      transport,
      source: "provider_map",
      subject: {
        externalId,
        ...(displayName ? { displayName } : {}),
        identifiers,
      },
    };
  }

  mapConversation(params: {
    chat: ChatDbChatRow;
    participants?: ReadonlyArray<ChatDbHandleRow>;
    participantsComplete?: boolean;
    mode?: DeliveryMode;
    occurredAt?: Date;
    sourceEventNonce?: string | number;
  }): ConversationUpsertedEvent {
    const { chat } = params;
    const externalId = (
      toNonEmptyString(chat.guid, MAX_EXTERNAL_ID_LEN) ??
      toNonEmptyString(chat.chatIdentifier, MAX_EXTERNAL_ID_LEN) ??
      `chat:${chat.rowId}`
    ).slice(0, MAX_EXTERNAL_ID_LEN);

    const type = resolveConversationType({
      guid: chat.guid,
      chatIdentifier: chat.chatIdentifier,
      style: chat.style,
    });

    const participantList = params.participants ?? [];
    const members: ActorParticipant[] = [];
    const seenExternalIds = new Set<string>();

    for (const p of participantList) {
      const participant = this.resolveRemoteParticipant(p.id);
      if (this.isSelfHandle(participant.externalId)) {
        participant.isSelf = true;
      }
      if (!seenExternalIds.has(participant.externalId)) {
        seenExternalIds.add(participant.externalId);
        members.push(participant);
      }
    }

    let title = toNonEmptyString(chat.displayName, MAX_EXTERNAL_ID_LEN);
    if (!title) {
      if (type === "group") {
        const nonSelfLabels = members
          .filter((m) => !m.isSelf)
          .map((m) => m.displayName ?? m.externalId);
        if (nonSelfLabels.length > 0) {
          const head = nonSelfLabels.slice(0, MAX_GROUP_TITLE_HANDLES);
          const remaining = nonSelfLabels.length - head.length;
          const synthesized =
            remaining > 0
              ? `${head.join(", ")}, +${remaining} others`
              : head.join(", ");
          title = synthesized.slice(0, MAX_EXTERNAL_ID_LEN);
        } else {
          title = "Group chat";
        }
      } else {
        const remote = members.find((m) => !m.isSelf) ?? members[0];
        if (remote) {
          title = toNonEmptyString(
            remote.displayName ?? remote.externalId,
            MAX_EXTERNAL_ID_LEN,
          );
        } else if (
          chat.chatIdentifier &&
          !chat.chatIdentifier.startsWith("chat")
        ) {
          const fallbackLabel = this.resolveRemoteParticipant(chat.chatIdentifier);
          title = toNonEmptyString(
            fallbackLabel.displayName ?? fallbackLabel.externalId,
            MAX_EXTERNAL_ID_LEN,
          );
        }
      }
    }

    const conversation: ConversationRef = {
      externalId,
      type,
      ...(title ? { title } : {}),
    };

    const occurredAt = params.occurredAt ?? new Date(this.now());
    const mode = this.resolveDeliveryMode(occurredAt, params.mode);
    const excluded = this.isConversationExcluded(externalId);

    if (excluded) {
      const digest = shortHash(
        JSON.stringify({ externalId, type, title: title ?? null }),
      );
      return {
        sourceEventId: formatMetadataSourceEventId({
          prefix: "txt_conv_excl",
          externalId,
          digest,
          sourceEventNonce: params.sourceEventNonce,
        }),
        kind: "conversation.upserted",
        occurredAt: occurredAt.toISOString(),
        mode,
        conversation,
        excluded: true,
      };
    }

    const cappedMembers = members.slice(0, 2000);
    const rosterComplete = Boolean(params.participantsComplete);
    const digest = shortHash(
      JSON.stringify({
        externalId,
        type,
        title: title ?? null,
        rosterComplete,
        members: cappedMembers.map((m) => m.externalId),
      }),
    );

    return {
      sourceEventId: formatMetadataSourceEventId({
        prefix: "txt_conv",
        externalId,
        digest,
        sourceEventNonce: params.sourceEventNonce,
      }),
      kind: "conversation.upserted",
      occurredAt: occurredAt.toISOString(),
      mode,
      conversation,
      excluded: false,
      rosterComplete,
      members: cappedMembers,
    };
  }

  private buildConversationRefFromMessageRow(
    row: ChatDbMessageRow,
  ): ConversationRef | null {
    const externalId = (
      toNonEmptyString(row.chatGuid, MAX_EXTERNAL_ID_LEN) ??
      toNonEmptyString(row.chatIdentifier, MAX_EXTERNAL_ID_LEN)
    )?.slice(0, MAX_EXTERNAL_ID_LEN);

    if (!externalId) {
      return null;
    }

    const type = resolveConversationType({
      guid: row.chatGuid,
      chatIdentifier: row.chatIdentifier,
      style: row.chatStyle,
    });

    const title = toNonEmptyString(row.chatDisplayName, MAX_EXTERNAL_ID_LEN);
    return {
      externalId,
      type,
      ...(title ? { title } : {}),
    };
  }

  mapMessageRow(
    row: ChatDbMessageRow,
    options: {
      mode?: DeliveryMode;
      fromHistorySync?: boolean;
      emitCreatedBeforeEdit?: boolean;
    } = {},
  ): IngestEvent[] {
    const conversation = this.buildConversationRefFromMessageRow(row);
    if (!conversation) {
      return [];
    }

    if (this.isConversationExcluded(conversation.externalId)) {
      return [];
    }

    const fromHistorySync = options.fromHistorySync ?? false;
    const occurredAt =
      cocoaTimestampToDate(row.dateCocoa) ?? new Date(this.now());

    const transport = resolveTextingTransport(
      row.service,
      row.chatServiceName,
      this.onUnknownTransport,
    );
    const sourceEventId = toNonEmptyString(row.guid, MAX_EXTERNAL_ID_LEN);
    if (!sourceEventId) {
      return [];
    }

    // 1. Tapback / reaction mapping (2000..2006 / 3000..3006)
    const isTapbackRange =
      (row.associatedMessageType >= 2000 && row.associatedMessageType <= 2006) ||
      (row.associatedMessageType >= 3000 && row.associatedMessageType <= 3006);
    if (isTapbackRange) {
      if (!this.isTimestampAllowed(occurredAt, fromHistorySync)) {
        return [];
      }
      const tapback = resolveTapback(
        row.associatedMessageType,
        row.associatedMessageEmoji,
      );
      if (!tapback) {
        return [];
      }
      const targetSourceEventId = stripApplePartPrefix(
        row.associatedMessageGuid,
      );
      if (!targetSourceEventId) {
        return [];
      }

      const actor = row.isFromMe
        ? this.resolveSelfParticipant({
            chatAccountLogin: row.chatAccountLogin,
            chatLastAddressedHandle: row.chatLastAddressedHandle,
          })
        : this.resolveRemoteParticipant(
            row.handleIdentifier,
            row.handleId > 0 ? `handle:${row.handleId}` : undefined,
          );

      const event: ReactionSetEvent = {
        sourceEventId,
        kind: "reaction.set",
        occurredAt: occurredAt.toISOString(),
        mode: this.resolveDeliveryMode(occurredAt, options.mode),
        conversation,
        targetSourceEventId,
        transport,
        actor,
        emoji: tapback.emoji,
        action: tapback.action,
      };
      return [event];
    }

    // 2. Skip non-message system / group-action rows (item_type !== 0)
    if (row.itemType !== 0) {
      return [];
    }

    // 3. Retracted / unsent check MUST precede date_edited check (D22)
    const retractedAtDate = cocoaTimestampToDate(row.dateRetractedCocoa);
    if (retractedAtDate) {
      if (!this.isTimestampAllowed(retractedAtDate, fromHistorySync)) {
        return [];
      }
      const deletedAtIso = retractedAtDate.toISOString();
      const event: MessageDeletedEvent = {
        sourceEventId: `txt_del:${sourceEventId}:retracted`.slice(
          0,
          MAX_EXTERNAL_ID_LEN,
        ),
        targetSourceEventId: sourceEventId,
        kind: "message.deleted",
        occurredAt: deletedAtIso,
        mode: this.resolveDeliveryMode(retractedAtDate, options.mode),
        conversation,
        transport,
        deletedAt: deletedAtIso,
        deletionScope: "retracted",
        revision: deletedAtIso,
      };
      return [event];
    }

    // 4. Extract body text (strip \uFFFC) and attachment placeholders (uploaded: false)
    const cleanedText =
      cleanBodyText(row.text) ??
      cleanBodyText(row.decodedAttributedBody) ??
      cleanBodyText(row.resolvedText);
    const attachments = row.attachments
      .slice(0, 50)
      .map(resolveAttachmentPlaceholder);

    if (!cleanedText && attachments.length === 0) {
      return [];
    }

    const contentType = inferContentType(cleanedText, attachments);

    const buildCreatedEvent = (): MessageCreatedEvent => {
      const replyToSourceEventId = stripApplePartPrefix(
        row.threadOriginatorGuid ?? row.replyToGuid,
      );
      const sender = row.isFromMe
        ? this.resolveSelfParticipant({
            chatAccountLogin: row.chatAccountLogin,
            chatLastAddressedHandle: row.chatLastAddressedHandle,
          })
        : this.resolveRemoteParticipant(
            row.handleIdentifier,
            row.handleId > 0 ? `handle:${row.handleId}` : undefined,
          );

      return {
        sourceEventId,
        kind: "message.created",
        occurredAt: occurredAt.toISOString(),
        mode: this.resolveDeliveryMode(occurredAt, options.mode),
        conversation,
        direction: row.isFromMe ? "outbound" : "inbound",
        sender,
        message: {
          transport,
          contentType,
          ...(cleanedText ? { text: cleanedText } : {}),
          ...(replyToSourceEventId ? { replyToSourceEventId } : {}),
          ...(attachments.length > 0 ? { attachments } : {}),
        },
      };
    };

    // 5. Edited check (date_edited != 0)
    const editedAtDate = cocoaTimestampToDate(row.dateEditedCocoa);
    if (editedAtDate) {
      if (!this.isTimestampAllowed(editedAtDate, fromHistorySync)) {
        return [];
      }
      const editedAtIso = editedAtDate.toISOString();
      const editedEvent: MessageEditedEvent = {
        sourceEventId: `txt_edit:${sourceEventId}:${editedAtIso}`.slice(
          0,
          MAX_EXTERNAL_ID_LEN,
        ),
        targetSourceEventId: sourceEventId,
        kind: "message.edited",
        occurredAt: editedAtIso,
        mode: this.resolveDeliveryMode(editedAtDate, options.mode),
        conversation,
        editedAt: editedAtIso,
        revision: editedAtIso,
        message: {
          transport,
          contentType,
          ...(cleanedText ? { text: cleanedText } : {}),
          ...(attachments.length > 0 ? { attachments } : {}),
        },
      };
      return options.emitCreatedBeforeEdit &&
        this.isTimestampAllowed(occurredAt, fromHistorySync)
        ? [buildCreatedEvent(), editedEvent]
        : [editedEvent];
    }

    // 6. Standard message.created
    if (!this.isTimestampAllowed(occurredAt, fromHistorySync)) {
      return [];
    }
    return [buildCreatedEvent()];
  }

  /**
   * Maps a batch of historical `chat.db` rows wrapped in `history.started` /
   * `history.completed` markers when operating in `backfill` mode.
   */
  mapHistoryBatch(params: {
    rows: ReadonlyArray<ChatDbMessageRow>;
    transport?: MessageTransport;
    emitCreatedBeforeEdit?: boolean;
  }): IngestEvent[] {
    if (this.syncWindow.mode !== "backfill") {
      return params.rows.flatMap((row) =>
        this.mapMessageRow(row, {
          fromHistorySync: false,
          emitCreatedBeforeEdit: params.emitCreatedBeforeEdit,
        }),
      );
    }

    const payloadEvents = params.rows.flatMap((row) =>
      this.mapMessageRow(row, {
        mode: "backfill",
        fromHistorySync: true,
        emitCreatedBeforeEdit: params.emitCreatedBeforeEdit,
      }),
    );

    const transport = params.transport ?? "imessage";
    const seq = ++this.historySeq;
    const fromAtIso = this.syncWindow.fromAt.toISOString();
    const toAtIso = this.syncWindow.toAt.toISOString();
    const nowIso = new Date(this.now()).toISOString();

    const started: HistoryStartedEvent = {
      sourceEventId: `txt_hist_start:${fromAtIso}:${toAtIso}:s${seq}`.slice(
        0,
        MAX_EXTERNAL_ID_LEN,
      ),
      kind: "history.started",
      occurredAt: nowIso,
      mode: "backfill",
      transport,
      syncWindow: {
        fromAt: fromAtIso,
        toAt: toAtIso,
        reason: this.syncWindow.reason ?? "initial_catchup",
      },
    };

    const completed: HistoryCompletedEvent = {
      sourceEventId: `txt_hist_done:${fromAtIso}:${toAtIso}:s${seq}`.slice(
        0,
        MAX_EXTERNAL_ID_LEN,
      ),
      kind: "history.completed",
      occurredAt: nowIso,
      mode: "backfill",
      transport,
      syncWindow: {
        fromAt: fromAtIso,
        toAt: toAtIso,
        eventsEmitted: payloadEvents.length,
        unrecoverableGap: false,
      },
    };

    return [started, ...payloadEvents, completed];
  }
}

const ATTACHMENT_MIME_EXTENSION_MAP = new Map<string, string>([
  ["application/pdf", ".pdf"],
  ["image/png", ".png"],
  ["image/jpeg", ".jpg"],
  ["image/webp", ".webp"],
  ["image/heic", ".heic"],
  ["text/calendar", ".ics"],
]);

export interface TextingAttachmentDescriptor {
  attachmentId: string;
  conversationExternalId: string;
  targetSourceEventId: string;
  eventKind: "message.created" | "message.edited";
  attachmentIndex: number;
  kind: AttachmentKind;
  rawFilename: string | null;
  mimeType?: string;
  uti?: string | null;
  fileName?: string;
  sizeBytes?: number;
  isSticker: boolean;
}

export function synthesizeAttachmentFileName(params: {
  kind: AttachmentKind;
  mimeType: string;
  messageId: string;
  rawFileName?: string;
}): string {
  const cleanedRaw = toNonEmptyString(params.rawFileName, 256);
  if (cleanedRaw) {
    return cleanedRaw;
  }
  const normalizedMime = normalizeMediaMimeType(params.mimeType);
  const ext = ATTACHMENT_MIME_EXTENSION_MAP.get(normalizedMime) ?? ".bin";
  const cleanId =
    params.messageId.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 64) || "msg";
  const base = `${params.kind}-${cleanId}`;
  const maxBaseLen = Math.max(1, 256 - ext.length);
  return `${base.slice(0, maxBaseLen)}${ext}`;
}

export function extractTextingAttachmentDescriptors(
  rows: readonly ChatDbMessageRow[],
  mappedEvents: readonly IngestEvent[],
): TextingAttachmentDescriptor[] {
  if (rows.length === 0 || mappedEvents.length === 0) {
    return [];
  }

  const rowByGuid = new Map<string, ChatDbMessageRow>();
  for (const row of rows) {
    const guid = toNonEmptyString(row.guid, MAX_EXTERNAL_ID_LEN);
    if (guid && row.attachments.length > 0) {
      rowByGuid.set(guid, row);
    }
  }
  if (rowByGuid.size === 0) {
    return [];
  }

  const descriptors: TextingAttachmentDescriptor[] = [];
  for (const event of mappedEvents) {
    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      continue;
    }
    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      continue;
    }
    const targetSourceEventId =
      event.kind === "message.edited"
        ? event.targetSourceEventId
        : event.sourceEventId;
    const row = rowByGuid.get(targetSourceEventId);
    if (!row) {
      continue;
    }
    const sliced = row.attachments.slice(0, 50);
    for (let idx = 0; idx < sliced.length; idx += 1) {
      const att = sliced[idx]!;
      const rawMime = toNonEmptyString(att.mimeType, 128);
      const normalizedMime = rawMime ? normalizeMediaMimeType(rawMime) : undefined;
      const fileName =
        toNonEmptyString(att.transferName, 256) ??
        (att.filename
          ? toNonEmptyString(att.filename.split("/").pop(), 256)
          : undefined);
      const sizeBytes =
        typeof att.totalBytes === "number" &&
        Number.isFinite(att.totalBytes) &&
        att.totalBytes >= 0
          ? Math.trunc(att.totalBytes)
          : undefined;

      const attachmentId =
        toNonEmptyString(att.guid, MAX_EXTERNAL_ID_LEN) ??
        `${targetSourceEventId}:att:${idx}`;

      descriptors.push({
        attachmentId,
        conversationExternalId: event.conversation.externalId,
        targetSourceEventId,
        eventKind: event.kind,
        attachmentIndex: idx,
        kind: inferAttachmentKind(att),
        rawFilename: att.filename ?? null,
        ...(normalizedMime ? { mimeType: normalizedMime } : {}),
        uti: att.uti ?? null,
        ...(fileName ? { fileName } : {}),
        ...(sizeBytes !== undefined ? { sizeBytes } : {}),
        isSticker: att.isSticker,
      });
    }
  }

  return descriptors;
}
