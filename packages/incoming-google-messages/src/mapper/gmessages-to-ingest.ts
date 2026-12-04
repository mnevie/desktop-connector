import { createHash } from "node:crypto";
import { normalizeMediaMimeType } from "@mnevie/connector-kit/media";
import {
  LATE_ARRIVAL_THRESHOLD_SEC,
  type AccountProfileEvent,
  type ActorParticipant,
  type AttachmentKind,
  type ConversationRef,
  type ConversationUpsertedEvent,
  type DeliveryMode,
  type IngestEvent,
  type MessageAttachment,
  type MessageContentType,
  type MessageCreatedEvent,
  type MessageDeletedEvent,
  type MessageEditedEvent,
  type ReactionSetEvent,
  type TypedIdentifier,
} from "@mnevie/ingestion-protocol";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  type GoogleMessagesAttachmentDescriptor,
  type GoogleMessagesConversation,
  type GoogleMessagesConversationType,
  type GoogleMessagesMessage,
  type GoogleMessagesMessageDelete,
  type GoogleMessagesMessageEdit,
  type GoogleMessagesParticipant,
  type GoogleMessagesReaction,
  type GoogleMessagesSessionRecord,
  type GoogleMessagesTransportKind,
  type SyncWindowConfig,
} from "../types.js";

export { MIN_BACKFILL_DAYS, MAX_BACKFILL_DAYS, type SyncWindowConfig };

const E164_PHONE_REGEX = /^\+[1-9]\d{4,14}$/;
const MAX_EXTERNAL_ID_LEN = 512;
const MAX_DISPLAY_NAME_LEN = 256;
const MAX_TEXT_LEN = 100_000;
const MAX_EMOJI_LEN = 32;
const MAX_MESSAGE_THREAD_CACHE = 10_000;

export function boundSourceEventId(raw: string): string {
  if (raw.length <= MAX_EXTERNAL_ID_LEN) {
    return raw;
  }
  const hash = createHash("sha256").update(raw).digest("hex").slice(0, 16);
  return `${raw.slice(0, MAX_EXTERNAL_ID_LEN - 17)}_${hash}`;
}

export function boundEmoji(rawEmoji: string): string {
  const trimmed = rawEmoji.trim();
  if (trimmed.length <= MAX_EMOJI_LEN) {
    return trimmed;
  }
  let out = "";
  for (const cp of Array.from(trimmed)) {
    if (out.length + cp.length > MAX_EMOJI_LEN) {
      break;
    }
    out += cp;
  }
  return out;
}

export function createLiveSyncWindow(connectedAt = new Date()): SyncWindowConfig {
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
  if (!Number.isFinite(days) || days < MIN_BACKFILL_DAYS || days > MAX_BACKFILL_DAYS) {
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

export function normalizeGoogleMessagesConversationId(rawThreadId: string): string {
  const trimmed = rawThreadId.trim();
  if (!trimmed) {
    return "";
  }
  const bare = trimmed.startsWith("gmsg:") ? trimmed.slice("gmsg:".length).trim() : trimmed;
  if (!bare) {
    return "";
  }
  const canonical = `gmsg:${bare.replace(/\s+/g, "_")}`;
  return canonical.length > MAX_EXTERNAL_ID_LEN ? canonical.slice(0, MAX_EXTERNAL_ID_LEN) : canonical;
}

export function normalizeGoogleMessagesMessageId(rawMessageId: string): string {
  const trimmed = rawMessageId.trim();
  if (!trimmed) {
    return "";
  }
  const bare = trimmed.startsWith("gmsg_msg:")
    ? trimmed.slice("gmsg_msg:".length).trim()
    : trimmed;
  if (!bare) {
    return "";
  }
  const canonical = `gmsg_msg:${bare.replace(/\s+/g, "_")}`;
  return canonical.length > MAX_EXTERNAL_ID_LEN ? canonical.slice(0, MAX_EXTERNAL_ID_LEN) : canonical;
}

export function classifyGoogleMessagesTransport(input: {
  isRcs?: boolean;
  protocol?: string | null;
  rcsCapabilities?: boolean;
}): GoogleMessagesTransportKind {
  if (input.isRcs === true || input.rcsCapabilities === true) {
    return "rcs";
  }
  if (typeof input.protocol === "string" && input.protocol.trim().toLowerCase() === "rcs") {
    return "rcs";
  }
  return "sms";
}

function toNonEmptyString(value: unknown, maxLen: number): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  return trimmed.length > maxLen ? trimmed.slice(0, maxLen) : trimmed;
}

function normalizePhoneE164(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const compact = trimmed.startsWith("+")
    ? `+${trimmed.slice(1).replace(/\D/g, "")}`
    : `+${trimmed.replace(/\D/g, "")}`;
  return E164_PHONE_REGEX.test(compact) ? compact : null;
}

function sanitizeProviderUserIdToken(raw: string): string {
  const cleaned = raw.trim().replace(/\s+/g, "_");
  return cleaned || "unknown";
}

function inferAttachmentKind(desc: GoogleMessagesAttachmentDescriptor): AttachmentKind {
  if (desc.kind) {
    return desc.kind;
  }
  const mime = desc.mimeType?.trim().toLowerCase() ?? "";
  if (mime.startsWith("image/")) return "image";
  if (mime.startsWith("video/")) return "video";
  if (mime.startsWith("audio/")) return "audio";
  if (mime.includes("vcard") || mime.includes("x-vcard")) return "contact";
  if (mime.includes("calendar")) return "calendar_invite";
  if (mime.length > 0) return "document";
  return "other";
}

function inferContentType(
  text: string | undefined,
  attachments: readonly MessageAttachment[],
): MessageContentType {
  if (text && attachments.length === 0) {
    return "text";
  }
  if (attachments.length > 0) {
    const first = attachments[0]!;
    if (first.kind === "image" || first.kind === "sticker") return "image";
    if (first.kind === "video") return "video";
    if (first.kind === "audio") return "audio";
    if (first.kind === "contact") return "contact";
    return "document";
  }
  return "text";
}

export interface DownloadableMediaDescriptor {
  eventKind: "message.created" | "message.edited";
  conversationExternalId: string;
  targetSourceEventId: string;
  attachmentIndex: number;
  mediaDescriptor: GoogleMessagesAttachmentDescriptor;
  fileName?: string;
  mimeType?: string;
  sizeBytes?: number;
}

export function extractDownloadableMediaDescriptors(
  eventKind: "message.created" | "message.edited",
  conversationExternalId: string,
  targetSourceEventId: string,
  attachments: readonly GoogleMessagesAttachmentDescriptor[] | undefined,
): DownloadableMediaDescriptor[] {
  if (!attachments || attachments.length === 0) {
    return [];
  }
  const descriptors: DownloadableMediaDescriptor[] = [];
  for (let idx = 0; idx < attachments.length; idx += 1) {
    const item = attachments[idx]!;
    if (!item.mediaId && !item.mediaUrl) {
      continue;
    }
    const normalizedMime = item.mimeType ? normalizeMediaMimeType(item.mimeType) : undefined;
    descriptors.push({
      eventKind,
      conversationExternalId,
      targetSourceEventId,
      attachmentIndex: idx,
      mediaDescriptor: item,
      ...(item.fileName ? { fileName: toNonEmptyString(item.fileName, 256) } : {}),
      ...(normalizedMime ? { mimeType: normalizedMime } : {}),
      ...(typeof item.sizeBytes === "number" && item.sizeBytes >= 0
        ? { sizeBytes: Math.trunc(item.sizeBytes) }
        : {}),
    });
  }
  return descriptors;
}

export interface GoogleMessagesMapperPolicyContext {
  excludedConversationIds?: ReadonlySet<string> | readonly string[];
  includedConversationIds?: ReadonlySet<string> | readonly string[];
  attachmentsEnabledConversationIds?: ReadonlySet<string> | readonly string[];
  filterMode?: "opt_out" | "opt_in";
  syncFrom?: string | null;
  lateArrivalThresholdSec?: number;
}

export interface GoogleMessagesMapperOptions {
  now?: () => number;
  syncWindow?: SyncWindowConfig;
  policy?: GoogleMessagesMapperPolicyContext;
}

export class GoogleMessagesToIngestMapper {
  private readonly now: () => number;
  private syncWindow: SyncWindowConfig;
  private policy: {
    excludedConversationIds: Set<string>;
    includedConversationIds: Set<string>;
    attachmentsEnabledConversationIds: Set<string>;
    filterMode: "opt_out" | "opt_in";
    syncFrom: string | null;
    lateArrivalThresholdSec: number;
  };
  private readonly chatTitles = new Map<string, string>();
  private readonly chatTypes = new Map<string, GoogleMessagesConversationType>();
  private readonly chatTransports = new Map<string, GoogleMessagesTransportKind>();
  private readonly messageToThreadId = new Map<string, string>();
  private selfAccount: {
    externalId: string;
    phoneE164: string | null;
    displayName: string | null;
  } | null = null;

  constructor(options: GoogleMessagesMapperOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.syncWindow = options.syncWindow ?? createLiveSyncWindow(new Date(this.now()));
    this.policy = {
      excludedConversationIds: new Set(),
      includedConversationIds: new Set(),
      attachmentsEnabledConversationIds: new Set(),
      filterMode: "opt_out",
      syncFrom: null,
      lateArrivalThresholdSec: LATE_ARRIVAL_THRESHOLD_SEC,
    };
    if (options.policy) {
      this.setPolicy(options.policy);
    }
  }

  setSyncWindow(syncWindow: SyncWindowConfig): void {
    this.syncWindow = syncWindow;
  }

  getSyncWindow(): SyncWindowConfig {
    return this.syncWindow;
  }

  setPolicy(policy: GoogleMessagesMapperPolicyContext): void {
    if (policy.excludedConversationIds !== undefined) {
      this.policy.excludedConversationIds = new Set(
        [...policy.excludedConversationIds]
          .map(normalizeGoogleMessagesConversationId)
          .filter(Boolean),
      );
    }
    if (policy.includedConversationIds !== undefined) {
      this.policy.includedConversationIds = new Set(
        [...policy.includedConversationIds]
          .map(normalizeGoogleMessagesConversationId)
          .filter(Boolean),
      );
    }
    if (policy.attachmentsEnabledConversationIds !== undefined) {
      this.policy.attachmentsEnabledConversationIds = new Set(
        [...policy.attachmentsEnabledConversationIds]
          .map(normalizeGoogleMessagesConversationId)
          .filter(Boolean),
      );
    }
    if (policy.filterMode !== undefined) {
      this.policy.filterMode = policy.filterMode;
    }
    if (policy.syncFrom !== undefined) {
      this.policy.syncFrom = policy.syncFrom;
    }
    if (policy.lateArrivalThresholdSec !== undefined) {
      this.policy.lateArrivalThresholdSec = policy.lateArrivalThresholdSec;
    }
  }

  setSelfSession(session: GoogleMessagesSessionRecord | null): void {
    if (!session) {
      this.selfAccount = null;
      return;
    }
    this.selfAccount = {
      externalId: `gmsg_self:${sanitizeProviderUserIdToken(session.deviceId)}`,
      phoneE164: normalizePhoneE164(session.accountPhoneE164),
      displayName: toNonEmptyString(session.accountDisplayName, MAX_DISPLAY_NAME_LEN) ?? null,
    };
  }

  isConversationExcluded(conversationExternalId: string): boolean {
    const normalized = normalizeGoogleMessagesConversationId(conversationExternalId);
    if (!normalized) {
      return true;
    }
    if (this.policy.excludedConversationIds.has(normalized)) {
      return true;
    }
    if (this.policy.filterMode === "opt_in") {
      return !this.policy.includedConversationIds.has(normalized);
    }
    return false;
  }

  isConversationAttachmentsEnabled(conversationExternalId: string): boolean {
    const normalized = normalizeGoogleMessagesConversationId(conversationExternalId);
    if (!normalized || this.isConversationExcluded(normalized)) {
      return false;
    }
    return this.policy.attachmentsEnabledConversationIds.has(normalized);
  }

  getChatTitle(conversationExternalId: string): string | undefined {
    return this.chatTitles.get(normalizeGoogleMessagesConversationId(conversationExternalId));
  }

  setConversationType(
    conversationExternalId: string,
    type: GoogleMessagesConversationType,
  ): void {
    const normalized = normalizeGoogleMessagesConversationId(conversationExternalId);
    if (normalized) {
      this.chatTypes.set(normalized, type);
    }
  }

  getConversationType(
    conversationExternalId: string,
    fallback: GoogleMessagesConversationType = "direct",
  ): GoogleMessagesConversationType {
    const normalized = normalizeGoogleMessagesConversationId(conversationExternalId);
    return (normalized ? this.chatTypes.get(normalized) : undefined) ?? fallback;
  }

  recordMessageThread(messageId: string, threadId: string): void {
    const convId = normalizeGoogleMessagesConversationId(threadId);
    const msgId = normalizeGoogleMessagesMessageId(messageId);
    if (!convId || !msgId) return;
    const setBounded = (key: string) => {
      if (this.messageToThreadId.has(key)) {
        this.messageToThreadId.delete(key);
      } else if (this.messageToThreadId.size >= MAX_MESSAGE_THREAD_CACHE) {
        const oldest = this.messageToThreadId.keys().next().value;
        if (oldest !== undefined) {
          this.messageToThreadId.delete(oldest);
        }
      }
      this.messageToThreadId.set(key, convId);
    };
    setBounded(msgId);
    const bare = messageId.trim();
    if (bare && bare !== msgId) {
      setBounded(bare);
    }
  }

  getThreadIdForMessage(messageId: string): string | null {
    const trimmed = messageId.trim();
    if (!trimmed) return null;
    return (
      this.messageToThreadId.get(trimmed) ??
      this.messageToThreadId.get(normalizeGoogleMessagesMessageId(trimmed)) ??
      null
    );
  }

  private resolveDeliveryMode(occurredAt: Date, contextMode?: DeliveryMode): DeliveryMode {
    if (contextMode === "backfill") {
      return "backfill";
    }
    const ageMs = this.now() - occurredAt.getTime();
    if (ageMs > this.policy.lateArrivalThresholdSec * 1000) {
      return "backfill";
    }
    return "live";
  }

  private isTimestampAllowedBySyncWindow(occurredAt: Date, fromHistorySync: boolean): boolean {
    const ms = occurredAt.getTime();
    if (this.policy.syncFrom) {
      const syncFromMs = Date.parse(this.policy.syncFrom);
      if (Number.isFinite(syncFromMs) && ms < syncFromMs) {
        return false;
      }
    }
    if (this.syncWindow.mode === "live") {
      if (fromHistorySync && ms < this.syncWindow.connectedAt.getTime()) {
        return false;
      }
      return true;
    }
    if (fromHistorySync) {
      return ms >= this.syncWindow.fromAt.getTime() && ms <= this.syncWindow.toAt.getTime();
    }
    return ms >= this.syncWindow.fromAt.getTime();
  }

  private buildIdentifiers(params: {
    actorId?: string | null;
    phoneE164?: string | null;
  }): TypedIdentifier[] {
    const identifiers: TypedIdentifier[] = [];
    const seen = new Set<string>();
    const pushUnique = (item: TypedIdentifier) => {
      const key = `${item.type}:${item.value}`;
      if (!seen.has(key)) {
        seen.add(key);
        identifiers.push(item);
      }
    };

    const phone = normalizePhoneE164(params.phoneE164);
    if (phone) {
      pushUnique({ type: "phone_e164", value: phone });
    }
    if (params.actorId) {
      const token = sanitizeProviderUserIdToken(params.actorId);
      const value = token.includes(":") ? token : `gmsg_actor:${token}`;
      pushUnique({ type: "provider_user_id", value });
    }
    if (identifiers.length === 0) {
      pushUnique({ type: "provider_user_id", value: "gmsg_actor:unknown" });
    }
    return identifiers;
  }

  private buildParticipant(participant: GoogleMessagesParticipant): ActorParticipant {
    const phone = normalizePhoneE164(participant.phoneE164);
    const displayName = toNonEmptyString(participant.displayName, MAX_DISPLAY_NAME_LEN);
    const externalId = phone ?? `gmsg_actor:${sanitizeProviderUserIdToken(participant.id)}`;
    return {
      externalId,
      ...(displayName ? { displayName } : {}),
      ...(participant.isSelf !== undefined ? { isSelf: participant.isSelf } : {}),
      identifiers: this.buildIdentifiers({ actorId: participant.id, phoneE164: phone }),
    };
  }

  private buildAttachments(
    rawAttachments: readonly GoogleMessagesAttachmentDescriptor[] | undefined,
  ): MessageAttachment[] {
    if (!rawAttachments || rawAttachments.length === 0) {
      return [];
    }
    return rawAttachments.map((item) => {
      const mimeType = item.mimeType ? normalizeMediaMimeType(item.mimeType) : undefined;
      const fileName = toNonEmptyString(item.fileName, 256);
      const sizeBytes =
        typeof item.sizeBytes === "number" && Number.isFinite(item.sizeBytes) && item.sizeBytes >= 0
          ? Math.trunc(item.sizeBytes)
          : undefined;
      return {
        kind: inferAttachmentKind(item),
        uploaded: false,
        ...(mimeType ? { mimeType } : {}),
        ...(fileName ? { fileName } : {}),
        ...(sizeBytes !== undefined ? { sizeBytes } : {}),
      };
    });
  }

  mapAccountProfile(
    session: GoogleMessagesSessionRecord,
    occurredAt = new Date(this.now()),
  ): AccountProfileEvent[] {
    this.setSelfSession(session);
    const occurredAtIso = occurredAt.toISOString();
    const phone = normalizePhoneE164(session.accountPhoneE164);
    const displayName = toNonEmptyString(session.accountDisplayName, MAX_DISPLAY_NAME_LEN);
    const externalId = phone ?? `gmsg_self:${sanitizeProviderUserIdToken(session.deviceId)}`;

    return [
      {
        sourceEventId: boundSourceEventId(
          `gmsg_acct:${sanitizeProviderUserIdToken(session.deviceId)}:${occurredAtIso}`,
        ),
        kind: "account.profile",
        occurredAt: occurredAtIso,
        mode: "live",
        transport: "sms",
        account: {
          externalId,
          ...(displayName ? { displayName } : {}),
          identifiers: this.buildIdentifiers({
            actorId: `gmsg_self:${sanitizeProviderUserIdToken(session.deviceId)}`,
            phoneE164: phone,
          }),
        },
      },
    ];
  }

  mapConversations(
    conversations: readonly GoogleMessagesConversation[],
    mode: DeliveryMode = "live",
    occurredAt = new Date(this.now()),
  ): ConversationUpsertedEvent[] {
    const events: ConversationUpsertedEvent[] = [];

    for (const conv of conversations) {
      const externalId = normalizeGoogleMessagesConversationId(conv.threadId);
      if (!externalId) continue;

      const title = toNonEmptyString(conv.title, 512);
      if (title) {
        this.chatTitles.set(externalId, title);
      }
      const convType: GoogleMessagesConversationType = conv.isGroup ? "group" : "direct";
      this.chatTypes.set(externalId, convType);
      const transport = classifyGoogleMessagesTransport({
        isRcs: conv.isRcs,
        protocol: conv.protocol,
        rcsCapabilities: conv.rcsCapabilities,
      });
      this.chatTransports.set(externalId, transport);

      const conversationRef: ConversationRef = {
        externalId,
        type: convType,
        ...(title ?? this.chatTitles.get(externalId)
          ? { title: title ?? this.chatTitles.get(externalId) }
          : {}),
      };

      const eventTs =
        typeof conv.lastMessageAtMs === "number" && conv.lastMessageAtMs > 0
          ? new Date(conv.lastMessageAtMs)
          : occurredAt;
      const occurredAtIso = eventTs.toISOString();

      if (this.isConversationExcluded(externalId)) {
        events.push({
          sourceEventId: boundSourceEventId(
            `gmsg_conv_excl:${externalId}:${conversationRef.title ?? ""}`,
          ),
          kind: "conversation.upserted",
          occurredAt: occurredAtIso,
          mode,
          conversation: conversationRef,
          excluded: true,
        });
        continue;
      }

      const members =
        Array.isArray(conv.participants) && conv.participants.length > 0
          ? conv.participants.map((p) => this.buildParticipant(p))
          : undefined;

      events.push({
        sourceEventId: boundSourceEventId(
          `gmsg_conv:${externalId}:${conversationRef.title ?? ""}:${members?.length ?? 0}`,
        ),
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode,
        conversation: conversationRef,
        excluded: false,
        rosterComplete: Boolean(members && members.length > 0),
        ...(members ? { members } : {}),
      });
    }

    return events;
  }

  mapMessages(
    messages: readonly GoogleMessagesMessage[],
    options: { fromHistorySync?: boolean; mode?: DeliveryMode } = {},
  ): { events: IngestEvent[]; descriptors: DownloadableMediaDescriptor[] } {
    const events: IngestEvent[] = [];
    const descriptors: DownloadableMediaDescriptor[] = [];

    for (const msg of messages) {
      const conversationExternalId = normalizeGoogleMessagesConversationId(msg.threadId);
      const sourceEventId = normalizeGoogleMessagesMessageId(msg.messageId);
      if (!conversationExternalId || !sourceEventId) continue;

      if (msg.conversationType) {
        this.chatTypes.set(conversationExternalId, msg.conversationType);
      }
      this.recordMessageThread(msg.messageId, conversationExternalId);

      if (this.isConversationExcluded(conversationExternalId)) {
        continue;
      }

      const occurredAt =
        typeof msg.timestampMs === "number" && Number.isFinite(msg.timestampMs) && msg.timestampMs > 0
          ? new Date(msg.timestampMs)
          : new Date(this.now());
      const fromHistorySync = options.fromHistorySync ?? false;
      if (!this.isTimestampAllowedBySyncWindow(occurredAt, fromHistorySync)) {
        continue;
      }

      const mode = this.resolveDeliveryMode(
        occurredAt,
        options.mode ?? (this.syncWindow.mode === "backfill" && fromHistorySync ? "backfill" : undefined),
      );
      const occurredAtIso = occurredAt.toISOString();
      const transport = classifyGoogleMessagesTransport({
        isRcs: msg.isRcs,
        protocol: msg.protocol,
        rcsCapabilities: msg.rcsCapabilities,
      });

      const knownTitle = this.chatTitles.get(conversationExternalId);
      const conversation: ConversationRef = {
        externalId: conversationExternalId,
        type: this.getConversationType(conversationExternalId, msg.conversationType ?? "direct"),
        ...(knownTitle ? { title: knownTitle } : {}),
      };

      // Emit inline reactions if bundled on the message payload.
      if (Array.isArray(msg.reactions) && msg.reactions.length > 0) {
        for (const rx of msg.reactions) {
          events.push(this.mapReaction(rx, conversationExternalId, transport, mode));
        }
      }

      if (msg.deletedAtMs && msg.deletedAtMs > 0) {
        const deletedAtIso = new Date(msg.deletedAtMs).toISOString();
        const deletionScope = msg.deletedForEveryone === false ? "for_self" : "for_everyone";
        events.push({
          sourceEventId: boundSourceEventId(`gmsg_del:${sourceEventId}:${deletionScope}`),
          targetSourceEventId: sourceEventId,
          kind: "message.deleted",
          occurredAt: deletedAtIso,
          mode,
          conversation,
          transport,
          deletedAt: deletedAtIso,
          deletionScope,
        } satisfies MessageDeletedEvent);
        continue;
      }

      const text = toNonEmptyString(msg.text, MAX_TEXT_LEN);
      const subject = toNonEmptyString(msg.subject, 1000);
      const attachments = this.buildAttachments(msg.attachments);
      if (!text && !subject && attachments.length === 0) {
        continue;
      }

      const contentType = inferContentType(text, attachments);
      const replyTo = msg.replyToMessageId
        ? normalizeGoogleMessagesMessageId(msg.replyToMessageId)
        : undefined;

      const senderPhone = msg.isFromSelf
        ? (normalizePhoneE164(msg.senderPhoneE164) ?? this.selfAccount?.phoneE164 ?? null)
        : normalizePhoneE164(msg.senderPhoneE164);
      const senderActorId = msg.isFromSelf
        ? (msg.senderId ?? this.selfAccount?.externalId ?? "gmsg_self:device")
        : (msg.senderId ?? senderPhone ?? conversationExternalId);
      const senderDisplayName = msg.isFromSelf
        ? (toNonEmptyString(msg.senderDisplayName, MAX_DISPLAY_NAME_LEN) ??
          this.selfAccount?.displayName ??
          undefined)
        : toNonEmptyString(msg.senderDisplayName, MAX_DISPLAY_NAME_LEN);
      const senderExternalId =
        senderPhone ?? `gmsg_actor:${sanitizeProviderUserIdToken(senderActorId)}`;

      const createdEvent: MessageCreatedEvent = {
        sourceEventId,
        kind: "message.created",
        occurredAt: occurredAtIso,
        mode,
        conversation,
        direction: msg.isFromSelf ? "outbound" : "inbound",
        sender: {
          externalId: senderExternalId,
          ...(senderDisplayName ? { displayName: senderDisplayName } : {}),
          isSelf: msg.isFromSelf,
          identifiers: this.buildIdentifiers({
            actorId: senderActorId,
            phoneE164: senderPhone,
          }),
        },
        message: {
          transport,
          contentType,
          ...(subject ? { subject } : {}),
          ...(text ? { text } : {}),
          ...(replyTo ? { replyToSourceEventId: replyTo } : {}),
          ...(attachments.length > 0 ? { attachments } : {}),
        },
      };
      events.push(createdEvent);

      descriptors.push(
        ...extractDownloadableMediaDescriptors(
          "message.created",
          conversationExternalId,
          sourceEventId,
          msg.attachments,
        ),
      );

      if (msg.editedAtMs && msg.editedAtMs > 0) {
        const editedAtIso = new Date(msg.editedAtMs).toISOString();
        events.push({
          sourceEventId: boundSourceEventId(`gmsg_edit:${sourceEventId}:${editedAtIso}`),
          targetSourceEventId: sourceEventId,
          kind: "message.edited",
          occurredAt: editedAtIso,
          mode,
          conversation,
          editedAt: editedAtIso,
          revision: editedAtIso,
          message: {
            transport,
            contentType,
            ...(text ? { text } : {}),
            ...(attachments.length > 0 ? { attachments } : {}),
          },
        } satisfies MessageEditedEvent);
      }
    }

    return { events, descriptors };
  }

  mapMessageEdit(
    edit: GoogleMessagesMessageEdit,
    options: { mode?: DeliveryMode } = {},
  ): { events: MessageEditedEvent[]; descriptors: DownloadableMediaDescriptor[] } {
    const conversationExternalId = normalizeGoogleMessagesConversationId(edit.threadId);
    const targetSourceEventId = normalizeGoogleMessagesMessageId(edit.messageId);
    if (
      !conversationExternalId ||
      !targetSourceEventId ||
      this.isConversationExcluded(conversationExternalId)
    ) {
      return { events: [], descriptors: [] };
    }

    const editedAt =
      edit.editedAtMs > 0 ? new Date(edit.editedAtMs) : new Date(this.now());
    const editedAtIso = editedAt.toISOString();
    const mode = this.resolveDeliveryMode(editedAt, options.mode);
    const transport = classifyGoogleMessagesTransport({
      isRcs: edit.isRcs,
      protocol: edit.protocol,
      rcsCapabilities: edit.rcsCapabilities,
    });
    const text = toNonEmptyString(edit.text, MAX_TEXT_LEN);
    const attachments = this.buildAttachments(edit.attachments);
    if (!text && attachments.length === 0) {
      return { events: [], descriptors: [] };
    }

    const knownTitle = this.chatTitles.get(conversationExternalId);
    const event: MessageEditedEvent = {
      sourceEventId: boundSourceEventId(`gmsg_edit:${targetSourceEventId}:${editedAtIso}`),
      targetSourceEventId,
      kind: "message.edited",
      occurredAt: editedAtIso,
      mode,
      conversation: {
        externalId: conversationExternalId,
        type: this.getConversationType(conversationExternalId, edit.conversationType ?? "direct"),
        ...(knownTitle ? { title: knownTitle } : {}),
      },
      editedAt: editedAtIso,
      revision: editedAtIso,
      message: {
        transport,
        contentType: inferContentType(text, attachments),
        ...(text ? { text } : {}),
        ...(attachments.length > 0 ? { attachments } : {}),
      },
    };

    const descriptors = extractDownloadableMediaDescriptors(
      "message.edited",
      conversationExternalId,
      targetSourceEventId,
      edit.attachments,
    );

    return { events: [event], descriptors };
  }

  mapMessageDelete(
    deletion: GoogleMessagesMessageDelete,
    options: { mode?: DeliveryMode } = {},
  ): MessageDeletedEvent[] {
    const conversationExternalId = normalizeGoogleMessagesConversationId(deletion.threadId);
    const targetSourceEventId = normalizeGoogleMessagesMessageId(deletion.messageId);
    if (
      !conversationExternalId ||
      !targetSourceEventId ||
      this.isConversationExcluded(conversationExternalId)
    ) {
      return [];
    }

    const deletedAt =
      deletion.deletedAtMs > 0 ? new Date(deletion.deletedAtMs) : new Date(this.now());
    const deletedAtIso = deletedAt.toISOString();
    const mode = this.resolveDeliveryMode(deletedAt, options.mode);
    const transport = classifyGoogleMessagesTransport({
      isRcs: deletion.isRcs,
      protocol: deletion.protocol,
      rcsCapabilities: deletion.rcsCapabilities,
    });
    const scope = deletion.deletionScope ?? "for_everyone";
    const knownTitle = this.chatTitles.get(conversationExternalId);

    return [
      {
        sourceEventId: boundSourceEventId(`gmsg_del:${targetSourceEventId}:${scope}`),
        targetSourceEventId,
        kind: "message.deleted",
        occurredAt: deletedAtIso,
        mode,
        conversation: {
          externalId: conversationExternalId,
          type: this.getConversationType(
            conversationExternalId,
            deletion.conversationType ?? "direct",
          ),
          ...(knownTitle ? { title: knownTitle } : {}),
        },
        transport,
        deletedAt: deletedAtIso,
        deletionScope: scope,
      },
    ];
  }

  mapReaction(
    reaction: GoogleMessagesReaction,
    threadIdOrExternalId: string,
    transportHint?: GoogleMessagesTransportKind,
    modeOverride?: DeliveryMode,
  ): ReactionSetEvent {
    const conversationExternalId = normalizeGoogleMessagesConversationId(
      reaction.threadId ?? threadIdOrExternalId,
    );
    const targetSourceEventId = normalizeGoogleMessagesMessageId(reaction.targetMessageId);
    const occurredAt =
      reaction.reactedAtMs > 0 ? new Date(reaction.reactedAtMs) : new Date(this.now());
    const occurredAtIso = occurredAt.toISOString();
    const mode = this.resolveDeliveryMode(occurredAt, modeOverride);
    const emoji = boundEmoji(reaction.emoji);
    const action = reaction.action ?? (emoji.length > 0 ? "add" : "remove");
    const phone = normalizePhoneE164(reaction.actorPhoneE164);
    const actorExternalId =
      phone ?? `gmsg_actor:${sanitizeProviderUserIdToken(reaction.actorId)}`;
    const displayName = toNonEmptyString(reaction.actorDisplayName, MAX_DISPLAY_NAME_LEN);
    const knownTitle = this.chatTitles.get(conversationExternalId);
    const transport =
      transportHint ?? this.chatTransports.get(conversationExternalId) ?? "rcs";

    return {
      sourceEventId: boundSourceEventId(
        `gmsg_react:${targetSourceEventId}:${actorExternalId}:${occurredAtIso}:${emoji || "remove"}`,
      ),
      kind: "reaction.set",
      occurredAt: occurredAtIso,
      mode,
      conversation: {
        externalId: conversationExternalId,
        type: this.getConversationType(
          conversationExternalId,
          reaction.conversationType ?? "direct",
        ),
        ...(knownTitle ? { title: knownTitle } : {}),
      },
      targetSourceEventId,
      transport,
      actor: {
        externalId: actorExternalId,
        ...(displayName ? { displayName } : {}),
        ...(reaction.isSelf !== undefined ? { isSelf: reaction.isSelf } : {}),
        identifiers: this.buildIdentifiers({
          actorId: reaction.actorId,
          phoneE164: phone,
        }),
      },
      emoji,
      action,
    };
  }
}
