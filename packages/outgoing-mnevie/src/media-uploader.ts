import path from "node:path";
import type { LocalAttachmentHandle, NormalizedIncomingEvent } from "@mnevie/connector-core";
import { sanitizeErrorCode } from "@mnevie/connector-kit/diagnostics";
import {
  ALLOWED_MEDIA_MIME_TYPES,
  DEFAULT_MAX_ATTACHMENT_BYTES,
  isConversationAttachmentsEnabled,
  normalizeMediaMimeType,
  uploadAttachmentMedia,
} from "@mnevie/connector-kit/media";
import type { ErrorReactionResult } from "@mnevie/connector-kit/runtime";
import { IngestionApiClientError, type IngestionClient } from "@mnevie/ingestion-client";
import type {
  AttachmentKind,
  IngestEvent,
  InstallationPolicyResponse,
  MessageAttachment,
} from "@mnevie/ingestion-protocol";

const ALLOWED_MEDIA_MIME_SET = new Set<string>(ALLOWED_MEDIA_MIME_TYPES);
const HEIC_BRANDS = new Set(["heic", "heix", "hevc", "hevx", "mif1", "msf1"]);

const MIME_EXTENSION_MAP: Record<string, string> = {
  "application/pdf": "pdf",
  "image/png": "png",
  "image/jpeg": "jpg",
  "image/webp": "webp",
  "image/heic": "heic",
  "text/calendar": "ics",
};

export function detectSupportedMimeTypeFromBytes(bytes: Uint8Array): string | undefined {
  if (bytes.byteLength >= 5) {
    // %PDF-
    if (
      bytes[0] === 0x25 &&
      bytes[1] === 0x50 &&
      bytes[2] === 0x44 &&
      bytes[3] === 0x46 &&
      bytes[4] === 0x2d
    ) {
      return "application/pdf";
    }
  }
  if (bytes.byteLength >= 8) {
    // PNG magic bytes: 89 50 4E 47 0D 0A 1A 0A
    if (
      bytes[0] === 0x89 &&
      bytes[1] === 0x50 &&
      bytes[2] === 0x4e &&
      bytes[3] === 0x47 &&
      bytes[4] === 0x0d &&
      bytes[5] === 0x0a &&
      bytes[6] === 0x1a &&
      bytes[7] === 0x0a
    ) {
      return "image/png";
    }
  }
  if (bytes.byteLength >= 3) {
    // JPEG magic bytes: FF D8 FF
    if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) {
      return "image/jpeg";
    }
  }
  if (bytes.byteLength >= 12) {
    // WEBP: RIFF....WEBP
    const riff = String.fromCharCode(bytes[0]!, bytes[1]!, bytes[2]!, bytes[3]!);
    const webp = String.fromCharCode(bytes[8]!, bytes[9]!, bytes[10]!, bytes[11]!);
    if (riff === "RIFF" && webp === "WEBP") {
      return "image/webp";
    }
    // ISO BMFF HEIC/HEIF: ....ftyp<brand>
    const ftyp = String.fromCharCode(bytes[4]!, bytes[5]!, bytes[6]!, bytes[7]!);
    if (ftyp === "ftyp") {
      const brand = String.fromCharCode(bytes[8]!, bytes[9]!, bytes[10]!, bytes[11]!).toLowerCase();
      if (HEIC_BRANDS.has(brand)) {
        return "image/heic";
      }
    }
  }
  // Strict iCalendar (text/calendar): UTF-8 without NUL bytes, BEGIN:VCALENDAR ... END:VCALENDAR
  if (bytes.byteLength >= 28 && !bytes.includes(0)) {
    try {
      const decoded = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
      const withoutBom = decoded.startsWith("\uFEFF") ? decoded.slice(1) : decoded;
      const trimmed = withoutBom.trim();
      if (
        /^BEGIN:VCALENDAR(?:\r?\n|$)/.test(trimmed) &&
        /(?:^|\r?\n)END:VCALENDAR(?:\r?\n|$)/.test(trimmed)
      ) {
        return "text/calendar";
      }
    } catch {
      return undefined;
    }
  }
  return undefined;
}

export function synthesizeAttachmentFileName(input: {
  kind: AttachmentKind;
  mimeType: string;
  eventId: string;
  rawFileName?: string;
}): string {
  const trimmed = input.rawFileName ? path.basename(input.rawFileName).trim() : "";
  if (trimmed.length >= 1 && trimmed.length <= 256) {
    return trimmed;
  }
  if (trimmed.length > 256) {
    return trimmed.slice(0, 256);
  }
  const safeId = input.eventId.replace(/[^A-Za-z0-9._-]/g, "_").slice(0, 64) || "att";
  const ext = MIME_EXTENSION_MAP[input.mimeType] ?? "bin";
  return `${input.kind}-${safeId}.${ext}`.slice(0, 256);
}

export function toSanitizedAttachmentPlaceholder(att: MessageAttachment): MessageAttachment {
  return {
    kind: att.kind,
    uploaded: false,
    ...(att.mimeType ? { mimeType: att.mimeType } : {}),
    ...(att.fileName ? { fileName: att.fileName } : {}),
    ...(att.sizeBytes !== undefined ? { sizeBytes: att.sizeBytes } : {}),
  };
}

function withReplacedAttachments(
  event: Extract<IngestEvent, { kind: "message.created" | "message.edited" }>,
  attachments: MessageAttachment[],
): IngestEvent {
  if (event.kind === "message.created") {
    return {
      ...event,
      message: {
        ...event.message,
        attachments,
      },
    };
  }
  return {
    ...event,
    message: {
      ...event.message,
      attachments,
    },
  };
}

function isBeforeSyncFrom(occurredAt: string, syncFrom: string | null): boolean {
  if (!syncFrom) {
    return false;
  }
  const occurredMs = Date.parse(occurredAt);
  const syncFromMs = Date.parse(syncFrom);
  if (!Number.isFinite(occurredMs) || !Number.isFinite(syncFromMs)) {
    return false;
  }
  return occurredMs < syncFromMs;
}

function isAuthOrUpgradeApiError(err: unknown): err is IngestionApiClientError {
  return (
    err instanceof IngestionApiClientError &&
    (err.status === 401 || err.status === 403 || err.status === 426)
  );
}

export function isPolicyPermittingAttachmentUpload(
  policy: InstallationPolicyResponse | null,
  event: Extract<IngestEvent, { kind: "message.created" | "message.edited" }>,
  options?: { allowWhenPolicyMissing?: boolean },
): boolean {
  if (!policy) {
    return options?.allowWhenPolicyMissing ?? false;
  }
  if (!policy.captureEnabled) {
    return false;
  }
  if (policy.excludedConversationIds.includes(event.conversation.externalId)) {
    return false;
  }
  if (isBeforeSyncFrom(event.occurredAt, policy.syncFrom)) {
    return false;
  }
  return isConversationAttachmentsEnabled(policy, event.conversation.externalId);
}

export interface ResolveIncomingAttachmentsDeps {
  getCachedPolicy: () => InstallationPolicyResponse | null;
  shouldAllowUploads: () => boolean;
  isRuntimeHalted: () => boolean;
  client: Pick<IngestionClient, "createMediaUpload">;
  handleApiError: (err: unknown) => Promise<ErrorReactionResult>;
  onAttachmentError?: (errorCode: string) => void;
  fetchImpl?: typeof fetch;
  now?: () => number;
  allowWhenPolicyMissing?: boolean;
}

export interface ResolveIncomingAttachmentsResult {
  events: IngestEvent[];
  aborted: boolean;
}

/**
 * Resolves `LocalAttachmentHandle[]` on `NormalizedIncomingEvent[]` against Mnevie's
 * cached `InstallationPolicyResponse` BEFORE invoking `handle.readBytes()` (D15).
 * Enforces size-before-MIME validation, GCS V4 signed PUT (`uploadAttachmentMedia`),
 * single-retry on 401/403/426, and clean degradation to `{ uploaded: false }` placeholders.
 */
export async function resolveIncomingEventAttachments(
  items: readonly NormalizedIncomingEvent[],
  deps: ResolveIncomingAttachmentsDeps,
): Promise<ResolveIncomingAttachmentsResult> {
  if (items.length === 0) {
    return { events: [], aborted: false };
  }

  const resolvedEvents: IngestEvent[] = [];

  for (const item of items) {
    if (deps.isRuntimeHalted()) {
      return { events: resolvedEvents, aborted: true };
    }

    const event = item.event;
    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      resolvedEvents.push(event);
      continue;
    }

    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      resolvedEvents.push(event);
      continue;
    }

    const cachedPolicy = deps.getCachedPolicy();
    const policyAllowsUpload =
      deps.shouldAllowUploads() &&
      isPolicyPermittingAttachmentUpload(cachedPolicy, event, {
        allowWhenPolicyMissing: deps.allowWhenPolicyMissing,
      });

    // D15: Zero disk-read / download calls when signed out or chat is unopted / excluded.
    if (!policyAllowsUpload || !item.attachments || item.attachments.length === 0) {
      resolvedEvents.push(
        withReplacedAttachments(event, rawAttachments.map(toSanitizedAttachmentPlaceholder)),
      );
      continue;
    }

    const maxBytes = cachedPolicy?.limits.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES;
    const convId = event.conversation.externalId;
    const targetEventId =
      event.kind === "message.edited" ? event.targetSourceEventId : event.sourceEventId;
    const nextAttachments: MessageAttachment[] = [];

    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const rawAtt = rawAttachments[idx]!;
      const placeholder = toSanitizedAttachmentPlaceholder(rawAtt);

      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      const handle: LocalAttachmentHandle | undefined = item.attachments[idx];
      if (!deps.shouldAllowUploads() || !handle) {
        nextAttachments.push(placeholder);
        continue;
      }

      // 1. Enforce sizeBytes <= maxBytes BEFORE MIME allowlist check and BEFORE readBytes() (D15).
      const declaredSize = handle.sizeBytes ?? rawAtt.sizeBytes;
      if (declaredSize !== undefined) {
        if (declaredSize <= 0) {
          deps.onAttachmentError?.("empty_file");
          nextAttachments.push(placeholder);
          continue;
        }
        if (declaredSize > maxBytes) {
          deps.onAttachmentError?.("payload_too_large");
          nextAttachments.push(placeholder);
          continue;
        }
      }

      // 2. Pre-flight declared MIME check after size check so unsupported types are never read.
      const declaredMime = handle.mimeType ?? rawAtt.mimeType;
      let preNormalizedMime: string | undefined;
      if (declaredMime) {
        preNormalizedMime = normalizeMediaMimeType(declaredMime);
        if (!ALLOWED_MEDIA_MIME_SET.has(preNormalizedMime)) {
          deps.onAttachmentError?.("unsupported_mime_type");
          nextAttachments.push(placeholder);
          continue;
        }
      }

      // 3. Lazy read from incoming handle (never called for non-opted or excluded chats).
      let bytes: Uint8Array;
      try {
        bytes = await handle.readBytes();
      } catch (err) {
        deps.onAttachmentError?.(sanitizeErrorCode(err));
        nextAttachments.push(placeholder);
        continue;
      }

      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      // 4. Re-check actual byte length BEFORE MIME detection / upload.
      if (bytes.byteLength <= 0) {
        deps.onAttachmentError?.("empty_file");
        nextAttachments.push(placeholder);
        continue;
      }
      if (bytes.byteLength > maxBytes) {
        deps.onAttachmentError?.("payload_too_large");
        nextAttachments.push(placeholder);
        continue;
      }

      const effectiveMime = preNormalizedMime ?? detectSupportedMimeTypeFromBytes(bytes);
      if (!effectiveMime || !ALLOWED_MEDIA_MIME_SET.has(effectiveMime)) {
        deps.onAttachmentError?.("unsupported_mime_type");
        nextAttachments.push(placeholder);
        continue;
      }

      const fileName = synthesizeAttachmentFileName({
        kind: rawAtt.kind,
        mimeType: effectiveMime,
        eventId: targetEventId,
        rawFileName: handle.fileName ?? rawAtt.fileName,
      });

      const attemptUpload = async (): Promise<MessageAttachment> =>
        await uploadAttachmentMedia({
          client: deps.client,
          conversationExternalId: convId,
          kind: rawAtt.kind,
          fileName,
          mimeType: effectiveMime,
          bytes,
          ...(cachedPolicy ? { policy: cachedPolicy } : {}),
          maxAttachmentBytes: maxBytes,
          fetchImpl: deps.fetchImpl,
          now: deps.now,
        });

      try {
        const uploaded = await attemptUpload();
        nextAttachments.push(uploaded);
      } catch (err) {
        if (isAuthOrUpgradeApiError(err)) {
          const reaction = await deps.handleApiError(err);
          if (deps.isRuntimeHalted()) {
            return { events: resolvedEvents, aborted: true };
          }
          if (reaction.handled && reaction.action === "retry_once" && deps.shouldAllowUploads()) {
            try {
              const retried = await attemptUpload();
              nextAttachments.push(retried);
              continue;
            } catch (retryErr) {
              if (isAuthOrUpgradeApiError(retryErr)) {
                await deps.handleApiError(retryErr);
                if (deps.isRuntimeHalted()) {
                  return { events: resolvedEvents, aborted: true };
                }
              }
              deps.onAttachmentError?.(sanitizeErrorCode(retryErr));
              nextAttachments.push(placeholder);
              continue;
            }
          }
          deps.onAttachmentError?.(sanitizeErrorCode(err));
          nextAttachments.push(placeholder);
          continue;
        }

        deps.onAttachmentError?.(sanitizeErrorCode(err));
        nextAttachments.push(placeholder);
      }
    }

    resolvedEvents.push(withReplacedAttachments(event, nextAttachments));
  }

  return { events: resolvedEvents, aborted: false };
}
