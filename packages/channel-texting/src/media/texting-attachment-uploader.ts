import fs from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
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
  IngestEvent,
  InstallationPolicyResponse,
  MessageAttachment,
} from "@mnevie/ingestion-protocol";
import {
  synthesizeAttachmentFileName,
  type TextingAttachmentDescriptor,
} from "../mapper/texting-to-ingest.js";

const ALLOWED_MEDIA_MIME_SET = new Set<string>(ALLOWED_MEDIA_MIME_TYPES);
const HEIC_BRANDS = new Set(["heic", "heix", "hevc", "hevx", "mif1", "msf1"]);
const TILDE_ATTACHMENTS_PREFIX = "~/Library/Messages/Attachments/";
const TILDE_ATTACHMENTS_ROOT = "~/Library/Messages/Attachments";

export type LocalAttachmentErrorCode =
  | "attachment_missing_path"
  | "attachment_invalid_path"
  | "attachment_root_unavailable"
  | "attachment_path_outside_root"
  | "attachment_not_found"
  | "attachment_unreadable"
  | "attachment_not_a_file";

export class LocalAttachmentError extends Error {
  readonly code: LocalAttachmentErrorCode;

  constructor(code: LocalAttachmentErrorCode, message: string) {
    super(message);
    this.name = "LocalAttachmentError";
    this.code = code;
  }
}

export function getDefaultAttachmentsRootDir(): string {
  return path.join(homedir(), "Library", "Messages", "Attachments");
}

function isContainedInsideRoot(realRoot: string, candidateOrTarget: string): boolean {
  const rel = path.relative(realRoot, candidateOrTarget);
  if (!rel || rel === "." || rel.startsWith("..") || path.isAbsolute(rel)) {
    return false;
  }
  const rootWithSep = realRoot.endsWith(path.sep) ? realRoot : `${realRoot}${path.sep}`;
  return candidateOrTarget.startsWith(rootWithSep);
}

export interface ResolvedLocalAttachment {
  realRoot: string;
  realTarget: string;
  stat: fs.Stats;
}

export function resolveLocalAttachmentPath(
  rawFilename: string | null | undefined,
  attachmentsRootDir: string = getDefaultAttachmentsRootDir(),
): ResolvedLocalAttachment {
  if (typeof rawFilename !== "string") {
    throw new LocalAttachmentError("attachment_missing_path", "Attachment filename is missing.");
  }
  if (rawFilename.includes("\0")) {
    throw new LocalAttachmentError(
      "attachment_invalid_path",
      "Attachment filename contains invalid NUL byte.",
    );
  }
  const trimmed = rawFilename.trim();
  if (!trimmed) {
    throw new LocalAttachmentError("attachment_missing_path", "Attachment filename is empty.");
  }

  let realRoot: string;
  try {
    realRoot = fs.realpathSync(attachmentsRootDir);
    if (!fs.statSync(realRoot).isDirectory()) {
      throw new LocalAttachmentError(
        "attachment_root_unavailable",
        "Attachments root path is not a directory.",
      );
    }
  } catch (err) {
    if (err instanceof LocalAttachmentError) {
      throw err;
    }
    throw new LocalAttachmentError(
      "attachment_root_unavailable",
      "Attachments root directory is unavailable.",
    );
  }

  let candidatePath: string;
  if (trimmed === TILDE_ATTACHMENTS_ROOT || trimmed === "~") {
    throw new LocalAttachmentError(
      "attachment_path_outside_root",
      "Attachment path cannot point to root directory.",
    );
  } else if (trimmed.startsWith(TILDE_ATTACHMENTS_PREFIX)) {
    const suffix = trimmed.slice(TILDE_ATTACHMENTS_PREFIX.length);
    candidatePath = path.resolve(realRoot, suffix);
  } else if (trimmed.startsWith("~/")) {
    candidatePath = path.resolve(homedir(), trimmed.slice(2));
  } else if (!path.isAbsolute(trimmed)) {
    candidatePath = path.resolve(realRoot, trimmed);
  } else {
    candidatePath = path.resolve(trimmed);
  }

  if (!isContainedInsideRoot(realRoot, candidatePath)) {
    throw new LocalAttachmentError(
      "attachment_path_outside_root",
      "Attachment path resolves outside attachments root directory.",
    );
  }

  let realTarget: string;
  try {
    realTarget = fs.realpathSync(candidatePath);
  } catch (err) {
    const nodeCode =
      typeof err === "object" && err !== null && "code" in err
        ? String((err as { code?: unknown }).code)
        : "";
    if (nodeCode === "ENOENT" || nodeCode === "ENOTDIR") {
      throw new LocalAttachmentError(
        "attachment_not_found",
        "Attachment file does not exist.",
      );
    }
    throw new LocalAttachmentError(
      "attachment_unreadable",
      "Attachment file cannot be resolved.",
    );
  }

  if (!isContainedInsideRoot(realRoot, realTarget)) {
    throw new LocalAttachmentError(
      "attachment_path_outside_root",
      "Attachment symlink escapes attachments root directory.",
    );
  }

  let stat: fs.Stats;
  try {
    stat = fs.statSync(realTarget);
  } catch {
    throw new LocalAttachmentError(
      "attachment_unreadable",
      "Attachment file metadata cannot be read.",
    );
  }

  if (!stat.isFile()) {
    throw new LocalAttachmentError(
      "attachment_not_a_file",
      "Attachment target is not a regular file.",
    );
  }

  return { realRoot, realTarget, stat };
}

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

function toSanitizedPlaceholder(att: MessageAttachment): MessageAttachment {
  return {
    kind: att.kind,
    uploaded: false,
    ...(att.mimeType ? { mimeType: att.mimeType } : {}),
    ...(att.fileName ? { fileName: att.fileName } : {}),
    ...(att.sizeBytes !== undefined ? { sizeBytes: att.sizeBytes } : {}),
  };
}

function isAuthOrUpgradeApiError(err: unknown): err is IngestionApiClientError {
  return (
    err instanceof IngestionApiClientError &&
    (err.status === 401 || err.status === 403 || err.status === 426)
  );
}

function makeDescriptorKey(
  eventKind: "message.created" | "message.edited",
  conversationExternalId: string,
  targetSourceEventId: string,
): string {
  return `${eventKind}:${conversationExternalId}:${targetSourceEventId}`;
}

export interface ResolveTextingEventAttachmentsDeps {
  attachmentsRootDir?: string;
  isMapperAttachmentsEnabled: (conversationExternalId: string) => boolean;
  getCachedPolicy: () => InstallationPolicyResponse | null;
  shouldAllowUploads: () => boolean;
  isRuntimeHalted: () => boolean;
  client: Pick<IngestionClient, "createMediaUpload">;
  handleApiError: (err: unknown) => Promise<ErrorReactionResult>;
  onAttachmentError?: (errorCode: string) => void;
  fetchImpl?: typeof fetch;
  now?: () => number;
}

export interface ResolveTextingEventAttachmentsResult {
  events: IngestEvent[];
  aborted: boolean;
}

export async function resolveTextingEventAttachments(
  events: readonly IngestEvent[],
  descriptors: readonly TextingAttachmentDescriptor[],
  deps: ResolveTextingEventAttachmentsDeps,
): Promise<ResolveTextingEventAttachmentsResult> {
  if (events.length === 0) {
    return { events: [], aborted: false };
  }

  const descriptorQueueByKey = new Map<string, TextingAttachmentDescriptor[][]>();
  for (const desc of descriptors) {
    const key = makeDescriptorKey(
      desc.eventKind,
      desc.conversationExternalId,
      desc.targetSourceEventId,
    );
    let queue = descriptorQueueByKey.get(key);
    if (!queue) {
      queue = [];
      descriptorQueueByKey.set(key, queue);
    }
    let group = queue[queue.length - 1];
    if (!group || group.some((existing) => existing.attachmentIndex === desc.attachmentIndex)) {
      group = [];
      queue.push(group);
    }
    group.push(desc);
  }

  const resolvedEvents: IngestEvent[] = [];

  for (const event of events) {
    if (deps.isRuntimeHalted()) {
      return { events: resolvedEvents, aborted: true };
    }

    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      resolvedEvents.push(event);
      continue;
    }

    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      resolvedEvents.push(event);
      continue;
    }

    const convId = event.conversation.externalId;
    const targetId =
      event.kind === "message.edited" ? event.targetSourceEventId : event.sourceEventId;
    const key = makeDescriptorKey(event.kind, convId, targetId);
    const eventDescriptors = descriptorQueueByKey.get(key)?.shift() ?? [];

    const cachedPolicy = deps.getCachedPolicy();
    const optedIn =
      deps.shouldAllowUploads() &&
      deps.isMapperAttachmentsEnabled(convId) &&
      (!cachedPolicy || isConversationAttachmentsEnabled(cachedPolicy, convId));

    // Attachments are OFF by default: non-opted or excluded chats do zero disk I/O and zero upload API calls.
    if (!optedIn) {
      resolvedEvents.push(
        withReplacedAttachments(event, rawAttachments.map(toSanitizedPlaceholder)),
      );
      continue;
    }

    const maxBytes = cachedPolicy?.limits.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES;
    const nextAttachments: MessageAttachment[] = [];

    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const placeholder = toSanitizedPlaceholder(rawAttachments[idx]!);
      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      const descriptor = eventDescriptors.find((d) => d.attachmentIndex === idx);
      if (!deps.shouldAllowUploads() || !descriptor) {
        nextAttachments.push(placeholder);
        continue;
      }

      // 1. Safe path containment & regular file stat BEFORE reading bytes.
      let resolvedPath: ResolvedLocalAttachment;
      try {
        resolvedPath = resolveLocalAttachmentPath(
          descriptor.rawFilename,
          deps.attachmentsRootDir,
        );
      } catch (err) {
        const code =
          err instanceof LocalAttachmentError ? err.code : sanitizeErrorCode(err);
        deps.onAttachmentError?.(code);
        nextAttachments.push(placeholder);
        continue;
      }

      // 2. Enforce size <= maxBytes BEFORE MIME allowlist check and BEFORE reading file bytes (D15).
      if (resolvedPath.stat.size <= 0) {
        deps.onAttachmentError?.("empty_file");
        nextAttachments.push(placeholder);
        continue;
      }
      if (resolvedPath.stat.size > maxBytes) {
        deps.onAttachmentError?.("payload_too_large");
        nextAttachments.push(placeholder);
        continue;
      }

      // 3. Pre-flight declared MIME check after size check so unsupported types are not read from disk.
      let preNormalizedMime: string | undefined;
      if (descriptor.mimeType) {
        preNormalizedMime = normalizeMediaMimeType(descriptor.mimeType);
        if (!ALLOWED_MEDIA_MIME_SET.has(preNormalizedMime)) {
          deps.onAttachmentError?.("unsupported_mime_type");
          nextAttachments.push(placeholder);
          continue;
        }
      }

      // 4. Read file bytes bounded by verified stat.size <= maxBytes.
      let bytes: Buffer;
      try {
        bytes = await fs.promises.readFile(resolvedPath.realTarget);
      } catch (err) {
        deps.onAttachmentError?.(sanitizeErrorCode(err));
        nextAttachments.push(placeholder);
        continue;
      }

      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      // 5. Re-check actual byte length BEFORE MIME detection / upload.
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
        kind: descriptor.kind,
        mimeType: effectiveMime,
        messageId: descriptor.targetSourceEventId,
        rawFileName: descriptor.fileName,
      });

      const attemptUpload = async (): Promise<MessageAttachment> =>
        await uploadAttachmentMedia({
          client: deps.client,
          conversationExternalId: convId,
          kind: descriptor.kind,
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
