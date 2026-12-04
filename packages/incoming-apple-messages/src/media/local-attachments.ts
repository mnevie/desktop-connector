import fs from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import type { LocalAttachmentHandle } from "@mnevie/connector-core";
import {
  ALLOWED_MEDIA_MIME_TYPES,
  DEFAULT_MAX_ATTACHMENT_BYTES,
  normalizeMediaMimeType,
} from "@mnevie/connector-kit/media";
import type { IngestEvent } from "@mnevie/ingestion-protocol";
import type { TextingAttachmentDescriptor } from "../mapper/texting-to-ingest.js";

const ALLOWED_MEDIA_MIME_SET = new Set<string>(ALLOWED_MEDIA_MIME_TYPES);
const ALLOWED_ATTACHMENT_EXTENSIONS = new Set<string>([
  ".pdf",
  ".png",
  ".jpg",
  ".jpeg",
  ".webp",
  ".heic",
  ".heif",
  ".ics",
]);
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
  | "attachment_not_a_file"
  | "attachment_empty_file"
  | "attachment_payload_too_large"
  | "attachment_unsupported_extension"
  | "attachment_unsupported_mime"
  | "attachment_source_stopped"
  | "attachment_paused"
  | "attachment_disabled";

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

export function isAllowedAttachmentExtension(filePathOrName: string | null | undefined): boolean {
  if (!filePathOrName) {
    return true;
  }
  const ext = path.extname(filePathOrName.trim()).toLowerCase();
  if (!ext) {
    return true;
  }
  return ALLOWED_ATTACHMENT_EXTENSIONS.has(ext);
}

export function validateAttachmentExtensionAndMime(params: {
  filePath?: string | null;
  fileName?: string | null;
  mimeType?: string | null;
}): string | undefined {
  if (params.fileName && !isAllowedAttachmentExtension(params.fileName)) {
    throw new LocalAttachmentError(
      "attachment_unsupported_extension",
      `Unsupported attachment extension on "${params.fileName}".`,
    );
  }
  if (params.filePath && !isAllowedAttachmentExtension(params.filePath)) {
    throw new LocalAttachmentError(
      "attachment_unsupported_extension",
      "Unsupported attachment file extension.",
    );
  }
  if (params.mimeType) {
    const normalized = normalizeMediaMimeType(params.mimeType);
    if (!ALLOWED_MEDIA_MIME_SET.has(normalized)) {
      throw new LocalAttachmentError(
        "attachment_unsupported_mime",
        `Unsupported attachment MIME type: "${normalized}".`,
      );
    }
    return normalized;
  }
  return undefined;
}

export interface BuildLocalAttachmentHandlesOptions {
  attachmentsRootDir?: string;
  isHalted?: () => boolean;
  isPaused?: () => boolean;
  isConversationAttachmentsEnabled?: (conversationExternalId: string) => boolean;
  maxAttachmentBytes?: number;
}

function makeDescriptorKey(
  eventKind: "message.created" | "message.edited",
  conversationExternalId: string,
  targetSourceEventId: string,
): string {
  return `${eventKind}:${conversationExternalId}:${targetSourceEventId}`;
}

export function createLazyLocalAttachmentHandle(
  descriptor: TextingAttachmentDescriptor,
  options: BuildLocalAttachmentHandlesOptions = {},
): LocalAttachmentHandle {
  const maxBytes = options.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES;
  const normalizedMime = descriptor.mimeType
    ? normalizeMediaMimeType(descriptor.mimeType)
    : undefined;

  const assertReadAllowed = (): void => {
    if (options.isHalted?.()) {
      throw new LocalAttachmentError(
        "attachment_source_stopped",
        "Apple Messages incoming connector has stopped.",
      );
    }
    if (options.isPaused?.()) {
      throw new LocalAttachmentError(
        "attachment_paused",
        "Apple Messages capture is paused.",
      );
    }
    if (
      options.isConversationAttachmentsEnabled &&
      !options.isConversationAttachmentsEnabled(descriptor.conversationExternalId)
    ) {
      throw new LocalAttachmentError(
        "attachment_disabled",
        "Attachments are disabled or conversation is excluded.",
      );
    }
  };

  return {
    attachmentId: descriptor.attachmentId,
    ...(descriptor.fileName ? { fileName: descriptor.fileName } : {}),
    ...(normalizedMime ? { mimeType: normalizedMime } : {}),
    ...(descriptor.sizeBytes !== undefined ? { sizeBytes: descriptor.sizeBytes } : {}),
    async readBytes(): Promise<Uint8Array> {
      assertReadAllowed();

      const resolved = resolveLocalAttachmentPath(
        descriptor.rawFilename,
        options.attachmentsRootDir,
      );

      if (resolved.stat.size <= 0) {
        throw new LocalAttachmentError(
          "attachment_empty_file",
          "Attachment file is empty.",
        );
      }
      if (resolved.stat.size > maxBytes) {
        throw new LocalAttachmentError(
          "attachment_payload_too_large",
          `Attachment file exceeds max allowed size (${maxBytes} bytes).`,
        );
      }

      const preNormalizedMime = validateAttachmentExtensionAndMime({
        filePath: resolved.realTarget,
        fileName: descriptor.fileName,
        mimeType: descriptor.mimeType,
      });

      const buf = await fs.promises.readFile(resolved.realTarget);
      assertReadAllowed();

      if (buf.byteLength <= 0) {
        throw new LocalAttachmentError(
          "attachment_empty_file",
          "Attachment file is empty.",
        );
      }
      if (buf.byteLength > maxBytes) {
        throw new LocalAttachmentError(
          "attachment_payload_too_large",
          `Attachment file exceeds max allowed size (${maxBytes} bytes).`,
        );
      }

      const effectiveMime = preNormalizedMime ?? detectSupportedMimeTypeFromBytes(buf);
      if (!effectiveMime || !ALLOWED_MEDIA_MIME_SET.has(effectiveMime)) {
        throw new LocalAttachmentError(
          "attachment_unsupported_mime",
          "Attachment file MIME type is unsupported.",
        );
      }

      return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
    },
  };
}

export function buildLocalAttachmentHandlesByEvent(
  events: readonly IngestEvent[],
  descriptors: readonly TextingAttachmentDescriptor[],
  options: BuildLocalAttachmentHandlesOptions = {},
): Map<number, LocalAttachmentHandle[]> {
  const result = new Map<number, LocalAttachmentHandle[]>();
  if (events.length === 0 || descriptors.length === 0) {
    return result;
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

  for (let eventIdx = 0; eventIdx < events.length; eventIdx += 1) {
    const event = events[eventIdx]!;
    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      continue;
    }
    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      continue;
    }

    const convId = event.conversation.externalId;
    const targetId =
      event.kind === "message.edited" ? event.targetSourceEventId : event.sourceEventId;
    const key = makeDescriptorKey(event.kind, convId, targetId);
    const eventDescriptors = descriptorQueueByKey.get(key)?.shift() ?? [];
    if (eventDescriptors.length === 0) {
      continue;
    }

    const handles: LocalAttachmentHandle[] = [];
    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const rawAtt = rawAttachments[idx]!;
      const descriptor = eventDescriptors.find((d) => d.attachmentIndex === idx);
      if (descriptor) {
        handles.push(createLazyLocalAttachmentHandle(descriptor, options));
      } else {
        handles.push({
          attachmentId: `${targetId}:att:${idx}`,
          ...(rawAtt.fileName ? { fileName: rawAtt.fileName } : {}),
          ...(rawAtt.mimeType ? { mimeType: rawAtt.mimeType } : {}),
          ...(rawAtt.sizeBytes !== undefined ? { sizeBytes: rawAtt.sizeBytes } : {}),
          async readBytes(): Promise<Uint8Array> {
            throw new LocalAttachmentError(
              "attachment_missing_path",
              "Attachment descriptor is missing.",
            );
          },
        });
      }
    }
    result.set(eventIdx, handles);
  }

  return result;
}
