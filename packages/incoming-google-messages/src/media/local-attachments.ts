import type { LocalAttachmentHandle, NormalizedIncomingEvent } from "@mnevie/connector-core";
import { DEFAULT_MAX_ATTACHMENT_BYTES } from "@mnevie/connector-kit/media";
import type { IngestEvent } from "@mnevie/ingestion-protocol";
import type { DownloadableMediaDescriptor } from "../mapper/gmessages-to-ingest.js";
import type { GoogleMessagesAttachmentDescriptor } from "../types.js";

export interface BuildNormalizedEventsDeps {
  sourceId: string;
  receivedAtIso: string;
  isConversationExcluded: (conversationExternalId: string) => boolean;
  isConversationAttachmentsEnabled: (conversationExternalId: string) => boolean;
  isPaused: () => boolean;
  isHalted: () => boolean;
  downloadMedia: (
    mediaDescriptor: GoogleMessagesAttachmentDescriptor,
    options: { maxBytes: number; timeoutMs?: number },
  ) => Promise<Uint8Array>;
  maxAttachmentBytes?: number;
  downloadTimeoutMs?: number;
}

function makeDescriptorKey(
  eventKind: "message.created" | "message.edited",
  conversationExternalId: string,
  targetSourceEventId: string,
): string {
  return `${eventKind}:${conversationExternalId}:${targetSourceEventId}`;
}

export function createLazyLocalAttachmentHandle(params: {
  attachmentId: string;
  conversationExternalId: string;
  descriptor: DownloadableMediaDescriptor;
  deps: Pick<
    BuildNormalizedEventsDeps,
    "isConversationAttachmentsEnabled" | "isPaused" | "isHalted" | "downloadMedia"
  >;
  maxBytes: number;
  timeoutMs: number;
}): LocalAttachmentHandle {
  const { attachmentId, conversationExternalId, descriptor, deps, maxBytes, timeoutMs } = params;
  return {
    attachmentId,
    ...(descriptor.fileName ? { fileName: descriptor.fileName } : {}),
    ...(descriptor.mimeType ? { mimeType: descriptor.mimeType } : {}),
    ...(descriptor.sizeBytes !== undefined ? { sizeBytes: descriptor.sizeBytes } : {}),
    async readBytes(): Promise<Uint8Array> {
      if (deps.isHalted()) {
        throw Object.assign(new Error("Google Messages connector is halted."), {
          code: "gmessages_media_download_halted",
        });
      }
      if (deps.isPaused()) {
        throw Object.assign(new Error("Google Messages capture is paused."), {
          code: "gmessages_media_download_paused",
        });
      }
      if (!deps.isConversationAttachmentsEnabled(conversationExternalId)) {
        throw Object.assign(
          new Error("Attachments are disabled for this Google Messages conversation."),
          { code: "gmessages_attachments_disabled" },
        );
      }
      if (
        descriptor.sizeBytes !== undefined &&
        descriptor.sizeBytes > maxBytes
      ) {
        throw Object.assign(
          new Error(
            `Google Messages attachment exceeds maximum allowed bytes (${descriptor.sizeBytes} > ${maxBytes}).`,
          ),
          { code: "gmessages_media_payload_too_large" },
        );
      }
      const bytes = await deps.downloadMedia(descriptor.mediaDescriptor, {
        maxBytes,
        timeoutMs,
      });
      if (bytes.byteLength > maxBytes) {
        throw Object.assign(
          new Error(
            `Google Messages attachment exceeds maximum allowed bytes (${bytes.byteLength} > ${maxBytes}).`,
          ),
          { code: "gmessages_media_payload_too_large" },
        );
      }
      return bytes;
    },
  };
}

export function buildNormalizedIncomingEvents(
  events: readonly IngestEvent[],
  descriptors: readonly DownloadableMediaDescriptor[],
  deps: BuildNormalizedEventsDeps,
): NormalizedIncomingEvent[] {
  if (events.length === 0) {
    return [];
  }

  const maxBytes = deps.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES;
  const timeoutMs = deps.downloadTimeoutMs ?? 30_000;

  const descriptorQueueByKey = new Map<string, DownloadableMediaDescriptor[][]>();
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

  const normalized: NormalizedIncomingEvent[] = [];

  for (const event of events) {
    if (
      (event.kind === "message.created" ||
        event.kind === "message.edited" ||
        event.kind === "message.deleted" ||
        event.kind === "reaction.set") &&
      deps.isConversationExcluded(event.conversation.externalId)
    ) {
      continue;
    }

    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      normalized.push({
        sourceId: deps.sourceId,
        event,
        receivedAtIso: deps.receivedAtIso,
      });
      continue;
    }

    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      normalized.push({
        sourceId: deps.sourceId,
        event,
        receivedAtIso: deps.receivedAtIso,
      });
      continue;
    }

    const convId = event.conversation.externalId;
    const targetId =
      event.kind === "message.edited" ? event.targetSourceEventId : event.sourceEventId;
    const key = makeDescriptorKey(event.kind, convId, targetId);
    const eventDescriptors = descriptorQueueByKey.get(key)?.shift() ?? [];

    if (!deps.isConversationAttachmentsEnabled(convId) || eventDescriptors.length === 0) {
      normalized.push({
        sourceId: deps.sourceId,
        event,
        receivedAtIso: deps.receivedAtIso,
      });
      continue;
    }

    const handles: LocalAttachmentHandle[] = [];
    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const rawAtt = rawAttachments[idx]!;
      const descriptor = eventDescriptors.find((d) => d.attachmentIndex === idx);
      if (!descriptor) {
        handles.push({
          attachmentId: `${targetId}:${idx}`,
          ...(rawAtt.fileName ? { fileName: rawAtt.fileName } : {}),
          ...(rawAtt.mimeType ? { mimeType: rawAtt.mimeType } : {}),
          ...(rawAtt.sizeBytes !== undefined ? { sizeBytes: rawAtt.sizeBytes } : {}),
          async readBytes(): Promise<Uint8Array> {
            throw Object.assign(
              new Error("Google Messages attachment has no downloadable media descriptor."),
              { code: "gmessages_media_download_unavailable" },
            );
          },
        });
        continue;
      }
      handles.push(
        createLazyLocalAttachmentHandle({
          attachmentId: `${targetId}:${idx}`,
          conversationExternalId: convId,
          descriptor,
          deps,
          maxBytes,
          timeoutMs,
        }),
      );
    }

    normalized.push({
      sourceId: deps.sourceId,
      event,
      ...(handles.length > 0 ? { attachments: handles } : {}),
      receivedAtIso: deps.receivedAtIso,
    });
  }

  return normalized;
}
