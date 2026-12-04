import type { LocalAttachmentHandle, NormalizedIncomingEvent } from "@mnevie/connector-core";
import { DEFAULT_MAX_ATTACHMENT_BYTES } from "@mnevie/connector-kit/media";
import type { IngestEvent } from "@mnevie/ingestion-protocol";
import type { WAMessage } from "@whiskeysockets/baileys";
import type { DownloadableMediaDescriptor } from "../mapper/wa-to-ingest.js";

export interface BuildNormalizedEventsDeps {
  sourceId: string;
  receivedAtIso: string;
  isConversationExcluded: (conversationExternalId: string) => boolean;
  isAttachmentsEnabledForChat: (conversationExternalId: string) => boolean;
  shouldAllowDownloads: () => boolean;
  downloadMedia: (
    message: WAMessage,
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
    "isAttachmentsEnabledForChat" | "shouldAllowDownloads" | "downloadMedia"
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
      if (
        !deps.shouldAllowDownloads() ||
        !deps.isAttachmentsEnabledForChat(conversationExternalId) ||
        !descriptor.downloadableMessage
      ) {
        throw Object.assign(new Error("WhatsApp media download is unavailable."), {
          code: "wa_media_download_unavailable",
        });
      }
      return await deps.downloadMedia(descriptor.downloadableMessage, {
        maxBytes,
        timeoutMs,
      });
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

    if (!deps.isAttachmentsEnabledForChat(convId) || eventDescriptors.length === 0) {
      normalized.push({
        sourceId: deps.sourceId,
        event,
        receivedAtIso: deps.receivedAtIso,
      });
      continue;
    }

    const handles: LocalAttachmentHandle[] = [];
    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const descriptor = eventDescriptors.find((d) => d.attachmentIndex === idx);
      if (!descriptor || !descriptor.hasMediaKeys || !descriptor.downloadableMessage) {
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
