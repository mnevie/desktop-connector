import type { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";

export interface SpoolPurgeResult {
  deletedEvents: number;
  scrubbedConversations: number;
}

const MAX_PURGE_SCAN_LIMIT = 1_000_000;
const DELETE_CHUNK_SIZE = 500;

function purgeSpoolWhere(
  store: EncryptedConnectorStore,
  shouldPurge: (conversationExternalId: string) => boolean,
): SpoolPurgeResult {
  if (store.isClosed()) {
    return { deletedEvents: 0, scrubbedConversations: 0 };
  }

  const rows = store.peekHeadSpoolEvents(MAX_PURGE_SCAN_LIMIT);
  if (rows.length === 0) {
    return { deletedEvents: 0, scrubbedConversations: 0 };
  }

  const seqsToDelete: number[] = [];
  const scrubbedReEnqueues: Array<{
    sourceEventId: string;
    payloadJson: string;
    enqueuedAtMs: number;
  }> = [];
  let deletedEvents = 0;

  for (const row of rows) {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(row.payloadJson) as Record<string, unknown>;
    } catch {
      continue;
    }

    const conv = parsed["conversation"] as Record<string, unknown> | undefined;
    const convId =
      typeof conv?.["externalId"] === "string" ? conv["externalId"].trim() : "";
    if (!convId || !shouldPurge(convId)) {
      continue;
    }

    if (row.kind === "conversation.upserted") {
      const alreadyScrubbed =
        parsed["excluded"] === true &&
        !("members" in parsed) &&
        !("membersAdded" in parsed) &&
        !("membersRemoved" in parsed) &&
        !("rosterComplete" in parsed);
      if (alreadyScrubbed) {
        continue;
      }

      const rawTitle = conv?.["title"];
      const title =
        typeof rawTitle === "string" && rawTitle.trim() ? rawTitle.trim() : undefined;
      const scrubbed = {
        sourceEventId: parsed["sourceEventId"],
        kind: "conversation.upserted",
        occurredAt: parsed["occurredAt"],
        mode: parsed["mode"],
        conversation: {
          externalId: convId,
          type: conv?.["type"],
          ...(title ? { title } : {}),
        },
        excluded: true,
      };

      seqsToDelete.push(row.seq);
      scrubbedReEnqueues.push({
        sourceEventId: row.sourceEventId,
        payloadJson: JSON.stringify(scrubbed),
        enqueuedAtMs: row.enqueuedAtMs,
      });
    } else if (
      row.kind === "message.created" ||
      row.kind === "message.edited" ||
      row.kind === "message.deleted" ||
      row.kind === "reaction.set"
    ) {
      seqsToDelete.push(row.seq);
      deletedEvents += 1;
    }
  }

  for (let i = 0; i < seqsToDelete.length; i += DELETE_CHUNK_SIZE) {
    store.deleteSpoolEvents(seqsToDelete.slice(i, i + DELETE_CHUNK_SIZE));
  }

  for (const item of scrubbedReEnqueues) {
    store.enqueueSpoolEvent({
      sourceEventId: item.sourceEventId,
      kind: "conversation.upserted",
      payloadJson: item.payloadJson,
      enqueuedAtMs: item.enqueuedAtMs,
    });
  }

  return {
    deletedEvents,
    scrubbedConversations: scrubbedReEnqueues.length,
  };
}

/**
 * Atomically deletes unsent message/reaction events for excluded conversations from
 * `outbound_spool` and scrubs any queued `conversation.upserted` rows to metadata-only
 * `{ externalId, type, title?, excluded: true }` (T09).
 */
export function purgeExcludedConversationsFromSpool(
  store: EncryptedConnectorStore,
  conversationExternalIds: Iterable<string>,
): SpoolPurgeResult {
  const excludedSet = new Set<string>();
  for (const id of conversationExternalIds) {
    const trimmed = id.trim();
    if (trimmed) {
      excludedSet.add(trimmed);
    }
  }
  if (excludedSet.size === 0) {
    return { deletedEvents: 0, scrubbedConversations: 0 };
  }
  return purgeSpoolWhere(store, (convId) => excludedSet.has(convId));
}

export function purgeNonIncludedConversationsFromSpool(
  store: EncryptedConnectorStore,
  includedConversationIds: Iterable<string>,
): SpoolPurgeResult {
  const includedSet = new Set<string>();
  for (const id of includedConversationIds) {
    const trimmed = id.trim();
    if (trimmed) {
      includedSet.add(trimmed);
    }
  }
  return purgeSpoolWhere(store, (convId) => !includedSet.has(convId));
}
