import {
  AccountProfileEventSchema,
  ConversationUpsertedEventSchema,
  MessageCreatedEventSchema,
  MessageDeletedEventSchema,
  MessageEditedEventSchema,
  ReactionSetEventSchema,
} from "@mnevie/ingestion-protocol";
import { describe, expect, it } from "vitest";
import {
  GoogleMessagesToIngestMapper,
  classifyGoogleMessagesTransport,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  normalizeGoogleMessagesConversationId,
  normalizeGoogleMessagesMessageId,
} from "../src/index.js";

describe("GoogleMessagesToIngestMapper", () => {
  const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");

  it("deterministically classifies sms vs rcs and normalizes canonical IDs", () => {
    expect(classifyGoogleMessagesTransport({ isRcs: true })).toBe("rcs");
    expect(classifyGoogleMessagesTransport({ protocol: "RCS" })).toBe("rcs");
    expect(classifyGoogleMessagesTransport({ rcsCapabilities: true })).toBe("rcs");
    expect(classifyGoogleMessagesTransport({ protocol: "sms" })).toBe("sms");
    expect(classifyGoogleMessagesTransport({ protocol: "mms" })).toBe("sms");
    expect(classifyGoogleMessagesTransport({})).toBe("sms");

    expect(normalizeGoogleMessagesConversationId("thread-123")).toBe("gmsg:thread-123");
    expect(normalizeGoogleMessagesConversationId("gmsg:thread-123")).toBe("gmsg:thread-123");
    expect(normalizeGoogleMessagesMessageId("msg-456")).toBe("gmsg_msg:msg-456");
    expect(normalizeGoogleMessagesMessageId("gmsg_msg:msg-456")).toBe("gmsg_msg:msg-456");
  });

  it("maps 1:1 and group SMS/MMS/RCS conversations, messages, edits, deletions, reactions, and media descriptors", () => {
    const mapper = new GoogleMessagesToIngestMapper({
      now: () => fixedNow,
      syncWindow: createLiveSyncWindow(new Date(fixedNow - 60_000)),
    });

    const acctEvents = mapper.mapAccountProfile(
      {
        pairKey: "pk",
        sessionToken: "tok",
        deviceId: "dev-1",
        mobileId: "mob-1",
        pairedAtIso: "2026-12-01T14:00:00.000Z",
        accountPhoneE164: "+15550001000",
        accountDisplayName: "Pat",
      },
      new Date(fixedNow),
    );
    expect(acctEvents).toHaveLength(1);
    AccountProfileEventSchema.parse(acctEvents[0]);

    const convEvents = mapper.mapConversations([
      {
        threadId: "t-direct",
        title: "Alex",
        isGroup: false,
        protocol: "sms",
        participants: [{ id: "p1", phoneE164: "+15550002222", displayName: "Alex" }],
        lastMessageAtMs: fixedNow,
      },
      {
        threadId: "t-group",
        title: "Weekend Crew",
        isGroup: true,
        isRcs: true,
        participants: [
          { id: "p1", phoneE164: "+15550002222", displayName: "Alex" },
          { id: "p2", phoneE164: "+15550003333", displayName: "Sam" },
        ],
        lastMessageAtMs: fixedNow,
      },
    ]);
    expect(convEvents).toHaveLength(2);
    for (const ev of convEvents) {
      ConversationUpsertedEventSchema.parse(ev);
    }
    expect(convEvents[0]?.conversation.externalId).toBe("gmsg:t-direct");
    expect(convEvents[0]?.conversation.type).toBe("direct");
    expect(convEvents[1]?.conversation.externalId).toBe("gmsg:t-group");
    expect(convEvents[1]?.conversation.type).toBe("group");

    const { events, descriptors } = mapper.mapMessages([
      {
        messageId: "m-sms-1",
        threadId: "t-direct",
        senderId: "p1",
        senderPhoneE164: "+15550002222",
        senderDisplayName: "Alex",
        isFromSelf: false,
        text: "Running 5 mins late",
        timestampMs: fixedNow,
        protocol: "sms",
      },
      {
        messageId: "m-rcs-mms",
        threadId: "t-group",
        isFromSelf: true,
        text: "Here is the photo",
        timestampMs: fixedNow,
        isRcs: true,
        replyToMessageId: "m-sms-1",
        attachments: [
          {
            mediaId: "att-1",
            mimeType: "image/jpeg",
            fileName: "photo.jpg",
            sizeBytes: 2048,
          },
        ],
      },
    ]);

    expect(events).toHaveLength(2);
    const smsEvt = MessageCreatedEventSchema.parse(events[0]);
    expect(smsEvt.message.transport).toBe("sms");
    expect(smsEvt.sourceEventId).toBe("gmsg_msg:m-sms-1");
    expect(smsEvt.direction).toBe("inbound");

    const rcsEvt = MessageCreatedEventSchema.parse(events[1]);
    expect(rcsEvt.message.transport).toBe("rcs");
    expect(rcsEvt.direction).toBe("outbound");
    expect(rcsEvt.message.replyToSourceEventId).toBe("gmsg_msg:m-sms-1");
    expect(rcsEvt.message.attachments).toEqual([
      {
        kind: "image",
        uploaded: false,
        mimeType: "image/jpeg",
        fileName: "photo.jpg",
        sizeBytes: 2048,
      },
    ]);
    expect(descriptors).toHaveLength(1);
    expect(descriptors[0]?.mediaDescriptor.mediaId).toBe("att-1");

    const editRes = mapper.mapMessageEdit({
      messageId: "m-rcs-mms",
      threadId: "t-group",
      text: "Updated photo caption",
      editedAtMs: fixedNow + 5_000,
      isRcs: true,
    });
    expect(editRes.events).toHaveLength(1);
    const editEvt = MessageEditedEventSchema.parse(editRes.events[0]);
    expect(editEvt.targetSourceEventId).toBe("gmsg_msg:m-rcs-mms");
    expect(editEvt.message.transport).toBe("rcs");

    const delEvents = mapper.mapMessageDelete({
      messageId: "m-sms-1",
      threadId: "t-direct",
      deletedAtMs: fixedNow + 10_000,
      protocol: "sms",
    });
    expect(delEvents).toHaveLength(1);
    const delEvt = MessageDeletedEventSchema.parse(delEvents[0]);
    expect(delEvt.transport).toBe("sms");

    const rxEvt = ReactionSetEventSchema.parse(
      mapper.mapReaction(
        {
          targetMessageId: "m-rcs-mms",
          actorId: "p1",
          actorPhoneE164: "+15550002222",
          emoji: "👍",
          reactedAtMs: fixedNow + 12_000,
        },
        "t-group",
      ),
    );
    expect(rxEvt.targetSourceEventId).toBe("gmsg_msg:m-rcs-mms");
    expect(rxEvt.transport).toBe("rcs");
  });

  it("enforces local chat exclusions and opt_in filter mode + backfill sync window", () => {
    const mapper = new GoogleMessagesToIngestMapper({
      now: () => fixedNow,
      syncWindow: createBackfillSyncWindow(3, { now: new Date(fixedNow) }),
      policy: {
        filterMode: "opt_in",
        includedConversationIds: ["t-allowed"],
        excludedConversationIds: ["t-excluded"],
      },
    });

    const convs = mapper.mapConversations([
      { threadId: "t-excluded", title: "Private Thread", isGroup: false },
      { threadId: "t-unlisted", title: "Unlisted Thread", isGroup: false },
      { threadId: "t-allowed", title: "Allowed Thread", isGroup: false },
    ]);
    expect(convs[0]?.excluded).toBe(true);
    expect(convs[1]?.excluded).toBe(true);
    expect(convs[2]?.excluded).toBe(false);

    const { events } = mapper.mapMessages(
      [
        {
          messageId: "m-excl",
          threadId: "t-excluded",
          isFromSelf: false,
          text: "Secret message",
          timestampMs: fixedNow - 60_000,
        },
        {
          messageId: "m-unlisted",
          threadId: "t-unlisted",
          isFromSelf: false,
          text: "Not opted in",
          timestampMs: fixedNow - 60_000,
        },
        {
          messageId: "m-too-old",
          threadId: "t-allowed",
          isFromSelf: false,
          text: "Older than 3 days",
          timestampMs: fixedNow - 5 * 86_400 * 1000,
        },
        {
          messageId: "m-ok",
          threadId: "t-allowed",
          isFromSelf: false,
          text: "Inside 3-day backfill",
          timestampMs: fixedNow - 86_400 * 1000,
        },
      ],
      { fromHistorySync: true },
    );

    expect(events).toHaveLength(1);
    expect(events[0]?.sourceEventId).toBe("gmsg_msg:m-ok");
    expect(events[0]?.mode).toBe("backfill");
  });

  it("scrubs excluded conversation metadata, enforces opt_in precedence, syncWindow boundaries, and sms/rcs reaction inheritance", () => {
    expect(() => createBackfillSyncWindow(0)).toThrow();
    expect(() => createBackfillSyncWindow(8)).toThrow();
    expect(() => createBackfillSyncWindow(Number.NaN)).toThrow();

    const syncFromIso = new Date(fixedNow - 2 * 86_400 * 1000).toISOString();
    const mapper = new GoogleMessagesToIngestMapper({
      now: () => fixedNow,
      syncWindow: createLiveSyncWindow(new Date(fixedNow - 60_000)),
      policy: {
        filterMode: "opt_in",
        includedConversationIds: ["t-sms", "t-both"],
        excludedConversationIds: ["t-both"],
        attachmentsEnabledConversationIds: ["t-both", "t-unlisted", "t-sms"],
        syncFrom: syncFromIso,
        lateArrivalThresholdSec: 300,
      },
    });

    // excludedConversationIds overrides includedConversationIds even in opt_in mode.
    expect(mapper.isConversationExcluded("t-both")).toBe(true);
    expect(mapper.isConversationExcluded("t-unlisted")).toBe(true);
    expect(mapper.isConversationExcluded("t-sms")).toBe(false);
    expect(mapper.isConversationAttachmentsEnabled("t-both")).toBe(false);
    expect(mapper.isConversationAttachmentsEnabled("t-unlisted")).toBe(false);
    expect(mapper.isConversationAttachmentsEnabled("t-sms")).toBe(true);

    // Excluded conversation omits participants/members and rosterComplete.
    const convs = mapper.mapConversations([
      {
        threadId: "t-both",
        title: "Excluded Group",
        isGroup: true,
        protocol: "rcs",
        participants: [{ id: "p1", phoneE164: "+15550001111", displayName: "Secret Member" }],
      },
      {
        threadId: "t-sms",
        title: "SMS Thread",
        isGroup: false,
        protocol: "mms",
      },
    ]);
    expect(convs[0]).toMatchObject({
      kind: "conversation.upserted",
      excluded: true,
      conversation: { externalId: "gmsg:t-both", type: "group", title: "Excluded Group" },
    });
    expect("members" in convs[0]!).toBe(false);
    expect("rosterComplete" in convs[0]!).toBe(false);

    // Edits and deletions on excluded threads produce zero events/descriptors.
    expect(
      mapper.mapMessageEdit({
        messageId: "m-excl",
        threadId: "t-both",
        text: "Secret edit",
        editedAtMs: fixedNow,
      }).events,
    ).toEqual([]);
    expect(
      mapper.mapMessageDelete({
        messageId: "m-excl",
        threadId: "t-both",
        deletedAtMs: fixedNow,
      }),
    ).toEqual([]);

    // Reaction on SMS thread inherits "sms" transport; unknown thread defaults to "rcs".
    const smsReaction = ReactionSetEventSchema.parse(
      mapper.mapReaction(
        {
          targetMessageId: "m-1",
          actorId: "p1",
          emoji: "",
          action: "remove",
          reactedAtMs: fixedNow,
        },
        "t-sms",
      ),
    );
    expect(smsReaction.transport).toBe("sms");
    expect(smsReaction.action).toBe("remove");

    const defaultReaction = ReactionSetEventSchema.parse(
      mapper.mapReaction(
        {
          targetMessageId: "m-2",
          actorId: "p2",
          emoji: "❤️",
          reactedAtMs: fixedNow,
        },
        "t-unknown",
      ),
    );
    expect(defaultReaction.transport).toBe("rcs");

    // Live sync window drops fromHistorySync messages older than connectedAt, and policy.syncFrom
    // drops even non-history messages older than syncFrom.
    const { events: syncFiltered } = mapper.mapMessages(
      [
        {
          messageId: "m-hist-old",
          threadId: "t-sms",
          isFromSelf: false,
          text: "Before connectedAt",
          timestampMs: fixedNow - 120_000,
        },
        {
          messageId: "m-before-syncfrom",
          threadId: "t-sms",
          isFromSelf: false,
          text: "Before syncFrom",
          timestampMs: fixedNow - 3 * 86_400 * 1000,
        },
        {
          messageId: "m-late-live",
          threadId: "t-sms",
          isFromSelf: false,
          text: "Late non-history message after syncFrom",
          timestampMs: fixedNow - 600_000,
        },
      ],
      { fromHistorySync: false },
    );
    // m-hist-old (120s < 300s threshold) is "live", while m-late-live (600s > 300s) is tagged "backfill".
    expect(syncFiltered.map((e) => e.sourceEventId)).toEqual([
      "gmsg_msg:m-hist-old",
      "gmsg_msg:m-late-live",
    ]);
    expect(syncFiltered.map((e) => e.mode)).toEqual(["live", "backfill"]);

    const { events: histFiltered } = mapper.mapMessages(
      [
        {
          messageId: "m-hist-old",
          threadId: "t-sms",
          isFromSelf: false,
          text: "Before connectedAt",
          timestampMs: fixedNow - 120_000,
        },
        {
          messageId: "m-hist-ok",
          threadId: "t-sms",
          isFromSelf: false,
          text: "After connectedAt",
          timestampMs: fixedNow - 10_000,
        },
      ],
      { fromHistorySync: true },
    );
    expect(histFiltered.map((e) => e.sourceEventId)).toEqual(["gmsg_msg:m-hist-ok"]);
    expect(histFiltered[0]?.mode).toBe("live");
  });

  it("preserves group conversation type, bounds sourceEventId <= 512 and emoji <= 32, and aligns inline delete sourceEventId scope (Bugs 1, 6, 7)", () => {
    const mapper = new GoogleMessagesToIngestMapper({
      now: () => fixedNow,
      syncWindow: createLiveSyncWindow(new Date(fixedNow - 60_000)),
    });

    // Bug 1: group type cached from mapConversations and preserved on messages/edits/deletes/reactions.
    const convEvts = mapper.mapConversations([
      { threadId: "t-grp", title: "Group Chat", isGroup: true, isRcs: true },
    ]);
    expect(convEvts[0]?.conversation.type).toBe("group");

    const { events: msgEvts } = mapper.mapMessages([
      {
        messageId: "m-grp-1",
        threadId: "t-grp",
        senderPhoneE164: "+15550002222",
        isFromSelf: false,
        text: "Hello group",
        timestampMs: fixedNow,
        isRcs: true,
        editedAtMs: fixedNow + 1_000,
      },
      {
        messageId: "m-grp-del-self",
        threadId: "t-grp",
        isFromSelf: true,
        timestampMs: fixedNow + 2_000,
        deletedAtMs: fixedNow + 2_000,
        deletedForEveryone: false,
        isRcs: true,
      },
    ]);
    const createdGrp = MessageCreatedEventSchema.parse(msgEvts[0]);
    const editedGrp = MessageEditedEventSchema.parse(msgEvts[1]);
    const deletedGrp = MessageDeletedEventSchema.parse(msgEvts[2]);
    expect(createdGrp.conversation.type).toBe("group");
    expect(editedGrp.conversation.type).toBe("group");
    // Bug 7.1: inline delete for_self uses :for_self suffix matching mapMessageDelete.
    expect(deletedGrp.conversation.type).toBe("group");
    expect(deletedGrp.sourceEventId).toBe("gmsg_del:gmsg_msg:m-grp-del-self:for_self");

    const editEvts = mapper.mapMessageEdit({
      messageId: "m-grp-1",
      threadId: "t-grp",
      text: "Edited group msg",
      editedAtMs: fixedNow + 3_000,
      isRcs: true,
    }).events;
    expect(editEvts[0]?.conversation.type).toBe("group");

    const delEvts = mapper.mapMessageDelete({
      messageId: "m-grp-1",
      threadId: "t-grp",
      deletedAtMs: fixedNow + 4_000,
      deletionScope: "for_self",
      isRcs: true,
    });
    expect(delEvts[0]?.conversation.type).toBe("group");
    expect(delEvts[0]?.sourceEventId).toBe("gmsg_del:gmsg_msg:m-grp-1:for_self");

    const rxEvt = mapper.mapReaction(
      {
        targetMessageId: "m-grp-1",
        actorId: "p1",
        emoji: "👍",
        reactedAtMs: fixedNow + 5_000,
      },
      "t-grp",
    );
    expect(rxEvt.conversation.type).toBe("group");

    // Bug 6: long threadId + title, long messageId, and >32 code-unit emoji still pass Zod schemas.
    const longConv = mapper.mapConversations([
      {
        threadId: "t-" + "a".repeat(450),
        title: "Title-" + "b".repeat(200),
        isGroup: false,
      },
    ]);
    expect(longConv[0]!.sourceEventId.length).toBeLessThanOrEqual(512);
    ConversationUpsertedEventSchema.parse(longConv[0]);

    const longEdit = mapper.mapMessageEdit({
      messageId: "m-" + "c".repeat(500),
      threadId: "t-grp",
      text: "x",
      editedAtMs: fixedNow + 6_000,
      isRcs: true,
    });
    expect(longEdit.events[0]!.sourceEventId.length).toBeLessThanOrEqual(512);
    MessageEditedEventSchema.parse(longEdit.events[0]);

    const longEmojiRx = mapper.mapReaction(
      {
        targetMessageId: "m-grp-1",
        actorId: "p1",
        emoji: "😀".repeat(20), // 40 UTF-16 code units
        reactedAtMs: fixedNow + 7_000,
      },
      "t-grp",
    );
    expect(longEmojiRx.emoji.length).toBeLessThanOrEqual(32);
    expect(longEmojiRx.emoji.length).toBe(32);
    expect(longEmojiRx.sourceEventId.length).toBeLessThanOrEqual(512);
    ReactionSetEventSchema.parse(longEmojiRx);
  });
});
