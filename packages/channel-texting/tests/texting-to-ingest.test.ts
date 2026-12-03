import { describe, expect, it } from "vitest";
import {
  INGESTION_SCOPES,
  IngestEventSchema,
  IngestEventsBatchRequestSchema,
  type IngestEvent,
} from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import {
  ChatDbReader,
  TextingToIngestMapper,
  buildIdentifiersForHandle,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  createTextingIngestionClient,
  parseAccountLogin,
  resolveTextingTransport,
  stripApplePartPrefix,
  unixMsToCocoaNanoseconds,
  type ChatDbChatRow,
  type ChatDbHandleRow,
  type ChatDbMessageRow,
} from "../src/index.js";
import {
  buildTypedstreamBuffer,
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

function makeBaseMessageRow(
  overrides: Partial<ChatDbMessageRow> = {},
): ChatDbMessageRow {
  const occurredMs = Date.UTC(2026, 3, 1, 12, 0, 0);
  return {
    rowId: 1,
    guid: "msg-guid-1",
    text: "Hello from iMessage",
    decodedAttributedBody: null,
    resolvedText: "Hello from iMessage",
    handleId: 1,
    service: "iMessage",
    dateCocoa: unixMsToCocoaNanoseconds(occurredMs),
    occurredAtIso: new Date(occurredMs).toISOString(),
    dateEditedCocoa: 0,
    editedAtIso: null,
    dateRetractedCocoa: 0,
    retractedAtIso: null,
    isFromMe: false,
    associatedMessageGuid: null,
    associatedMessageType: 0,
    associatedMessageEmoji: null,
    threadOriginatorGuid: null,
    replyToGuid: null,
    dateReadCocoa: 0,
    dateDeliveredCocoa: 0,
    cacheHasAttachments: false,
    itemType: 0,
    groupActionType: 0,
    destinationCallerId: null,
    account: null,
    chatRowId: 1,
    chatGuid: "iMessage;-;+15557654321",
    chatIdentifier: "+15557654321",
    chatServiceName: "iMessage",
    chatDisplayName: null,
    chatStyle: 45,
    chatGroupId: null,
    chatLastAddressedHandle: "+15550001111",
    chatAccountLogin: "p:+15550001111",
    handleIdentifier: "+15557654321",
    handleService: "iMessage",
    handleUncanonicalizedId: null,
    handleCountry: null,
    attachments: [],
    ...overrides,
  };
}

function assertValidProtocolEvents(events: IngestEvent[]): void {
  expect(events.length).toBeGreaterThan(0);
  for (const ev of events) {
    const res = IngestEventSchema.safeParse(ev);
    expect(res.success, JSON.stringify(res)).toBe(true);
  }
  const batch = IngestEventsBatchRequestSchema.parse({
    schemaVersion: "2.0",
    events,
  });
  expect(batch.schemaVersion).toBe("2.0");
}

describe("TextingToIngestMapper (schemaVersion 2.0)", () => {
  it("resolves per-message transport (iMessage/RCS/SMS) and falls back unknown services to sms with sanitized telemetry", () => {
    const warnings: Array<{ rawService: string | null; fallback: "sms" }> = [];

    expect(resolveTextingTransport("iMessage", "SMS")).toBe("imessage");
    expect(resolveTextingTransport("RCS", "SMS")).toBe("rcs");
    expect(resolveTextingTransport(null, "SMS")).toBe("sms");
    expect(
      resolveTextingTransport("CarrierMMS+15551234567", null, (info) =>
        warnings.push(info),
      ),
    ).toBe("sms");
    expect(warnings).toHaveLength(1);
    expect(warnings[0]?.fallback).toBe("sms");
    expect(warnings[0]?.rawService).not.toContain("15551234567");
  });

  it("normalizes E.164 phones, emails, short codes, alphanumeric senders, and account logins", () => {
    expect(parseAccountLogin("p:+15550001111")).toBe("+15550001111");
    expect(parseAccountLogin("e:self@example.com")).toBe("self@example.com");
    expect(stripApplePartPrefix("p:0/msg-123")).toBe("msg-123");
    expect(stripApplePartPrefix("bp:msg-456")).toBe("msg-456");

    expect(buildIdentifiersForHandle("+1 (555) 765-4321")).toEqual({
      normalizedHandle: "+15557654321",
      identifiers: [{ type: "phone_e164", value: "+15557654321" }],
      isAutomatedGuess: false,
    });
    expect(buildIdentifiersForHandle("Alice@Example.COM")).toEqual({
      normalizedHandle: "alice@example.com",
      identifiers: [{ type: "email", value: "alice@example.com" }],
      isAutomatedGuess: false,
    });
    // 5-digit short code MUST NOT be misclassified as phone_e164
    expect(buildIdentifiersForHandle("32665")).toEqual({
      normalizedHandle: "32665",
      identifiers: [{ type: "provider_user_id", value: "apple_handle:32665" }],
      isAutomatedGuess: true,
    });
    expect(buildIdentifiersForHandle("BANK ALERTS")).toEqual({
      normalizedHandle: "BANK ALERTS",
      identifiers: [
        { type: "provider_user_id", value: "apple_handle:BANK%20ALERTS" },
      ],
      isAutomatedGuess: true,
    });
  });

  it("enforces is_from_me === 1 self-actor resolution and never leaks recipient handle_id as self", () => {
    const t0 = Date.UTC(2026, 3, 1, 12, 0, 0);
    const mapper = new TextingToIngestMapper({
      now: () => t0,
      syncWindow: createLiveSyncWindow(new Date(t0 - 10_000)),
    });

    // In Apple chat.db, 1:1 outbound rows carry the recipient's handle_id (+15557654321)!
    const outboundDirect = makeBaseMessageRow({
      guid: "out-1",
      isFromMe: true,
      handleId: 1,
      handleIdentifier: "+15557654321",
      chatAccountLogin: "p:+15550001111",
    });
    const events1 = mapper.mapMessageRow(outboundDirect);
    assertValidProtocolEvents(events1);
    expect(events1[0]?.kind).toBe("message.created");
    if (events1[0]?.kind === "message.created") {
      expect(events1[0].direction).toBe("outbound");
      expect(events1[0].sender.isSelf).toBe(true);
      expect(events1[0].sender.identifiers).toEqual([
        { type: "phone_e164", value: "+15550001111" },
      ]);
    }

    // Group outbound rows often have handle_id = 0 and fallback to last_addressed_handle
    const outboundGroup = makeBaseMessageRow({
      guid: "out-2",
      isFromMe: true,
      handleId: 0,
      handleIdentifier: null,
      chatGuid: "any;+;chat42",
      chatIdentifier: "chat42",
      chatStyle: 43,
      chatAccountLogin: null,
      chatLastAddressedHandle: "me@example.com",
    });
    const events2 = mapper.mapMessageRow(outboundGroup);
    assertValidProtocolEvents(events2);
    if (events2[0]?.kind === "message.created") {
      expect(events2[0].sender.isSelf).toBe(true);
      expect(events2[0].sender.identifiers).toEqual([
        { type: "email", value: "me@example.com" },
      ]);
    }

    // Empty-prefix ("p:") or empty ("") chatAccountLogin falls back cleanly to chatLastAddressedHandle
    for (const emptyLogin of ["p:", "e:", ""]) {
      const fallbackEvents = mapper.mapMessageRow(
        makeBaseMessageRow({
          guid: `out-empty-login-${emptyLogin || "empty"}`,
          isFromMe: true,
          handleId: 1,
          handleIdentifier: "+15557654321",
          chatAccountLogin: emptyLogin,
          chatLastAddressedHandle: "me@example.com",
        }),
      );
      assertValidProtocolEvents(fallbackEvents);
      if (fallbackEvents[0]?.kind === "message.created") {
        expect(fallbackEvents[0].sender.isSelf).toBe(true);
        expect(fallbackEvents[0].sender.identifiers).toEqual([
          { type: "email", value: "me@example.com" },
        ]);
      }

      const profileFallback = mapper.mapAccountProfile({
        accountLogin: emptyLogin,
        lastAddressedHandle: "+15550002222",
      });
      expect(profileFallback).not.toBeNull();
      expect(profileFallback?.account.identifiers).toEqual([
        { type: "phone_e164", value: "+15550002222" },
      ]);
    }
  });

  it("maps account.profile and identity.observed (address_book vs handle-only fallback)", () => {
    const t0 = Date.UTC(2026, 3, 1, 12, 0, 0);
    const mapper = new TextingToIngestMapper({
      now: () => t0,
      syncWindow: createLiveSyncWindow(new Date(t0 - 10_000)),
    });

    const profile = mapper.mapAccountProfile({
      accountLogin: "p:+15550001111",
      displayName: "Pat Example",
      serviceName: "iMessage",
    });
    expect(profile).not.toBeNull();
    if (profile) {
      assertValidProtocolEvents([profile]);
      expect(profile.account.identifiers).toEqual([
        { type: "phone_e164", value: "+15550001111" },
      ]);
    }

    // Contacts granted -> emit address_book identity.observed & enrich sender displayName
    const contacts = [
      {
        externalId: "cn_contact_1",
        displayName: "Alex Mercer",
        phones: ["+15557654321"],
        emails: ["alex@example.com"],
      },
    ];
    mapper.setAddressBookContacts(contacts);
    const idEvents = mapper.mapAddressBookContacts(contacts);
    assertValidProtocolEvents(idEvents);
    expect(idEvents[0]?.source).toBe("address_book");
    expect(idEvents[0]?.subject.identifiers).toHaveLength(2);

    const inboundWithContact = mapper.mapMessageRow(
      makeBaseMessageRow({ guid: "in-contact-1", isFromMe: false }),
    );
    assertValidProtocolEvents(inboundWithContact);
    if (inboundWithContact[0]?.kind === "message.created") {
      expect(inboundWithContact[0].sender.displayName).toBe("Alex Mercer");
    }

    // Contacts declined -> clear contacts, handle-only fallback without throwing
    mapper.setAddressBookContacts([]);
    const inboundHandleOnly = mapper.mapMessageRow(
      makeBaseMessageRow({ guid: "in-no-contact-1", isFromMe: false }),
    );
    assertValidProtocolEvents(inboundHandleOnly);
    if (inboundHandleOnly[0]?.kind === "message.created") {
      expect(inboundHandleOnly[0].sender.displayName).toBeUndefined();
      expect(inboundHandleOnly[0].sender.identifiers).toEqual([
        { type: "phone_e164", value: "+15557654321" },
      ]);
    }
  });

  it("maps conversation.upserted with unnamed group title synthesis, T04 rosterComplete, and D13/T09 excluded metadata-only", () => {
    const t0 = Date.UTC(2026, 3, 1, 12, 0, 0);
    const mapper = new TextingToIngestMapper({
      now: () => t0,
      selfAccount: { accountLogin: "p:+15550001111" },
      contacts: [
        {
          externalId: "c1",
          displayName: "Alex",
          phones: ["+15551112222"],
        },
        {
          externalId: "c2",
          displayName: "Sam",
          emails: ["sam@example.com"],
        },
      ],
      policy: {
        excludedConversationIds: ["any;+;chat_excluded"],
      },
    });

    const unnamedGroup: ChatDbChatRow = {
      rowId: 10,
      guid: "any;+;chat_unnamed",
      chatIdentifier: "chat_unnamed",
      serviceName: "iMessage",
      displayName: null,
      style: 43,
      groupId: "g1",
      lastAddressedHandle: "+15550001111",
      accountLogin: "p:+15550001111",
    };
    const participants: ChatDbHandleRow[] = [
      { rowId: 1, id: "+15550001111", service: "iMessage", uncanonicalizedId: null, country: null },
      { rowId: 2, id: "+15551112222", service: "iMessage", uncanonicalizedId: null, country: null },
      { rowId: 3, id: "sam@example.com", service: "iMessage", uncanonicalizedId: null, country: null },
    ];

    const convEvent = mapper.mapConversation({
      chat: unnamedGroup,
      participants,
      participantsComplete: true,
    });
    assertValidProtocolEvents([convEvent]);
    expect(convEvent.conversation.type).toBe("group");
    expect(convEvent.conversation.title).toBe("Alex, Sam");
    expect(convEvent.rosterComplete).toBe(true);
    expect(convEvent.excluded).toBe(false);
    expect(convEvent.members).toHaveLength(3);

    // Excluded chat MUST omit members, membersAdded, membersRemoved and NEVER set rosterComplete: true
    const excludedGroup: ChatDbChatRow = {
      ...unnamedGroup,
      rowId: 11,
      guid: "any;+;chat_excluded",
      chatIdentifier: "chat_excluded",
      displayName: "Private Group",
    };
    const exclEvent = mapper.mapConversation({
      chat: excludedGroup,
      participants,
      participantsComplete: true,
    });
    assertValidProtocolEvents([exclEvent]);
    expect(exclEvent.excluded).toBe(true);
    expect(exclEvent.conversation.title).toBe("Private Group");
    expect(exclEvent.members).toBeUndefined();
    expect(exclEvent.membersAdded).toBeUndefined();
    expect(exclEvent.membersRemoved).toBeUndefined();
    expect(exclEvent.rosterComplete).toBeUndefined();

    // Excluded chat messages are completely dropped
    expect(
      mapper.mapMessageRow(
        makeBaseMessageRow({ chatGuid: "any;+;chat_excluded" }),
      ),
    ).toEqual([]);
  });

  it("handles U+FFFC, attachment placeholders (no mediaRef), replyToSourceEventId, edits, retractions (precedence), and tapbacks", () => {
    const t0 = Date.UTC(2026, 3, 1, 12, 0, 0);
    const mapper = new TextingToIngestMapper({
      now: () => t0 + 60_000,
      syncWindow: createLiveSyncWindow(new Date(t0 - 10_000)),
    });

    // 1. \uFFFC stripped with text kept + replyToSourceEventId p:0/ prefix stripped + attachment placeholder
    const withAttachment = makeBaseMessageRow({
      guid: "msg-att-1",
      text: "Check photo \uFFFC",
      threadOriginatorGuid: "p:0/parent-guid-9",
      attachments: [
        {
          messageRowId: 1,
          rowId: 5,
          guid: "att-5",
          filename: "~/Library/Messages/Attachments/pic.heic",
          mimeType: "image/heif",
          uti: "public.heic",
          transferName: "pic.heic",
          totalBytes: 2048,
          isSticker: false,
        },
      ],
    });
    const attEvents = mapper.mapMessageRow(withAttachment);
    assertValidProtocolEvents(attEvents);
    if (attEvents[0]?.kind === "message.created") {
      expect(attEvents[0].message.text).toBe("Check photo");
      expect(attEvents[0].message.replyToSourceEventId).toBe("parent-guid-9");
      expect(attEvents[0].message.attachments).toEqual([
        {
          kind: "image",
          uploaded: false,
          mimeType: "image/heic",
          fileName: "pic.heic",
          sizeBytes: 2048,
        },
      ]);
    }

    // 2. Empty \uFFFC without attachments skipped cleanly
    expect(
      mapper.mapMessageRow(
        makeBaseMessageRow({
          guid: "msg-empty-fffc",
          text: " \uFFFC ",
          resolvedText: " \uFFFC ",
          attachments: [],
        }),
      ),
    ).toEqual([]);

    // 3. Edited message (date_edited != 0)
    const editTime = t0 + 30_000;
    const edited = mapper.mapMessageRow(
      makeBaseMessageRow({
        guid: "msg-edit-1",
        text: "Updated dinner time to 7pm",
        dateEditedCocoa: unixMsToCocoaNanoseconds(editTime),
      }),
    );
    assertValidProtocolEvents(edited);
    expect(edited[0]?.kind).toBe("message.edited");
    if (edited[0]?.kind === "message.edited") {
      expect(edited[0].targetSourceEventId).toBe("msg-edit-1");
      expect(edited[0].revision).toBe(new Date(editTime).toISOString());
      expect(edited[0].message.text).toBe("Updated dinner time to 7pm");
    }

    // 4. Retracted precedes edited (edited-then-unsent -> message.deleted)
    const retractTime = t0 + 45_000;
    const retracted = mapper.mapMessageRow(
      makeBaseMessageRow({
        guid: "msg-retract-1",
        text: "Secret edited text",
        dateEditedCocoa: unixMsToCocoaNanoseconds(editTime),
        dateRetractedCocoa: unixMsToCocoaNanoseconds(retractTime),
      }),
    );
    assertValidProtocolEvents(retracted);
    expect(retracted[0]?.kind).toBe("message.deleted");
    if (retracted[0]?.kind === "message.deleted") {
      expect(retracted[0].deletionScope).toBe("retracted");
      expect(retracted[0].targetSourceEventId).toBe("msg-retract-1");
    }

    // 5. Tapbacks (2000..2006 / 3000..3006) + prefix stripping + empty 2006 guard
    const tapAdd = mapper.mapMessageRow(
      makeBaseMessageRow({
        guid: "tap-1",
        text: null,
        associatedMessageType: 2001,
        associatedMessageGuid: "p:0/msg-target-1",
      }),
    );
    assertValidProtocolEvents(tapAdd);
    if (tapAdd[0]?.kind === "reaction.set") {
      expect(tapAdd[0].emoji).toBe("👍");
      expect(tapAdd[0].action).toBe("add");
      expect(tapAdd[0].targetSourceEventId).toBe("msg-target-1");
    }

    const customAdd = mapper.mapMessageRow(
      makeBaseMessageRow({
        guid: "tap-2006",
        text: null,
        associatedMessageType: 2006,
        associatedMessageEmoji: "🚀",
        associatedMessageGuid: "bp:msg-target-2",
        isFromMe: true,
      }),
    );
    assertValidProtocolEvents(customAdd);
    if (customAdd[0]?.kind === "reaction.set") {
      expect(customAdd[0].emoji).toBe("🚀");
      expect(customAdd[0].action).toBe("add");
      expect(customAdd[0].targetSourceEventId).toBe("msg-target-2");
      expect(customAdd[0].actor.isSelf).toBe(true);
    }

    const tapRemove = mapper.mapMessageRow(
      makeBaseMessageRow({
        guid: "tap-3006",
        text: null,
        associatedMessageType: 3006,
        associatedMessageEmoji: "",
        associatedMessageGuid: "p:1/msg-target-2",
      }),
    );
    assertValidProtocolEvents(tapRemove);
    if (tapRemove[0]?.kind === "reaction.set") {
      expect(tapRemove[0].emoji).toBe("");
      expect(tapRemove[0].action).toBe("remove");
    }

    // 2006 add with empty emoji is skipped safely (and never falls through to message.created)
    expect(
      mapper.mapMessageRow(
        makeBaseMessageRow({
          guid: "tap-2006-empty",
          text: 'Reacted to "Hi"',
          resolvedText: 'Reacted to "Hi"',
          associatedMessageType: 2006,
          associatedMessageEmoji: "",
          associatedMessageGuid: "p:0/msg-target-2",
        }),
      ),
    ).toEqual([]);
  });

  it("enforces D12 live-only default, 24h-7d backfill history wrappers, and T08 >6h late-arrival coercion", () => {
    const nowMs = Date.UTC(2026, 3, 10, 12, 0, 0);
    expect(() => createBackfillSyncWindow(0)).toThrow();
    expect(() => createBackfillSyncWindow(8)).toThrow();

    // Live-only drops pre-connection messages
    const liveMapper = new TextingToIngestMapper({
      now: () => nowMs,
      syncWindow: createLiveSyncWindow(new Date(nowMs - 60_000)),
    });
    expect(
      liveMapper.mapMessageRow(
        makeBaseMessageRow({
          guid: "old-before-connect",
          dateCocoa: unixMsToCocoaNanoseconds(nowMs - 3_600_000),
        }),
      ),
    ).toEqual([]);

    // T08 >6h late arrival coercion (when syncFrom allows it, or in backfill window)
    const backfillMapper = new TextingToIngestMapper({
      now: () => nowMs,
      syncWindow: createBackfillSyncWindow(3, { now: new Date(nowMs) }),
    });
    const histBatch = backfillMapper.mapHistoryBatch({
      rows: [
        makeBaseMessageRow({
          guid: "hist-1",
          service: "RCS",
          dateCocoa: unixMsToCocoaNanoseconds(nowMs - 2 * 86_400_000),
        }),
      ],
    });
    assertValidProtocolEvents(histBatch);
    expect(histBatch.map((e) => e.kind)).toEqual([
      "history.started",
      "message.created",
      "history.completed",
    ]);
    if (histBatch[1]?.kind === "message.created") {
      expect(histBatch[1].mode).toBe("backfill");
      expect(histBatch[1].message.transport).toBe("rcs");
    }
    if (histBatch[2]?.kind === "history.completed") {
      expect(histBatch[2].syncWindow.eventsEmitted).toBe(1);
    }
  });

  it("integrates synthetic chat.db -> ChatDbReader -> TextingToIngestMapper -> InMemoryIngestionMockServer end-to-end", async () => {
    const tmp = createTempChatDbPath("mnevie-txt-e2e-");
    const db = createSyntheticChatDb(tmp.dbPath, "sequoia_15");
    const baseMs = Date.UTC(2026, 4, 1, 10, 0, 0);
    let reader: ChatDbReader | undefined;

    try {
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(
        "+15557654321",
        "iMessage",
      );
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, account_login, last_addressed_handle) VALUES (?, ?, ?, ?, ?, ?)",
      ).run(
        "iMessage;-;+15557654321",
        45,
        "+15557654321",
        "iMessage",
        "p:+15550001111",
        "+15550001111",
      );
      db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)").run(1, 1);

      const blob = buildTypedstreamBuffer("See you at 5pm");
      db.prepare(
        "INSERT INTO message (guid, text, attributedBody, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run("e2e-msg-1", null, blob, 1, "iMessage", unixMsToCocoaNanoseconds(baseMs), 0);
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 1);

      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, associated_message_guid, associated_message_type, associated_message_emoji) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
      ).run(
        "e2e-tap-1",
        null,
        0,
        "iMessage",
        unixMsToCocoaNanoseconds(baseMs + 5_000),
        1,
        "p:0/e2e-msg-1",
        2006,
        "🔥",
      );
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 2);

      reader = ChatDbReader.open({ dbPath: tmp.dbPath });
      const chats = reader.listChats();
      const participants = reader.getParticipantsForChatIds(chats.map((c) => c.rowId));
      const rows = reader.readMessagesAfterRowId({ afterRowId: 0 });

      const mapper = new TextingToIngestMapper({
        now: () => baseMs + 10_000,
        syncWindow: createLiveSyncWindow(new Date(baseMs - 10_000)),
        selfAccount: { accountLogin: "p:+15550001111" },
      });

      const events: IngestEvent[] = [];
      const profile = mapper.mapAccountProfile({
        accountLogin: chats[0]?.accountLogin,
        serviceName: chats[0]?.serviceName,
      });
      if (profile) events.push(profile);
      for (const chat of chats) {
        events.push(
          mapper.mapConversation({
            chat,
            participants: participants.get(chat.rowId) ?? [],
            participantsComplete: true,
          }),
        );
      }
      for (const row of rows) {
        events.push(...mapper.mapMessageRow(row));
      }

      assertValidProtocolEvents(events);

      const server = new InMemoryIngestionMockServer();
      server.seedInstallation({
        installationId: "inst_txt_e2e_001",
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: "0.1.0",
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      const testBearer = ["test", "txt", "e2e", "001"].join("_");
      server.seedToken({
        token: testBearer,
        installationId: "inst_txt_e2e_001",
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const client = createTextingIngestionClient({
        baseUrl: "https://ingest.mnevie.test/v1",
        clientVersion: "0.1.0",
        getAccessToken: () => testBearer,
        fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      });

      const response = await client.ingestEvents(events);
      expect(response.receipts).toHaveLength(events.length);
      expect(response.receipts.every((r) => r.status === "accepted")).toBe(true);
    } finally {
      reader?.close();
      db.close();
      tmp.cleanup();
    }
  });

  it("emits message.deleted and message.edited in live mode for pre-connectedAt rows mutated after connectedAt via readMutatedMessagesInWindow", () => {
    const tmp = createTempChatDbPath("mnevie-live-resync-mutated-");
    const db = createSyntheticChatDb(tmp.dbPath, "sequoia_15");
    const t0 = Date.UTC(2026, 4, 10, 12, 0, 0);
    const createdPreConnectMs = t0 - 2 * 86_400_000;
    const mutatedPostConnectMs = t0 + 60_000;
    const mutatedPreConnectMs = t0 - 60_000;
    let reader: ChatDbReader | undefined;

    try {
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(
        "+15557654321",
        "iMessage",
      );
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, account_login, last_addressed_handle) VALUES (?, ?, ?, ?, ?, ?)",
      ).run(
        "iMessage;-;+15557654321",
        45,
        "+15557654321",
        "iMessage",
        "p:+15550001111",
        "+15550001111",
      );

      // ROWID 1: created at t0 - 2d, retracted in-place at t0 + 60s
      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, date_retracted, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run(
        "backfilled-retracted-1",
        null,
        1,
        "iMessage",
        unixMsToCocoaNanoseconds(createdPreConnectMs),
        unixMsToCocoaNanoseconds(mutatedPostConnectMs),
        0,
      );
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 1);

      // ROWID 2: created at t0 - 2d, edited in-place at t0 + 60s
      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, date_edited, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run(
        "backfilled-edited-2",
        "Edited backfilled message",
        1,
        "iMessage",
        unixMsToCocoaNanoseconds(createdPreConnectMs),
        unixMsToCocoaNanoseconds(mutatedPostConnectMs),
        0,
      );
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 2);

      // ROWID 3: created at t0 - 2d, edited BEFORE connectedAt (must remain dropped in live mode)
      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, date_edited, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run(
        "backfilled-stale-edit-3",
        "Stale pre-connect edit",
        1,
        "iMessage",
        unixMsToCocoaNanoseconds(createdPreConnectMs),
        unixMsToCocoaNanoseconds(mutatedPreConnectMs),
        0,
      );
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 3);

      // ROWID 4: created at t0 - 2d, tapback (must remain dropped in live mode)
      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, is_from_me, associated_message_guid, associated_message_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
      ).run(
        "backfilled-tapback-4",
        null,
        1,
        "iMessage",
        unixMsToCocoaNanoseconds(createdPreConnectMs),
        0,
        "p:0/backfilled-edited-2",
        2000,
      );
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 4);

      reader = ChatDbReader.open({ dbPath: tmp.dbPath });
      const mutatedRows = reader.readMutatedMessagesInWindow({
        maxRowId: 4,
        minDateCocoaRaw: unixMsToCocoaNanoseconds(t0 - 7 * 86_400_000),
        tailRowLookback: 10,
      });

      const liveMapper = new TextingToIngestMapper({
        now: () => t0 + 120_000,
        syncWindow: createLiveSyncWindow(new Date(t0)),
      });

      const emitted = mutatedRows.flatMap((row) => liveMapper.mapMessageRow(row));
      assertValidProtocolEvents(emitted);
      expect(emitted).toHaveLength(2);

      const deleted = emitted.find((e) => e.kind === "message.deleted");
      expect(deleted).toBeDefined();
      if (deleted?.kind === "message.deleted") {
        expect(deleted.targetSourceEventId).toBe("backfilled-retracted-1");
        expect(deleted.deletionScope).toBe("retracted");
        expect(deleted.deletedAt).toBe(new Date(mutatedPostConnectMs).toISOString());
      }

      const edited = emitted.find((e) => e.kind === "message.edited");
      expect(edited).toBeDefined();
      if (edited?.kind === "message.edited") {
        expect(edited.targetSourceEventId).toBe("backfilled-edited-2");
        expect(edited.editedAt).toBe(new Date(mutatedPostConnectMs).toISOString());
        expect(edited.message.text).toBe("Edited backfilled message");
      }
    } finally {
      reader?.close();
      db.close();
      tmp.cleanup();
    }
  });

  it("falls back to attributedBody when message.text is empty or U+FFFC-only in reader + mapper", () => {
    const tmp = createTempChatDbPath("mnevie-mapper-text-fallback-");
    const db = createSyntheticChatDb(tmp.dbPath, "sequoia_15");
    const t0 = Date.UTC(2026, 4, 11, 10, 0, 0);
    let reader: ChatDbReader | undefined;

    try {
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(
        "+15557654321",
        "iMessage",
      );
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, account_login, last_addressed_handle) VALUES (?, ?, ?, ?, ?, ?)",
      ).run(
        "iMessage;-;+15557654321",
        45,
        "+15557654321",
        "iMessage",
        "p:+15550001111",
        "+15550001111",
      );

      const blob = buildTypedstreamBuffer("Hello Mnevie");
      db.prepare(
        "INSERT INTO message (guid, text, attributedBody, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run("msg-empty-body-1", "", blob, 1, "iMessage", unixMsToCocoaNanoseconds(t0 + 1_000), 0);
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 1);

      db.prepare(
        "INSERT INTO message (guid, text, attributedBody, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run("msg-fffc-body-2", "\uFFFC", blob, 1, "iMessage", unixMsToCocoaNanoseconds(t0 + 2_000), 0);
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id) VALUES (?, ?)").run(1, 2);

      reader = ChatDbReader.open({ dbPath: tmp.dbPath });
      const rows = reader.readMessagesAfterRowId({ afterRowId: 0 });
      expect(rows).toHaveLength(2);
      expect(rows[0]?.resolvedText).toBe("Hello Mnevie");
      expect(rows[1]?.resolvedText).toBe("Hello Mnevie");

      const mapper = new TextingToIngestMapper({
        now: () => t0 + 10_000,
        syncWindow: createLiveSyncWindow(new Date(t0)),
      });
      const events = rows.flatMap((row) => mapper.mapMessageRow(row));
      assertValidProtocolEvents(events);
      expect(events).toHaveLength(2);
      for (const ev of events) {
        expect(ev.kind).toBe("message.created");
        if (ev.kind === "message.created") {
          expect(ev.message.text).toBe("Hello Mnevie");
        }
      }

      // Direct mapper check: empty/U+FFFC row.text never shadows decodedAttributedBody or resolvedText
      const directFallbackEvents = [
        ...mapper.mapMessageRow(
          makeBaseMessageRow({
            guid: "direct-empty-1",
            dateCocoa: unixMsToCocoaNanoseconds(t0 + 3_000),
            text: "",
            decodedAttributedBody: "Hello Mnevie",
            resolvedText: null,
          }),
        ),
        ...mapper.mapMessageRow(
          makeBaseMessageRow({
            guid: "direct-fffc-2",
            dateCocoa: unixMsToCocoaNanoseconds(t0 + 4_000),
            text: "\uFFFC",
            decodedAttributedBody: null,
            resolvedText: "Hello Mnevie",
          }),
        ),
      ];
      assertValidProtocolEvents(directFallbackEvents);
      expect(directFallbackEvents).toHaveLength(2);
      for (const ev of directFallbackEvents) {
        if (ev.kind === "message.created") {
          expect(ev.message.text).toBe("Hello Mnevie");
        }
      }
    } finally {
      reader?.close();
      db.close();
      tmp.cleanup();
    }
  });

  it("appends sourceEventNonce without truncating digest/nonce and keeps <= 512 chars on long externalId", () => {
    const t0 = Date.UTC(2026, 4, 12, 10, 0, 0);
    const mapper = new TextingToIngestMapper({
      now: () => t0,
      syncWindow: createLiveSyncWindow(new Date(t0 - 10_000)),
    });

    const baseProfile = mapper.mapAccountProfile({
      accountLogin: "p:+15550001111",
      serviceName: "iMessage",
    });
    const noncedProfile = mapper.mapAccountProfile({
      accountLogin: "p:+15550001111",
      serviceName: "iMessage",
      sourceEventNonce: "t1",
    });
    expect(baseProfile).not.toBeNull();
    expect(noncedProfile).not.toBeNull();
    expect(noncedProfile!.sourceEventId).toBe(`${baseProfile!.sourceEventId}:t1`);

    const contacts = [
      {
        externalId: `cn_${"x".repeat(508)}`,
        displayName: "Alex Rivera",
        phones: ["+15557654321"],
      },
    ];
    const baseContacts = mapper.mapAddressBookContacts(contacts);
    const noncedContacts = mapper.mapAddressBookContacts(contacts, {
      sourceEventNonce: "t2",
    });
    expect(baseContacts[0]!.sourceEventId.length).toBeLessThanOrEqual(512);
    expect(noncedContacts[0]!.sourceEventId.length).toBeLessThanOrEqual(512);
    expect(noncedContacts[0]!.sourceEventId.endsWith(":t2")).toBe(true);
    expect(noncedContacts[0]!.sourceEventId).toBe(
      `${baseContacts[0]!.sourceEventId}:t2`,
    );

    const longGuid = `iMessage;+;${"g".repeat(501)}`;
    const longChat: ChatDbChatRow = {
      rowId: 77,
      guid: longGuid,
      chatIdentifier: longGuid,
      serviceName: "iMessage",
      displayName: "Long Group",
      style: 43,
      groupId: "g77",
      lastAddressedHandle: "+15550001111",
      accountLogin: "p:+15550001111",
    };
    const baseConv = mapper.mapConversation({
      chat: longChat,
      participants: [
        { rowId: 1, id: "+15557654321", service: "iMessage", uncanonicalizedId: null, country: null },
      ],
      participantsComplete: true,
    });
    const noncedConv = mapper.mapConversation({
      chat: longChat,
      participants: [
        { rowId: 1, id: "+15557654321", service: "iMessage", uncanonicalizedId: null, country: null },
      ],
      participantsComplete: true,
      sourceEventNonce: "t3",
    });
    assertValidProtocolEvents([baseProfile!, noncedProfile!, ...noncedContacts, baseConv, noncedConv]);
    expect(baseConv.sourceEventId.length).toBeLessThanOrEqual(512);
    expect(noncedConv.sourceEventId.length).toBeLessThanOrEqual(512);
    expect(noncedConv.sourceEventId.startsWith("txt_conv:")).toBe(true);
    expect(noncedConv.sourceEventId.endsWith(":t3")).toBe(true);
    expect(noncedConv.sourceEventId).toBe(`${baseConv.sourceEventId}:t3`);
  });
});
