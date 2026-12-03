import { describe, expect, it, vi } from "vitest";
import {
  MacOsContactsAdapter,
  normalizeContactPhone,
  type ContactsCommandRunner,
} from "../src/contacts/contacts-adapter.js";
import {
  TextingToIngestMapper,
  createLiveSyncWindow,
} from "../src/mapper/texting-to-ingest.js";
import {
  unixMsToCocoaNanoseconds,
  type ChatDbChatRow,
  type ChatDbMessageRow,
} from "../src/reader/chat-db-reader.js";

describe("MacOsContactsAdapter & handle-only fallback", () => {
  it("normalizes phone numbers to E.164 compatible with TextingToIngestMapper", () => {
    expect(normalizeContactPhone("(555) 234-5678")).toBe("+15552345678");
    expect(normalizeContactPhone("1-555-234-5678")).toBe("+15552345678");
    expect(normalizeContactPhone("tel:+1 555 234 5679")).toBe("+15552345679");
    expect(normalizeContactPhone("0015552345680")).toBe("+15552345680");
    expect(normalizeContactPhone("+1 000 555 0958")).toBe("+10005550958");
    expect(normalizeContactPhone("123")).toBeNull();
    expect(normalizeContactPhone("not-a-number")).toBeNull();
  });

  it("loads and normalizes contacts when authorized and enriches TextingToIngestMapper", async () => {
    const runner = vi.fn<ContactsCommandRunner>(async (_bin, args) => {
      if (args[0] === "--status") {
        return { stdout: JSON.stringify({ status: "authorized" }), stderr: "" };
      }
      if (args[0] === "--fetch") {
        return {
          stdout: JSON.stringify({
            status: "authorized",
            contacts: [
              {
                externalId: "cnt-1",
                displayName: "Alex Rivera",
                phones: ["(555) 234-5678"],
                emails: ["Alex.Rivera@example.com"],
              },
              {
                externalId: "cnt-2",
                displayName: "Sam Chen",
                phones: ["+1 555 987 6543"],
                emails: [],
              },
            ],
          }),
          stderr: "",
        };
      }
      throw new Error(`Unexpected flag: ${args.join(",")}`);
    });

    const adapter = new MacOsContactsAdapter({
      helperPath: "mock://contacts-helper",
      platformKind: "macos",
      runHelper: runner,
    });

    const loaded = await adapter.loadContacts();
    expect(loaded.status).toBe("authorized");
    expect(loaded.contacts).toHaveLength(2);
    expect(loaded.contacts[0]).toEqual({
      externalId: "cnt-1",
      displayName: "Alex Rivera",
      phones: ["+15552345678"],
      emails: ["alex.rivera@example.com"],
    });

    const now = new Date("2026-12-01T12:00:00.000Z");
    const mapper = new TextingToIngestMapper({
      now: () => now.getTime(),
      syncWindow: createLiveSyncWindow(new Date("2026-12-01T10:00:00.000Z")),
    });
    mapper.setAddressBookContacts(loaded.contacts);

    const idEvents = mapper.mapAddressBookContacts(loaded.contacts);
    expect(idEvents).toHaveLength(2);
    expect(idEvents[0]?.source).toBe("address_book");
    expect(idEvents[0]?.subject.displayName).toBe("Alex Rivera");

    const groupChat: ChatDbChatRow = {
      rowId: 10,
      guid: "iMessage;+;chat_unnamed_1",
      chatIdentifier: "chat_unnamed_1",
      serviceName: "iMessage",
      displayName: null,
      style: 43,
      groupId: "grp1",
      lastAddressedHandle: "+15550000001",
      accountLogin: "p:+15550000001",
    };
    const convEvent = mapper.mapConversation({
      chat: groupChat,
      participants: [
        { rowId: 1, id: "+15552345678", service: "iMessage", uncanonicalizedId: null, country: "us" },
        { rowId: 2, id: "+15559876543", service: "iMessage", uncanonicalizedId: null, country: "us" },
      ],
      participantsComplete: true,
    });
    expect(convEvent.conversation.title).toBe("Alex Rivera, Sam Chen");
  });

  it.each(["denied", "restricted", "not_determined"] as const)(
    "operates in handle-only mode without invoking --fetch when permission is %s",
    async (status) => {
      const runner = vi.fn<ContactsCommandRunner>(async (_bin, args) => {
        if (args[0] === "--status" || args[0] === "--request") {
          return { stdout: JSON.stringify({ status }), stderr: "" };
        }
        throw new Error(`--fetch must not be called when ${status}`);
      });

      const adapter = new MacOsContactsAdapter({
        helperPath: "mock://contacts-helper",
        platformKind: "macos",
        runHelper: runner,
      });

      expect(await adapter.getAuthorizationStatus()).toBe(status);
      const loaded = await adapter.loadContacts();
      expect(loaded).toEqual({ status, contacts: [] });
      expect(runner).toHaveBeenCalledTimes(2);
      expect(runner.mock.calls.every((call) => call[1][0] === "--status")).toBe(true);

      const mapper = new TextingToIngestMapper({
        now: () => Date.parse("2026-12-01T12:00:00.000Z"),
        syncWindow: createLiveSyncWindow(new Date("2026-12-01T10:00:00.000Z")),
      });
      mapper.setAddressBookContacts(loaded.contacts);
      expect(mapper.mapAddressBookContacts(loaded.contacts)).toEqual([]);

      const row: ChatDbMessageRow = {
        rowId: 1,
        guid: "msg-handle-only-1",
        text: "Hello without contacts",
        decodedAttributedBody: null,
        resolvedText: "Hello without contacts",
        handleId: 1,
        service: "iMessage",
        dateCocoa: unixMsToCocoaNanoseconds(Date.parse("2026-12-01T12:00:00.000Z")),
        occurredAtIso: "2026-12-01T12:00:00.000Z",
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
        chatGuid: "iMessage;-;+15552345678",
        chatIdentifier: "+15552345678",
        chatServiceName: "iMessage",
        chatDisplayName: null,
        chatStyle: 45,
        chatGroupId: null,
        chatLastAddressedHandle: "+15550000001",
        chatAccountLogin: "p:+15550000001",
        handleIdentifier: "+15552345678",
        handleService: "iMessage",
        handleUncanonicalizedId: null,
        handleCountry: "us",
        attachments: [],
      };
      const events = mapper.mapMessageRow(row);
      expect(events).toHaveLength(1);
      expect(events[0]?.kind).toBe("message.created");
      if (events[0]?.kind === "message.created") {
        expect(events[0].sender.displayName).toBeUndefined();
        expect(events[0].sender.identifiers[0]).toEqual({
          type: "phone_e164",
          value: "+15552345678",
        });
      }
    },
  );

  it("falls back cleanly to unavailable on non-macOS, missing binary, timeout, and malformed JSON", async () => {
    const nonMac = new MacOsContactsAdapter({
      helperPath: "mock://contacts-helper",
      platformKind: "windows",
      runHelper: vi.fn(),
    });
    expect(await nonMac.getAuthorizationStatus()).toBe("unavailable");
    expect(await nonMac.loadContacts()).toEqual({ status: "unavailable", contacts: [] });

    const missingBin = new MacOsContactsAdapter({
      helperPath: "/nonexistent/path/mnevie-contacts-helper",
      platformKind: "macos",
    });
    expect(await missingBin.getAuthorizationStatus()).toBe("unavailable");
    expect(await missingBin.loadContacts()).toEqual({ status: "unavailable", contacts: [] });

    const timedOut = new MacOsContactsAdapter({
      helperPath: "mock://contacts-helper",
      platformKind: "macos",
      runHelper: async () => {
        throw new Error("Command timed out");
      },
    });
    expect(await timedOut.requestAccess()).toBe("unavailable");
    expect(await timedOut.loadContacts()).toEqual({ status: "unavailable", contacts: [] });

    const malformedJson = new MacOsContactsAdapter({
      helperPath: "mock://contacts-helper",
      platformKind: "macos",
      runHelper: async () => ({ stdout: "{not-valid-json", stderr: "" }),
    });
    expect(await malformedJson.getAuthorizationStatus()).toBe("unavailable");

    const invalidSchema = new MacOsContactsAdapter({
      helperPath: "mock://contacts-helper",
      platformKind: "macos",
      runHelper: async () => ({
        stdout: JSON.stringify({ status: "authorized", unexpectedField: true }),
        stderr: "",
      }),
    });
    expect(await invalidSchema.loadContacts()).toEqual({ status: "unavailable", contacts: [] });
  });
});
