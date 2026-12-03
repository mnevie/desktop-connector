import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { TextingPrefsStore } from "../src/store/texting-prefs.js";
import { TextingSpoolStore } from "../src/store/texting-spool-store.js";

describe("TextingPrefsStore & TextingSpoolStore", () => {
  it("persists contacts onboarding, sync settings, filter policy (attachments OFF default), and chat catalog", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-prefs-"));
    try {
      const secretStore = createInMemorySecretStore();
      const store = await EncryptedConnectorStore.open({
        dbPath: path.join(dir, "connector.db"),
        secretStore,
      });
      const prefs = new TextingPrefsStore({ store });

      expect(prefs.getContactsOnboarding()).toEqual({
        skipped: false,
        lastStatus: "not_determined",
        promptedAtIso: null,
      });
      prefs.setContactsOnboarding({
        skipped: true,
        lastStatus: "skipped",
        promptedAtIso: "2026-12-01T10:00:00.000Z",
      });
      expect(prefs.getContactsOnboarding().skipped).toBe(true);

      expect(prefs.getSyncSettings()).toEqual({
        mode: "live",
        backfillDays: 7,
        localCapturePaused: false,
      });
      prefs.setSyncSettings({ mode: "backfill", backfillDays: 3, localCapturePaused: true });
      expect(prefs.getSyncSettings()).toEqual({
        mode: "backfill",
        backfillDays: 3,
        localCapturePaused: true,
      });
      expect(() => prefs.setSyncSettings({ backfillDays: 10 })).toThrow(/backfillDays/);

      // Attachments default OFF; excluding removes attachmentsEnabled & includedIds.
      prefs.setChatAttachmentsEnabled("iMessage;-;+15550001001", true);
      expect(prefs.getLocalFilterPolicy().attachmentsEnabledIds).toEqual([
        "iMessage;-;+15550001001",
      ]);
      prefs.setChatExcluded("iMessage;-;+15550001001", true);
      expect(prefs.getLocalFilterPolicy().excludedIds).toEqual(["iMessage;-;+15550001001"]);
      expect(prefs.getLocalFilterPolicy().attachmentsEnabledIds).toEqual([]);

      prefs.upsertChatCatalogEntries([
        {
          externalId: "iMessage;-;+15550001001",
          type: "direct",
          title: "Alice",
          lastActivityIso: "2026-12-01T11:00:00.000Z",
        },
        {
          externalId: "iMessage;+;chat_group_1",
          type: "group",
          title: "Weekend Plans",
          lastActivityIso: "2026-12-01T12:00:00.000Z",
        },
      ]);
      const catalog = prefs.listChatCatalog();
      expect(catalog.map((c) => c.externalId)).toEqual([
        "iMessage;+;chat_group_1",
        "iMessage;-;+15550001001",
      ]);

      // Bounded pendingJoinRowIds (max 512) & tailMutationKeys (max 256, prioritizing mutated rows).
      const manyRowIds = Array.from({ length: 600 }, (_, i) => i + 1);
      const savedPending = prefs.setPendingJoinRowIds(manyRowIds);
      expect(savedPending).toHaveLength(512);
      expect(savedPending[0]).toBe(89);
      expect(savedPending[511]).toBe(600);
      expect(prefs.getPendingJoinRowIds()).toEqual(savedPending);

      const mutEntries = new Map<number, string>();
      mutEntries.set(5, "786000000:0");
      for (let i = 100; i < 400; i += 1) {
        mutEntries.set(i, "0:0");
      }
      const savedMut = prefs.setTailMutationKeys(mutEntries);
      expect(savedMut).toHaveLength(256);
      expect(savedMut.some(([id, k]) => id === 5 && k === "786000000:0")).toBe(true);
      expect(prefs.getTailMutationKeys()).toEqual(savedMut);

      // Legacy emitted_metadata_cache without transitionCounter defaults cleanly to 0, and persists updates.
      expect(prefs.getEmittedMetadataCache()).toEqual({
        transitionCounter: 0,
        profileSourceEventIds: [],
        conversationSourceEventIds: [],
      });
      prefs.setEmittedMetadataCache({
        transitionCounter: 7,
        profileSourceEventIds: ["txt_acct:imessage:self:abc"],
        conversationSourceEventIds: new Map([["iMessage;-;+15550001001", "txt_conv:id:def"]]),
      });
      expect(prefs.getEmittedMetadataCache()).toEqual({
        transitionCounter: 7,
        profileSourceEventIds: ["txt_acct:imessage:self:abc"],
        conversationSourceEventIds: [["iMessage;-;+15550001001", "txt_conv:id:def"]],
      });

      store.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("atomically deletes excluded message/reaction events and scrubs conversation.upserted to T09 metadata-only", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-spool-"));
    try {
      const secretStore = createInMemorySecretStore();
      const store = await EncryptedConnectorStore.open({
        dbPath: path.join(dir, "connector.db"),
        secretStore,
      });
      const spool = await TextingSpoolStore.open({ store, secretStore });

      const convExcl = {
        sourceEventId: "evt_conv_excl",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T10:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "iMessage;+;chat_secret",
          type: "group",
          title: "Secret Group",
        },
        excluded: false,
        rosterComplete: true,
        members: [
          {
            externalId: "+15550001002",
            identifiers: [{ type: "phone_e164", value: "+15550001002" }],
          },
        ],
      };
      const msgExcl = {
        sourceEventId: "evt_msg_excl",
        kind: "message.created",
        occurredAt: "2026-12-01T10:01:00.000Z",
        mode: "live",
        conversation: { externalId: "iMessage;+;chat_secret", type: "group" },
        direction: "inbound",
        sender: { externalId: "+15550001002", identifiers: [] },
        message: { transport: "imessage", contentType: "text", text: "private body" },
      };
      const msgKeep = {
        sourceEventId: "evt_msg_keep",
        kind: "message.created",
        occurredAt: "2026-12-01T10:02:00.000Z",
        mode: "live",
        conversation: { externalId: "iMessage;-;+15550001003", type: "direct" },
        direction: "inbound",
        sender: { externalId: "+15550001003", identifiers: [] },
        message: { transport: "imessage", contentType: "text", text: "keep body" },
      };

      store.enqueueSpoolEventBounded({
        sourceEventId: convExcl.sourceEventId,
        kind: convExcl.kind,
        payloadJson: JSON.stringify(convExcl),
      });
      store.enqueueSpoolEventBounded({
        sourceEventId: msgExcl.sourceEventId,
        kind: msgExcl.kind,
        payloadJson: JSON.stringify(msgExcl),
      });
      store.enqueueSpoolEventBounded({
        sourceEventId: msgKeep.sourceEventId,
        kind: msgKeep.kind,
        payloadJson: JSON.stringify(msgKeep),
      });

      const res = spool.purgeExcludedConversationFromSpool("iMessage;+;chat_secret");
      expect(res).toEqual({ deletedEvents: 1, scrubbedConversations: 1 });

      const remaining = store.peekHeadSpoolEvents(10);
      expect(remaining).toHaveLength(2);
      const scrubbed = JSON.parse(remaining[0]!.payloadJson) as Record<string, unknown>;
      expect(scrubbed).toEqual({
        sourceEventId: "evt_conv_excl",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T10:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "iMessage;+;chat_secret",
          type: "group",
          title: "Secret Group",
        },
        excluded: true,
      });
      expect(remaining[1]!.sourceEventId).toBe("evt_msg_keep");

      // Opt-in purge removes non-included conversation events.
      const optInRes = spool.purgeNonIncludedConversationsFromSpool([
        "iMessage;+;chat_secret",
      ]);
      expect(optInRes).toEqual({ deletedEvents: 1, scrubbedConversations: 0 });
      expect(store.peekHeadSpoolEvents(10)).toHaveLength(1);

      spool.close();
      store.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
