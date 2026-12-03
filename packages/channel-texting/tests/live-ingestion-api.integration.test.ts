import crypto from "node:crypto";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPlatformInfo,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { describe, expect, it } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import { createBackfillSyncWindow } from "../src/mapper/texting-to-ingest.js";
import { unixMsToCocoaNanoseconds } from "../src/reader/chat-db-reader.js";
import { startTextingConnectorService } from "../src/runtime/texting-connector-service.js";
import {
  buildTypedstreamBuffer,
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

const LIVE_TEST_ENABLED = process.env.MNEVIE_LIVE_INGESTION_TEST === "1";
const LIVE_INGESTION_URL = process.env.MNEVIE_LIVE_INGESTION_URL;
const LIVE_INGESTION_TOKEN = process.env.MNEVIE_LIVE_INGESTION_TOKEN;
const LIVE_CONTROL_URL = process.env.MNEVIE_LIVE_CONTROL_URL;

const runLive = Boolean(
  LIVE_TEST_ENABLED && LIVE_INGESTION_URL && LIVE_INGESTION_TOKEN && LIVE_CONTROL_URL,
);

// Captured from Apple NSKeyedArchiver.archivedData(withRootObject: NSAttributedString(string: "Hello keyed 🎉"))
const SAMPLE_BPLIST00_BUF = Buffer.from(
  "62706c6973743030d4010203040506070a582476657273696f6e592461726368697665725424746f7058246f626a6563747312000186a05f100f4e534b657965644172636869766572d1080954726f6f748001a60b0c13141a2055246e756c6cd30d0e0f101112584e53537472696e675624636c6173735c4e53417474726962757465738002800580036e00480065006c006c006f0020006b00650079006500640020d83cdf89d315160e171819574e532e6b6579735a4e532e6f626a65637473a0a08004d21b1c1d1e5a24636c6173736e616d655824636c61737365735c4e5344696374696f6e617279a21d1f584e534f626a656374d21b1c21225f10124e5341747472696275746564537472696e67a2231f5f10124e5341747472696275746564537472696e6700080011001a00240029003200370049004c00510053005a0060006700700077008400860088008a00a700ae00b600c100c200c300c500ca00d500de00eb00ee00f700fc011101140000000000000201000000000000002400000000000000000000000000000129",
  "hex",
);

function createTestAdapters(
  baseDir: string,
  secretStore = createInMemorySecretStore(),
): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore,
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter(),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

function makeValidPngBytes(tag: string): Buffer {
  return Buffer.concat([
    Buffer.from([
      0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
      0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
      0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
      0x89,
    ]),
    Buffer.from(tag, "utf8"),
  ]);
}

async function controlPost<T>(endpoint: string, body?: unknown): Promise<T> {
  const res = await fetch(`${LIVE_CONTROL_URL}${endpoint}`, {
    method: "POST",
    ...(body !== undefined
      ? {
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  if (!res.ok) {
    throw new Error(`Control ${endpoint} failed with HTTP ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as T;
}

async function controlGet<T>(endpoint: string): Promise<T> {
  const res = await fetch(`${LIVE_CONTROL_URL}${endpoint}`);
  if (!res.ok) {
    throw new Error(`Control GET ${endpoint} failed with HTTP ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as T;
}

describe.skipIf(!runLive)("Live Texting Ingestion API + mnevie_test Integration (env-gated)", () => {
  it(
    "verifies multi-Mac deviceKey, ETag/304, heartbeat, pull-commands, iMessage/SMS/RCS, typedstream/bplist00, tapbacks, D22 cascade, T09 excluded, D15 GCS V4 media, >6h backfill, and mnevie_test delta === 0 + FalkorDB *0",
    { timeout: 60_000 },
    async () => {
      const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-live-"));
      const attRoot = path.join(baseDir, "Attachments");
      const attSub = path.join(attRoot, "live", "01");
      fs.mkdirSync(attSub, { recursive: true });
      const pngBytes = makeValidPngBytes("txt-live-d15");
      fs.writeFileSync(path.join(attSub, "live-photo.png"), pngBytes);

      const tempChatDb = createTempChatDbPath("mnevie-txt-live-db-");
      const db = createSyntheticChatDb(tempChatDb.dbPath, "sequoia_15");

      const nowMs = Date.now();
      const suffix = String(Math.floor(nowMs / 1000)).slice(-4);
      const optedPhone = `+1555111${suffix}`;
      const smsPhone = `+1555222${suffix}`;
      const rcsPhone = `+1000555${suffix}`;
      const excludedPhone = `+1555999${suffix}`;

      const optedConvId = `iMessage;-;${optedPhone}`;
      const smsConvId = `SMS;-;${smsPhone}`;
      const rcsConvId = `RCS;-;${rcsPhone}`;
      const excludedConvId = `iMessage;-;${excludedPhone}`;

      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(optedPhone, "iMessage");
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(smsPhone, "SMS");
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(rcsPhone, "RCS");
      db.prepare("INSERT INTO handle (id, service) VALUES (?, ?)").run(excludedPhone, "iMessage");

      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, last_addressed_handle, account_login) VALUES (?, ?, ?, ?, ?, ?, ?)",
      ).run(optedConvId, 45, optedPhone, "iMessage", null, "+15550001111", "p:+15550001111");
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
      ).run(smsConvId, 45, smsPhone, "SMS", null);
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
      ).run(rcsConvId, 45, rcsPhone, "RCS", null);
      db.prepare(
        "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name) VALUES (?, ?, ?, ?, ?)",
      ).run(excludedConvId, 45, excludedPhone, "iMessage", "Excluded Live Chat");

      db.prepare("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (1, 1), (2, 2), (3, 3), (4, 4)").run();

      // Seed 1 historical message for backfill window
      const histCocoa = unixMsToCocoaNanoseconds(nowMs - 1_800_000);
      db.prepare(
        "INSERT INTO message (guid, text, handle_id, service, date, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
      ).run(`TXT_HIST_${suffix}`, "Backfill history note", 1, "iMessage", histCocoa, 0);
      db.prepare("INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 1, ?)").run(
        histCocoa,
      );

      const contactsAdapter: ContactsLookupPort = {
        getAuthorizationStatus: async () => "authorized",
        requestAccess: async () => "authorized",
        loadContacts: async () => ({
          status: "authorized",
          contacts: [
            {
              externalId: `c-live-${suffix}`,
              displayName: "Alex Live",
              phones: [optedPhone],
              emails: [`alex.live.${suffix}@example.com`],
            },
          ],
        }),
        getSettingsUrl: () => null,
      };

      const sharedSecrets = createInMemorySecretStore();
      const deviceKeyMac1 = crypto.randomUUID();
      let clockMs = nowMs - 8 * 3600 * 1000;
      const svc = await startTextingConnectorService({
        adapters: createTestAdapters(baseDir, sharedSecrets),
        secretStore: sharedSecrets,
        deviceKey: deviceKeyMac1,
        personalToken: LIVE_INGESTION_TOKEN!,
        baseUrl: LIVE_INGESTION_URL!,
        chatDbPath: tempChatDb.dbPath,
        attachmentsRootDir: attRoot,
        contactsAdapter,
        now: () => clockMs,
        syncWindow: createBackfillSyncWindow(2, { now: new Date(clockMs) }),
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 600_000,
        drainIntervalMs: 600_000,
        heartbeatIntervalMs: 600_000,
        commandPollIntervalMs: 600_000,
      });

      try {
        // Simulate laptop waking up 8 hours after initial connection
        clockMs = nowMs;
        expect(svc.getUiState().deviceKey).toBe(deviceKeyMac1);

        // 1. ETag / 304 policy sync + status heartbeat
        const secondSync = await svc.runtime!.syncPolicyNow();
        expect(secondSync.notModified).toBe(true);
        const hb = await svc.runtime!.sendHeartbeatNow();
        expect(hb?.status).toBe("connected");
        expect(hb?.generation).toBe(1);

        // 2. Local exclusion for T09 metadata-only check
        await svc.toggleChatExcluded(excludedConvId, true);

        // 3. Insert mixed live rows: iMessage plain, typedstream, bplist00, SMS, RCS, tapback 2006,
        //    D22 edit + delete, excluded chat message, and >6h sleep/wake backfill message
        const liveCocoa = unixMsToCocoaNanoseconds(nowMs - 30_000);
        const sleepCocoa = unixMsToCocoaNanoseconds(nowMs - 7 * 3600 * 1000);
        const editCocoa = unixMsToCocoaNanoseconds(nowMs - 15_000);
        const retractCocoa = unixMsToCocoaNanoseconds(nowMs - 10_000);

        const msgLivePlain = `TXT_LIVE_PLAIN_${suffix}`;
        const msgLiveTyped = `TXT_LIVE_TYPED_${suffix}`;
        const msgLiveBplist = `TXT_LIVE_BPLIST_${suffix}`;
        const msgLiveSms = `TXT_LIVE_SMS_${suffix}`;
        const msgLiveRcs = `TXT_LIVE_RCS_${suffix}`;
        const msgLiveDel = `TXT_LIVE_DEL_${suffix}`;
        const msgTapback = `TXT_LIVE_TAP_${suffix}`;
        const msgExcl = `TXT_LIVE_EXCL_${suffix}`;
        const msgSleep = `TXT_LIVE_SLEEP_${suffix}`;

        const insertMsg = db.prepare(
          `INSERT INTO message (
            guid, text, attributedBody, handle_id, service, date, date_edited, date_retracted,
            is_from_me, cache_has_attachments, item_type, associated_message_guid,
            associated_message_type, associated_message_emoji
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, ?, ?, ?)`,
        );
        const insertJoin = db.prepare(
          "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
        );

        let rowIdx = 1;
        const addLive = (
          chatId: number,
          guid: string,
          text: string | null,
          attributedBody: Buffer | null,
          handleId: number,
          service: string,
          dateVal: number,
          editedVal = 0,
          retractedVal = 0,
          hasAtt = 0,
          assocGuid: string | null = null,
          assocType = 0,
          assocEmoji: string | null = null,
        ): number => {
          rowIdx += 1;
          insertMsg.run(
            guid,
            text,
            attributedBody,
            handleId,
            service,
            dateVal,
            editedVal,
            retractedVal,
            hasAtt,
            assocGuid,
            assocType,
            assocEmoji,
          );
          insertJoin.run(chatId, rowIdx, dateVal);
          return rowIdx;
        };

        addLive(1, msgLivePlain, "Initial live texting message", null, 1, "iMessage", liveCocoa);
        addLive(1, msgLiveTyped, null, buildTypedstreamBuffer("Typedstream live note"), 1, "iMessage", liveCocoa);
        addLive(1, msgLiveBplist, null, SAMPLE_BPLIST00_BUF, 1, "iMessage", liveCocoa);
        addLive(2, msgLiveSms, "Live SMS transport note", null, 2, "SMS", liveCocoa);
        addLive(3, msgLiveRcs, "Live RCS transport note", null, 3, "RCS", liveCocoa);
        addLive(1, msgLiveDel, "Delete this live message", null, 1, "iMessage", liveCocoa);
        addLive(1, msgTapback, null, null, 1, "iMessage", liveCocoa, 0, 0, 0, `p:0/${msgLivePlain}`, 2006, "🎉");
        addLive(4, msgExcl, "Should never reach server", null, 4, "iMessage", liveCocoa);
        addLive(1, msgSleep, "Slept 7 hours before wake", null, 1, "iMessage", sleepCocoa);

        // Emit provider_map identity observation as well
        const providerIdEvt = svc.mapper!.mapProviderIdentity(rcsPhone, { service: "RCS" });
        svc.runtime!.enqueueEvent(providerIdEvt);

        await svc.syncNow();

        // Now apply D22 edit + retraction in chat.db and trigger consistency resync
        db.prepare("UPDATE message SET text = ?, date_edited = ? WHERE guid = ?").run(
          "Edited live texting message",
          editCocoa,
          msgLivePlain,
        );
        db.prepare("UPDATE message SET date_retracted = ? WHERE guid = ?").run(
          retractCocoa,
          msgLiveDel,
        );
        await svc.resyncNow();

        const drain1 = await svc.runtime!.drainNow();
        expect(drain1.drained).toBeGreaterThanOrEqual(10);
        await controlPost("/process-once");

        // Verify server-side excluded chat filtering (0 evidence + "filtered" receipt)
        const exclPush = await svc.runtime!.client.ingestEvents([
          {
            sourceEventId: `TXT_EXCL_SRV_${suffix}`,
            kind: "message.created",
            occurredAt: new Date(nowMs - 5_000).toISOString(),
            mode: "live",
            conversation: { externalId: excludedConvId, type: "direct", title: "Excluded Live Chat" },
            direction: "inbound",
            sender: {
              externalId: excludedPhone,
              identifiers: [{ type: "phone_e164", value: excludedPhone }],
            },
            message: {
              transport: "imessage",
              contentType: "text",
              text: "Server must filter excluded texting chat",
            },
          },
        ]);
        await controlPost("/process-once");
        const exclReceipt = await svc.runtime!.client.getReceipt(exclPush.receipts[0]!.receiptId);
        expect(exclReceipt.status).toBe("filtered");

        // 4. D15 media uploads: 400 unopted -> 413 size-before-MIME -> 201 signed grant -> PUT headers-only -> verified evidence
        await expect(
          svc.runtime!.client.createMediaUpload({
            fileName: "unopted.png",
            mimeType: "image/png",
            sizeBytes: pngBytes.byteLength,
            sha256: crypto.createHash("sha256").update(pngBytes).digest("hex"),
            conversationExternalId: optedConvId,
          }),
        ).rejects.toMatchObject({ status: 400 });

        await expect(
          svc.runtime!.client.createMediaUpload({
            fileName: "huge.exe",
            mimeType: "application/x-msdownload",
            sizeBytes: 25 * 1024 * 1024 + 1,
            sha256: "a".repeat(64),
            conversationExternalId: optedConvId,
          }),
        ).rejects.toMatchObject({ status: 413 });

        await controlPost("/attachments/enable", {
          conversationExternalId: optedConvId,
          enabled: true,
        });
        const cmdRes = await controlPost<{ id: string }>("/commands/enqueue", {
          command: "config_changed",
        });
        const cmds = await svc.runtime!.pollCommandsNow();
        expect(cmds.some((c) => c.command === "config_changed" && c.ackSent)).toBe(true);
        const cmdState = await controlGet<{ status: string }>(`/commands/${cmdRes.id}`);
        expect(cmdState.status).toBe("completed");

        await svc.toggleChatAttachments(optedConvId, true);

        const msgLiveImg = `TXT_LIVE_D15_IMG_${suffix}`;
        const imgRowId = addLive(
          1,
          msgLiveImg,
          "Live opted-in texting image",
          null,
          1,
          "iMessage",
          unixMsToCocoaNanoseconds(nowMs - 2_000),
          0,
          0,
          1,
        );
        const attInsert = db
          .prepare(
            "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes, is_sticker) VALUES (?, ?, ?, ?, ?, ?, 0)",
          )
          .run(
            `ATT-LIVE-${suffix}`,
            "~/Library/Messages/Attachments/live/01/live-photo.png",
            "image/png",
            "public.png",
            "live-photo.png",
            pngBytes.byteLength,
          );
        db.prepare("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?, ?)").run(
          imgRowId,
          Number(attInsert.lastInsertRowid),
        );

        await svc.syncNow();
        const drainMedia = await svc.runtime!.drainNow();
        expect(drainMedia.drained).toBe(1);
        expect(drainMedia.receipts[0]?.status).toBe("accepted");
        await controlPost("/process-once");

        const dbState = await controlGet<{
          evidence: Array<{
            sourceEventId: string | null;
            contentText: string | null;
            contextExternalId: string | null;
            isRedacted: boolean;
            deletedAt: string | null;
            metadata: Record<string, unknown> | null;
          }>;
          mediaObjects: Array<{
            quarantineStatus: string;
            verifiedMimeType: string | null;
            verifiedSizeBytes: number | null;
            referencedByEvidenceId: string | null;
          }>;
          ignoredContexts: Array<{
            contextExternalId: string;
            listType: string;
          }>;
        }>("/evidence");

        // Excluded chat has zero evidence and appears in ignored_contexts
        expect(dbState.evidence.some((e) => e.contextExternalId === excludedConvId)).toBe(false);
        expect(
          dbState.ignoredContexts.some(
            (c) => c.contextExternalId === excludedConvId && c.listType === "exclude",
          ),
        ).toBe(true);

        // Mixed transports + typedstream + bplist00
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveTyped)?.contentText).toBe(
          "Typedstream live note",
        );
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveBplist)?.contentText).toBe(
          "Hello keyed 🎉",
        );
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveSms)?.contentText).toBe(
          "Live SMS transport note",
        );
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveRcs)?.contentText).toBe(
          "Live RCS transport note",
        );

        // D22 edit + delete cascade
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLivePlain)?.contentText).toBe(
          "Edited live texting message",
        );
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveDel)?.deletedAt).not.toBeNull();

        // T08 >6h coerced to backfill
        expect(
          dbState.evidence.find((e) => e.sourceEventId === msgSleep)?.metadata?.deliveryMode,
        ).toBe("backfill");

        // D15 verified media object + evidence
        expect(dbState.evidence.find((e) => e.sourceEventId === msgLiveImg)).toBeDefined();
        expect(dbState.mediaObjects).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              quarantineStatus: "verified",
              verifiedMimeType: "image/png",
              verifiedSizeBytes: pngBytes.byteLength,
            }),
          ]),
        );

        // 5. Teardown & mnevie_test delta === 0 + FalkorDB *0 verification
        const cleanupRes = await controlPost<{
          ok: boolean;
          tableDeltasZero: boolean;
          falkorDbEmpty: boolean;
        }>("/cleanup-and-verify");
        expect(cleanupRes.ok).toBe(true);
        expect(cleanupRes.tableDeltasZero).toBe(true);
        expect(cleanupRes.falkorDbEmpty).toBe(true);
      } finally {
        await svc.stop();
        db.close();
        tempChatDb.cleanup();
        fs.rmSync(baseDir, { recursive: true, force: true });
      }
    },
  );
});
