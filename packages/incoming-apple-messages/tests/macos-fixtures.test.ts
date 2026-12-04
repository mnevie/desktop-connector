import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import Database from "better-sqlite3-multiple-ciphers";
import type { NormalizedIncomingEvent } from "@mnevie/connector-core";
import { createTestPluginContext } from "@mnevie/connector-core/testing";
import { afterEach, describe, expect, it } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import type { AppleMessagesConfig } from "../src/types.js";
import { appleMessagesIncomingPlugin } from "../src/plugin.js";
import { ChatDbReader } from "../src/reader/chat-db-reader.js";
import { TextingToIngestMapper } from "../src/mapper/texting-to-ingest.js";
import {
  FIXTURE_BASE_UNIX_MS,
  MACOS_FIXTURE_SPECS,
  assertNoSqliteSidecars,
  populateMacOsChatDbFixture,
} from "./fixtures/macos-fixture-builder.js";
import {
  createSyntheticChatDb,
} from "./helpers/synthetic-chat-db.js";

const FIXTURES_DIR = fileURLToPath(new URL("./fixtures", import.meta.url));
const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function makeContactsAdapter(): ContactsLookupPort {
  return {
    getAuthorizationStatus: async () => "denied",
    requestAccess: async () => "denied",
    loadContacts: async () => ({ status: "denied", contacts: [] }),
    getSettingsUrl: () => null,
  };
}

function makeHeicBytes(): Buffer {
  return Buffer.concat([
    Buffer.from([0x00, 0x00, 0x00, 0x18]),
    Buffer.from("ftypheic", "ascii"),
    Buffer.from("fixture-heic-payload", "utf8"),
  ]);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("Per-macOS chat.db Fixture Matrix (14 / 15 / 26) & Unknown-Schema Auto-Disable", () => {
  it("contains zero WAL/SHM/journal sidecars in committed tests/fixtures/", () => {
    assertNoSqliteSidecars(FIXTURES_DIR);
    for (const spec of MACOS_FIXTURE_SPECS) {
      expect(fs.existsSync(path.join(FIXTURES_DIR, spec.fileName))).toBe(true);
    }
  });

  for (const spec of MACOS_FIXTURE_SPECS) {
    it(`runs full ChatDbReader -> TextingToIngestMapper -> AppleMessagesIncomingInstance pipeline on ${spec.osLabel} (${spec.fileName})`, async () => {
      const fixturePath = path.join(FIXTURES_DIR, spec.fileName);
      const tag = spec.variant === "sonoma_14" ? "14" : spec.variant === "sequoia_15" ? "15" : "26";

      // 1. Direct read-only ChatDbReader + Mapper check against committed fixture
      const reader = ChatDbReader.open({ dbPath: fixturePath });
      try {
        expect(reader.schemaFamily).toBe(spec.expectedSchemaFamily);
        expect(reader.clientVersion).toBe(spec.expectedClientVersion);
        expect(reader.capabilities.hasAssociatedMessageEmoji).toBe(spec.supportsCustomEmojiTapback);

        const chats = reader.listChats({ limit: 50, offset: 0 });
        expect(chats.length).toBe(spec.supportsRcs ? 5 : 4);

        const rows = reader.readMessagesAfterRowId({ afterRowId: 0, limit: 100 });
        expect(rows.length).toBeGreaterThanOrEqual(19);

        const directMapper = new TextingToIngestMapper({
          now: () => FIXTURE_BASE_UNIX_MS + 300_000,
          syncWindow: {
            mode: "backfill",
            fromAt: new Date(FIXTURE_BASE_UNIX_MS - 60_000),
            toAt: new Date(FIXTURE_BASE_UNIX_MS + 300_000),
            reason: "initial_catchup",
          },
        });
        const mappedBatch = directMapper.mapHistoryBatch({ rows });
        expect(mappedBatch[0]?.kind).toBe("history.started");
        expect(mappedBatch[mappedBatch.length - 1]?.kind).toBe("history.completed");
      } finally {
        reader.close();
      }

      // 2. Full incoming plugin + lazy LocalAttachmentHandle verification
      const baseDir = fs.mkdtempSync(path.join(tmpdir(), `mnevie-txt-fix-${tag}-`));
      tempDirs.push(baseDir);
      const attRoot = path.join(baseDir, "Attachments");
      const attDir = path.join(attRoot, tag, "01", `ATT-FIX-${tag}-1`);
      fs.mkdirSync(attDir, { recursive: true });
      const heicBytes = makeHeicBytes();
      fs.writeFileSync(path.join(attDir, "photo.heic"), heicBytes);

      const optedConvId = `iMessage;-;+15550${tag}0001`;
      const ctxHandle = createTestPluginContext<AppleMessagesConfig>({
        connectorId: "apple-messages",
        baseDir: path.join(baseDir, "plugin"),
        config: {
          autoStartSync: true,
          watchChatDb: false,
          fdaReprobeIntervalMs: 0,
          pollIntervalMs: 0,
          resyncIntervalMs: 0,
          chatDbPath: fixturePath,
          attachmentsRootDir: attRoot,
          contactsAdapter: makeContactsAdapter(),
          checkFullDiskAccessImpl: () => ({ ok: true, status: "granted" }),
          now: () => FIXTURE_BASE_UNIX_MS + 300_000,
          syncWindow: {
            mode: "backfill" as const,
            fromAt: new Date(FIXTURE_BASE_UNIX_MS - 60_000),
            toAt: new Date(FIXTURE_BASE_UNIX_MS + 300_000),
            reason: "initial_catchup" as const,
          },
        },
      });
      cleanups.push(() => ctxHandle.cleanup());

      const instance = await appleMessagesIncomingPlugin.create(ctxHandle.context);
      cleanups.push(() => instance.stop());

      // Opt-in attachments for the target chat before starting backfill
      await instance.filters!.toggleChatAttachments(optedConvId, true);

      const emitted: NormalizedIncomingEvent[] = [];
      instance.onEvents((batch) => {
        emitted.push(...batch);
      });

      await instance.start();

      const snap = instance.getSnapshot();
      expect(snap.status).toBe("connected");
      expect(emitted.length).toBeGreaterThanOrEqual(20);

      const events = emitted.map((n) => n.event);

      // Account profile + Conversations (named + unnamed group)
      expect(events.some((e) => e.kind === "account.profile")).toBe(true);
      const unnamedGroup = events.find(
        (e) =>
          e.kind === "conversation.upserted" &&
          e.conversation.externalId === `iMessage;+;chat${tag}002`,
      );
      expect(unnamedGroup).toBeDefined();
      if (unnamedGroup?.kind === "conversation.upserted") {
        expect(unnamedGroup.conversation.title).toContain(`+15550${tag}0001`);
      }

      // Plain, typedstream (\uFFFC stripped), and bplist00 messages
      const typedEvt = events.find(
        (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-TYPEDSTREAM`,
      );
      expect(typedEvt).toMatchObject({
        kind: "message.created",
        message: {
          transport: "imessage",
          text: `Typedstream body ${tag}`,
          replyToSourceEventId: `FIX-${tag}-IM-PLAIN`,
        },
      });

      const bplistEvt = events.find(
        (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-BPLIST`,
      );
      expect(bplistEvt).toMatchObject({
        kind: "message.created",
        message: {
          transport: "imessage",
          text: "Hello keyed 🎉",
        },
      });

      // SMS transport
      const smsEvt = events.find(
        (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-SMS`,
      );
      expect(smsEvt).toMatchObject({
        kind: "message.created",
        message: { transport: "sms" },
      });

      // RCS transport (15 / 26)
      if (spec.supportsRcs) {
        const rcsEvt = events.find(
          (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-RCS`,
        );
        expect(rcsEvt).toMatchObject({
          kind: "message.created",
          message: { transport: "rcs", replyToSourceEventId: `FIX-${tag}-IM-PLAIN` },
        });
      }

      // Tapbacks (2000..2005 / 3000..3005 + 2006/3006 custom emoji on 15/26)
      const reactions = events.filter((e) => e.kind === "reaction.set");
      expect(reactions.length).toBe(spec.supportsCustomEmojiTapback ? 14 : 12);
      if (spec.supportsCustomEmojiTapback) {
        expect(
          reactions.some(
            (r) =>
              r.kind === "reaction.set" &&
              r.sourceEventId === `FIX-${tag}-TAP-CUSTOM-ADD` &&
              r.emoji === "🎉" &&
              r.action === "add",
          ),
        ).toBe(true);
        expect(
          reactions.some(
            (r) =>
              r.kind === "reaction.set" &&
              r.sourceEventId === `FIX-${tag}-TAP-CUSTOM-REM` &&
              r.action === "remove",
          ),
        ).toBe(true);
      }

      // D22 edit + retracted (retraction takes precedence over edit)
      expect(
        events.some(
          (e) =>
            e.kind === "message.edited" &&
            e.targetSourceEventId === `FIX-${tag}-EDITED` &&
            e.message.text === `Edited content ${tag}`,
        ),
      ).toBe(true);
      expect(
        events.some(
          (e) =>
            e.kind === "message.deleted" &&
            e.targetSourceEventId === `FIX-${tag}-RETRACTED` &&
            e.deletionScope === "retracted",
        ),
      ).toBe(true);
      expect(
        events.some(
          (e) => e.kind === "message.edited" && e.targetSourceEventId === `FIX-${tag}-RETRACTED`,
        ),
      ).toBe(false);

      // Attachment normalized image/heif -> image/heic & lazy LocalAttachmentHandle
      const attNorm = emitted.find(
        (n) =>
          n.event.kind === "message.created" &&
          n.event.sourceEventId === `FIX-${tag}-ATTACHMENT`,
      );
      expect(attNorm).toBeDefined();
      expect(attNorm?.attachments).toHaveLength(1);
      expect(attNorm?.attachments?.[0]?.mimeType).toBe("image/heic");
      const readBytes = await attNorm!.attachments![0]!.readBytes();
      expect(Buffer.from(readBytes)).toEqual(heicBytes);
    });
  }

  it("matches deterministic fixture generator output in a temporary directory", () => {
    const tmpOut = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-fix-gen-"));
    tempDirs.push(tmpOut);
    for (const spec of MACOS_FIXTURE_SPECS) {
      const target = path.join(tmpOut, spec.fileName);
      populateMacOsChatDbFixture(target, spec.variant);
      let r1: ChatDbReader | undefined;
      let r2: ChatDbReader | undefined;
      try {
        r1 = ChatDbReader.open({ dbPath: target });
        r2 = ChatDbReader.open({ dbPath: path.join(FIXTURES_DIR, spec.fileName) });
        expect(r1.schemaFamily).toBe(r2.schemaFamily);
        expect(r1.clientVersion).toBe(r2.clientVersion);
        expect(r1.listChats({ limit: 50, offset: 0 }).length).toBe(
          r2.listChats({ limit: 50, offset: 0 }).length,
        );
        expect(r1.readMessagesAfterRowId({ afterRowId: 0, limit: 100 }).length).toBe(
          r2.readMessagesAfterRowId({ afterRowId: 0, limit: 100 }).length,
        );
      } finally {
        r1?.close();
        r2?.close();
      }
    }
    assertNoSqliteSidecars(tmpOut);
  });

  it("auto-disables capture cleanly with schema_unsupported across all drift variants without emitting events", async () => {
    const driftCases: Array<{
      name: string;
      buildDb: (dbPath: string) => void;
      schemaOptions?: { minClientVersion?: number; maxClientVersion?: number };
    }> = [
      {
        name: "missing required table (attachment)",
        buildDb: (dbPath) => {
          const db = createSyntheticChatDb(dbPath, "sequoia_15");
          db.exec("DROP TABLE attachment;");
          db.close();
        },
      },
      {
        name: "missing required column (message.date_retracted)",
        buildDb: (dbPath) => {
          const db = new Database(dbPath);
          db.exec(`
            CREATE TABLE _SqliteDatabaseProperties (key TEXT PRIMARY KEY, value TEXT);
            INSERT INTO _SqliteDatabaseProperties (key, value) VALUES ('_ClientVersion', '18001'), ('DBVersion', '16000');
            CREATE TABLE handle (ROWID INTEGER PRIMARY KEY, id TEXT, service TEXT);
            CREATE TABLE chat (ROWID INTEGER PRIMARY KEY, guid TEXT, chat_identifier TEXT, service_name TEXT, display_name TEXT, style INTEGER);
            CREATE TABLE message (ROWID INTEGER PRIMARY KEY, guid TEXT, text TEXT, attributedBody BLOB, handle_id INTEGER, service TEXT, date INTEGER, date_edited INTEGER, is_from_me INTEGER, associated_message_guid TEXT, associated_message_type INTEGER);
            CREATE TABLE attachment (ROWID INTEGER PRIMARY KEY, guid TEXT, filename TEXT, mime_type TEXT, uti TEXT, transfer_name TEXT, total_bytes INTEGER);
            CREATE TABLE chat_handle_join (chat_id INTEGER, handle_id INTEGER);
            CREATE TABLE chat_message_join (chat_id INTEGER, message_id INTEGER);
            CREATE TABLE message_attachment_join (message_id INTEGER, attachment_id INTEGER);
          `);
          db.close();
        },
      },
      {
        name: "unsupported old _ClientVersion (14000)",
        buildDb: (dbPath) => {
          const db = createSyntheticChatDb(dbPath, "sonoma_14", {
            clientVersionOverride: "14000",
          });
          db.close();
        },
      },
      {
        name: "unsupported future _ClientVersion (> maxClientVersion)",
        buildDb: (dbPath) => {
          const db = createSyntheticChatDb(dbPath, "tahoe_26", {
            clientVersionOverride: "21000",
          });
          db.close();
        },
        schemaOptions: { maxClientVersion: 20_000 },
      },
      {
        name: "malformed _ClientVersion",
        buildDb: (dbPath) => {
          const db = createSyntheticChatDb(dbPath, "sequoia_15", {
            clientVersionOverride: "invalid-version-str",
          });
          db.close();
        },
      },
    ];

    for (let idx = 0; idx < driftCases.length; idx += 1) {
      const tc = driftCases[idx]!;
      const workDir = fs.mkdtempSync(path.join(tmpdir(), `mnevie-txt-drift-${idx}-`));
      tempDirs.push(workDir);
      const dbPath = path.join(workDir, "chat.db");
      tc.buildDb(dbPath);

      const ctxHandle = createTestPluginContext<AppleMessagesConfig>({
        connectorId: "apple-messages",
        baseDir: path.join(workDir, "app"),
        config: {
          autoStartSync: true,
          watchChatDb: false,
          fdaReprobeIntervalMs: 0,
          pollIntervalMs: 0,
          resyncIntervalMs: 0,
          chatDbPath: dbPath,
          schemaOptions: { requirePropertiesTable: true, ...tc.schemaOptions },
          contactsAdapter: makeContactsAdapter(),
          checkFullDiskAccessImpl: () => ({ ok: true, status: "granted" }),
        },
      });

      const instance = await appleMessagesIncomingPlugin.create(ctxHandle.context);
      const emitted: NormalizedIncomingEvent[] = [];
      instance.onEvents((batch) => {
        emitted.push(...batch);
      });

      try {
        await instance.start();
        const snap = instance.getSnapshot();
        expect(snap.status, tc.name).toBe("requires_reconnect");
        expect(snap.statusLabel, tc.name).toBe("Schema Unsupported");
        expect(emitted, tc.name).toHaveLength(0);
      } finally {
        await instance.stop();
        ctxHandle.cleanup();
      }
    }
  });
});
