import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import Database from "better-sqlite3-multiple-ciphers";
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
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it } from "vitest";
import type { ContactsLookupPort } from "../src/contacts/contacts-adapter.js";
import { ChatDbReader } from "../src/reader/chat-db-reader.js";
import { TextingToIngestMapper } from "../src/mapper/texting-to-ingest.js";
import {
  TEXTING_CONNECTOR_VERSION,
  startTextingConnectorService,
} from "../src/runtime/texting-connector-service.js";
import {
  FIXTURE_BASE_UNIX_MS,
  MACOS_FIXTURE_SPECS,
  assertNoSqliteSidecars,
  populateMacOsChatDbFixture,
} from "./fixtures/macos-fixture-builder.js";
import {
  createSyntheticChatDb,
  createTempChatDbPath,
} from "./helpers/synthetic-chat-db.js";

const FIXTURES_DIR = fileURLToPath(new URL("./fixtures", import.meta.url));
const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function createTestAdapters(baseDir: string): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore: createInMemorySecretStore(),
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter(),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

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
    it(`runs full ChatDbReader -> TextingToIngestMapper -> TextingConnectorService -> MockServer pipeline on ${spec.osLabel} (${spec.fileName})`, async () => {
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

      // 2. Full service + D15 opted-in attachment + MockServer ingestion check
      const baseDir = fs.mkdtempSync(path.join(tmpdir(), `mnevie-txt-fix-${tag}-`));
      tempDirs.push(baseDir);
      const attRoot = path.join(baseDir, "Attachments");
      const attDir = path.join(attRoot, tag, "01", `ATT-FIX-${tag}-1`);
      fs.mkdirSync(attDir, { recursive: true });
      fs.writeFileSync(path.join(attDir, "photo.heic"), makeHeicBytes());

      const optedConvId = `iMessage;-;+15550${tag}0001`;
      const server = new InMemoryIngestionMockServer();
      const instId = `inst_fix_${tag}`;
      const tok = `tok_fix_${tag}`;
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [optedConvId],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const adapters = createTestAdapters(baseDir);
      const svc = await startTextingConnectorService({
        adapters,
        secretStore: adapters.secretStore,
        personalToken: tok,
        baseUrl: "https://ingest.mnevie.test/v1",
        chatDbPath: fixturePath,
        attachmentsRootDir: attRoot,
        contactsAdapter: makeContactsAdapter(),
        now: () => FIXTURE_BASE_UNIX_MS + 300_000,
        syncWindow: {
          mode: "backfill",
          fromAt: new Date(FIXTURE_BASE_UNIX_MS - 60_000),
          toAt: new Date(FIXTURE_BASE_UNIX_MS + 300_000),
          reason: "initial_catchup",
        },
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
        fetchImpl: async (input, init) => {
          const url = String(input);
          if (url.startsWith("https://storage.googleapis.test/upload/")) {
            return new Response("", { status: 200 });
          }
          if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
            const body = JSON.parse(String(init.body ?? "{}")) as Record<string, unknown>;
            return new Response(
              JSON.stringify({
                mediaRef: `med_fix_${tag}`,
                uploadUrl: `https://storage.googleapis.test/upload/fix-${tag}`,
                expiresAt: new Date(FIXTURE_BASE_UNIX_MS + 900_000).toISOString(),
                headers: {
                  "Content-Type": String(body.mimeType ?? "image/heic"),
                  "x-goog-content-length-range": `0,${String(body.sizeBytes ?? 0)}`,
                },
                maxBytes: 25 * 1024 * 1024,
              }),
              { status: 201, headers: { "Content-Type": "application/json" } },
            );
          }
          return await server.handleRequest(new Request(input, init));
        },
      });
      cleanups.push(() => svc.stop());

      expect(svc.getUiState().schemaSupported).toBe(true);
      expect(svc.getUiState().schemaFamily).toBe(spec.expectedSchemaFamily);

      const drainRes = await svc.runtime!.drainNow();
      expect(drainRes.drained).toBeGreaterThanOrEqual(20);
      expect(drainRes.quarantined).toBe(0);

      const stored = server.getStoredEvents(instId).map((s) => s.event);

      // Account profile + Conversations (named + unnamed group)
      expect(stored.some((e) => e.kind === "account.profile")).toBe(true);
      const unnamedGroup = stored.find(
        (e) =>
          e.kind === "conversation.upserted" &&
          e.conversation.externalId === `iMessage;+;chat${tag}002`,
      );
      expect(unnamedGroup).toBeDefined();
      if (unnamedGroup?.kind === "conversation.upserted") {
        expect(unnamedGroup.conversation.title).toContain(`+15550${tag}0001`);
      }

      // Plain, typedstream (\uFFFC stripped), and bplist00 messages
      const typedEvt = stored.find(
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

      const bplistEvt = stored.find(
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
      const smsEvt = stored.find(
        (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-SMS`,
      );
      expect(smsEvt).toMatchObject({
        kind: "message.created",
        message: { transport: "sms" },
      });

      // RCS transport (15 / 26)
      if (spec.supportsRcs) {
        const rcsEvt = stored.find(
          (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-RCS`,
        );
        expect(rcsEvt).toMatchObject({
          kind: "message.created",
          message: { transport: "rcs", replyToSourceEventId: `FIX-${tag}-IM-PLAIN` },
        });
      }

      // Tapbacks (2000..2005 / 3000..3005 + 2006/3006 custom emoji on 15/26)
      const reactions = stored.filter((e) => e.kind === "reaction.set");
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
        stored.some(
          (e) =>
            e.kind === "message.edited" &&
            e.targetSourceEventId === `FIX-${tag}-EDITED` &&
            e.message.text === `Edited content ${tag}`,
        ),
      ).toBe(true);
      expect(
        stored.some(
          (e) =>
            e.kind === "message.deleted" &&
            e.targetSourceEventId === `FIX-${tag}-RETRACTED` &&
            e.deletionScope === "retracted",
        ),
      ).toBe(true);
      expect(
        stored.some(
          (e) => e.kind === "message.edited" && e.targetSourceEventId === `FIX-${tag}-RETRACTED`,
        ),
      ).toBe(false);

      // Attachment normalized image/heif -> image/heic & uploaded
      const attEvt = stored.find(
        (e) => e.kind === "message.created" && e.sourceEventId === `FIX-${tag}-ATTACHMENT`,
      );
      expect(attEvt).toMatchObject({
        kind: "message.created",
        message: {
          attachments: [
            {
              kind: "image",
              uploaded: true,
              mediaRef: `med_fix_${tag}`,
              mimeType: "image/heic",
            },
          ],
        },
      });
    });
  }

  it("matches deterministic fixture generator output in a temporary directory", () => {
    const tmpOut = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-fix-gen-"));
    tempDirs.push(tmpOut);
    for (const spec of MACOS_FIXTURE_SPECS) {
      const target = path.join(tmpOut, spec.fileName);
      populateMacOsChatDbFixture(target, spec.variant);
      const r1 = ChatDbReader.open({ dbPath: target });
      const r2 = ChatDbReader.open({ dbPath: path.join(FIXTURES_DIR, spec.fileName) });
      try {
        expect(r1.schemaFamily).toBe(r2.schemaFamily);
        expect(r1.clientVersion).toBe(r2.clientVersion);
        expect(r1.listChats({ limit: 50, offset: 0 }).length).toBe(
          r2.listChats({ limit: 50, offset: 0 }).length,
        );
        expect(r1.readMessagesAfterRowId({ afterRowId: 0, limit: 100 }).length).toBe(
          r2.readMessagesAfterRowId({ afterRowId: 0, limit: 100 }).length,
        );
      } finally {
        r1.close();
        r2.close();
      }
    }
    assertNoSqliteSidecars(tmpOut);
  });

  it("auto-disables capture cleanly with schema_unsupported + requires_reconnect heartbeat while preserving spool across all drift variants", async () => {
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

      const server = new InMemoryIngestionMockServer();
      const instId = `inst_drift_${idx}`;
      const tok = `tok_drift_${idx}`;
      server.seedInstallation({
        installationId: instId,
        provider: "imessage",
        captureEnabled: true,
        generation: 1,
        minClientVersion: TEXTING_CONNECTOR_VERSION,
        revoked: false,
        tenantDeleted: false,
        filterMode: "opt_out",
        excludedConversationIds: [],
        attachmentsEnabledConversationIds: [],
        status: "connected",
      });
      server.seedToken({
        token: tok,
        installationId: instId,
        generation: 1,
        scopes: [...INGESTION_SCOPES],
      });

      const statusHeartbeats: Array<{ status: string; errorCode?: string }> = [];
      const requiresReconnectReasons: string[] = [];
      const adapters = createTestAdapters(path.join(workDir, "app"));
      const svc = await startTextingConnectorService({
        adapters,
        secretStore: adapters.secretStore,
        personalToken: tok,
        chatDbPath: dbPath,
        schemaOptions: { requirePropertiesTable: true, ...tc.schemaOptions },
        contactsAdapter: makeContactsAdapter(),
        onRequiresReconnect: (reason) => requiresReconnectReasons.push(reason),
        fetchImpl: async (input, init) => {
          const url = String(input);
          if (url.endsWith("/connector/installation/status") && init?.method === "PUT") {
            const parsed = JSON.parse(String(init.body ?? "{}")) as {
              status: string;
              errorCode?: string;
            };
            statusHeartbeats.push(parsed);
          }
          return await server.handleRequest(new Request(input, init));
        },
        watchChatDb: false,
        fdaReprobeIntervalMs: 0,
        pollIntervalMs: 0,
        resyncIntervalMs: 0,
        policyPollIntervalMs: 60_000,
        drainIntervalMs: 60_000,
        heartbeatIntervalMs: 60_000,
        commandPollIntervalMs: 60_000,
      });

      try {
        const ui = svc.getUiState();
        expect(ui.schemaSupported, tc.name).toBe(false);
        expect(ui.lastError, tc.name).toBe("schema_unsupported");
        expect(ui.shellStatus, tc.name).toBe("requires_reconnect");
        expect(ui.statusDetail, tc.name).toBe("schema_unsupported");
        expect(ui.wiped, tc.name).toBe(false);
        expect(requiresReconnectReasons).toContain("schema_unsupported");
        expect(
          statusHeartbeats.some(
            (hb) => hb.status === "requires_reconnect" && hb.errorCode === "schema_unsupported",
          ),
        ).toBe(true);
        expect(server.getStoredEvents(instId)).toHaveLength(0);
      } finally {
        await svc.stop();
      }
    }

    // Also verify runtime drift preserves existing spooled events without wiping
    const runtimeDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-txt-runtime-drift-"));
    tempDirs.push(runtimeDir);
    const tempDb = createTempChatDbPath("mnevie-txt-rtdrift-db-");
    cleanups.push(tempDb.cleanup);
    populateMacOsChatDbFixture(tempDb.dbPath, "sequoia_15");

    const server = new InMemoryIngestionMockServer();
    const instId = "inst_runtime_drift";
    const tok = "tok_runtime_drift";
    server.seedInstallation({
      installationId: instId,
      provider: "imessage",
      captureEnabled: true,
      generation: 1,
      minClientVersion: TEXTING_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: tok,
      installationId: instId,
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    let allowFda = true;
    const adapters = createTestAdapters(runtimeDir);
    const svc = await startTextingConnectorService({
      adapters,
      secretStore: adapters.secretStore,
      personalToken: tok,
      chatDbPath: tempDb.dbPath,
      contactsAdapter: makeContactsAdapter(),
      checkFullDiskAccessImpl: () =>
        allowFda
          ? { ok: true, status: "granted" }
          : {
              ok: false,
              status: "full_disk_access_denied",
              errorCode: "full_disk_access_denied",
              settingsUrl: "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
              message: "Full Disk Access denied",
            },
      now: () => FIXTURE_BASE_UNIX_MS + 300_000,
      syncWindow: {
        mode: "backfill",
        fromAt: new Date(FIXTURE_BASE_UNIX_MS - 60_000),
        toAt: new Date(FIXTURE_BASE_UNIX_MS + 300_000),
        reason: "initial_catchup",
      },
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      watchChatDb: false,
      fdaReprobeIntervalMs: 0,
      pollIntervalMs: 0,
      resyncIntervalMs: 0,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
    });
    cleanups.push(() => svc.stop());

    const spooledBeforeDrift = svc.store!.getSpoolStats().count;
    expect(spooledBeforeDrift).toBeGreaterThan(0);

    // Close reader via temporary FDA toggle, mutate DB to unsupported schema, then re-probe
    allowFda = false;
    await svc.probeFullDiskAccess();
    const driftedDb = new Database(tempDb.dbPath);
    driftedDb.exec("DROP TABLE attachment;");
    driftedDb.close();
    allowFda = true;
    const afterDrift = await svc.probeFullDiskAccess();

    expect(afterDrift.schemaSupported).toBe(false);
    expect(afterDrift.shellStatus).toBe("requires_reconnect");
    expect(afterDrift.statusDetail).toBe("schema_unsupported");
    expect(afterDrift.wiped).toBe(false);
    // Existing spooled events MUST be preserved
    expect(svc.store!.getSpoolStats().count).toBe(spooledBeforeDrift);
  });
});
