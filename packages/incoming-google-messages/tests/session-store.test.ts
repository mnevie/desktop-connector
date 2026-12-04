import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore, SQLITE_DEK_SECRET_KEY } from "@mnevie/connector-kit/storage";
import { afterEach, describe, expect, it } from "vitest";
import {
  EncryptedGoogleMessagesSessionStore,
  GoogleMessagesPrefsStore,
  MAX_CHAT_CATALOG_ENTRIES,
} from "../src/index.js";

const tempDirs: string[] = [];
const activeCleanups: Array<() => void> = [];

function makeTempDbPath(): string {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-gmsg-store-"));
  tempDirs.push(dir);
  return path.join(dir, "connector.db");
}

afterEach(() => {
  while (activeCleanups.length > 0) {
    try {
      activeCleanups.pop()!();
    } catch {
      // Ignore cleanup errors during teardown.
    }
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("EncryptedGoogleMessagesSessionStore & GoogleMessagesPrefsStore", () => {
  it("persists encrypted session keys and sync cursor across restarts", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    let nowMs = Date.parse("2026-12-01T10:00:00.000Z");

    const store1 = await EncryptedConnectorStore.open({
      dbPath,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => store1.close());
    const sessionStore1 = await EncryptedGoogleMessagesSessionStore.open({
      store: store1,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => sessionStore1.close());

    expect(sessionStore1.hasSession()).toBe(false);
    expect(sessionStore1.loadSession()).toBeNull();
    expect(sessionStore1.loadSyncCursor()).toBeNull();

    sessionStore1.saveSession({
      pairKey: "pair-key-hex-1",
      sessionToken: "sess-tok-abc",
      deviceId: "dev-desktop-1",
      mobileId: "mob-android-1",
      pairedAtIso: "2026-12-01T10:00:00.000Z",
      accountPhoneE164: "+15550001001",
      accountDisplayName: "Pat Android",
    });
    sessionStore1.saveSyncCursor({
      lastSyncAtMs: nowMs,
      syncWindow: "backfill",
      backfillDays: 5,
      lastMessageCursor: "cursor-42",
    });

    const prefs1 = new GoogleMessagesPrefsStore({ store: store1, now: () => nowMs });
    prefs1.setSyncSettings({ mode: "backfill", backfillDays: 5 });
    prefs1.setChatExcluded("thread-secret", true);
    prefs1.upsertChatCatalogEntries([
      {
        externalId: "thread-1",
        type: "direct",
        title: "Alex",
        lastActivityIso: "2026-12-01T10:00:00.000Z",
      },
    ]);

    sessionStore1.close();
    store1.close();

    // Verify raw file on disk is encrypted (not readable as plaintext SQLite).
    expect(() => {
      const rawDb = new Database(dbPath, { readonly: true });
      try {
        rawDb.prepare("SELECT count(*) FROM sqlite_master").get();
      } finally {
        rawDb.close();
      }
    }).toThrow();

    // Reopen across simulated restart with same SecretStore DEK.
    nowMs += 60_000;
    const store2 = await EncryptedConnectorStore.open({
      dbPath,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => store2.close());
    const sessionStore2 = await EncryptedGoogleMessagesSessionStore.open({
      store: store2,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => sessionStore2.close());

    expect(sessionStore2.hasSession()).toBe(true);
    expect(sessionStore2.loadSession()).toEqual({
      pairKey: "pair-key-hex-1",
      sessionToken: "sess-tok-abc",
      deviceId: "dev-desktop-1",
      mobileId: "mob-android-1",
      pairedAtIso: "2026-12-01T10:00:00.000Z",
      accountPhoneE164: "+15550001001",
      accountDisplayName: "Pat Android",
    });
    expect(sessionStore2.loadSyncCursor()).toEqual({
      lastSyncAtMs: Date.parse("2026-12-01T10:00:00.000Z"),
      syncWindow: "backfill",
      backfillDays: 5,
      lastMessageCursor: "cursor-42",
    });

    // clearSession() wipes pairing keys & sync cursor while preserving prefs/catalog.
    const cleared = sessionStore2.clearSession();
    expect(cleared.deletedRows).toBe(2);
    expect(sessionStore2.hasSession()).toBe(false);
    expect(sessionStore2.loadSyncCursor()).toBeNull();

    const prefs2 = new GoogleMessagesPrefsStore({ store: store2, now: () => nowMs });
    expect(prefs2.getSyncSettings().mode).toBe("backfill");
    expect(prefs2.getLocalFilterPolicy().excludedIds).toEqual(["gmsg:thread-secret"]);
    expect(prefs2.listChatCatalog()).toHaveLength(1);

    sessionStore2.close();
    store2.close();
  });

  it("enforces DEK key isolation and fail-closed verification", async () => {
    const dbPath = makeTempDbPath();
    const secretStoreA = createInMemorySecretStore();
    const secretStoreB = createInMemorySecretStore({
      [SQLITE_DEK_SECRET_KEY]: "ff".repeat(32),
    });
    const emptySecretStore = createInMemorySecretStore();

    const store = await EncryptedConnectorStore.open({ dbPath, secretStore: secretStoreA });
    activeCleanups.push(() => store.close());
    const sessionStore = await EncryptedGoogleMessagesSessionStore.open({
      store,
      secretStore: secretStoreA,
    });
    activeCleanups.push(() => sessionStore.close());
    sessionStore.saveSession({
      pairKey: "pk-1",
      sessionToken: "tok-1",
      deviceId: "dev-1",
      mobileId: "mob-1",
      pairedAtIso: "2026-12-01T10:00:00.000Z",
    });

    // Opening with missing DEK fails closed.
    await expect(
      EncryptedGoogleMessagesSessionStore.open({ store, secretStore: emptySecretStore }),
    ).rejects.toMatchObject({ code: "missing_dek" });

    // Opening with wrong DEK fails closed.
    await expect(
      EncryptedGoogleMessagesSessionStore.open({ store, secretStore: secretStoreB }),
    ).rejects.toMatchObject({ code: "wrong_key_or_corrupt" });

    sessionStore.close();
    await store.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);
  });

  it("caps chat catalog at MAX_CHAT_CATALOG_ENTRIES and normalizes IDs", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    activeCleanups.push(() => store.close());
    const prefs = new GoogleMessagesPrefsStore({ store });

    const bulk = Array.from({ length: MAX_CHAT_CATALOG_ENTRIES + 50 }, (_, i) => ({
      externalId: `thread-${i}`,
      type: "direct" as const,
      title: `Contact ${i}`,
      lastActivityIso: new Date(1_700_000_000_000 + i * 1000).toISOString(),
    }));
    const saved = prefs.upsertChatCatalogEntries(bulk);
    expect(saved).toHaveLength(MAX_CHAT_CATALOG_ENTRIES);
    expect(saved[0]?.externalId).toBe(`gmsg:thread-${MAX_CHAT_CATALOG_ENTRIES + 49}`);

    prefs.setLocalFilterMode("opt_in");
    prefs.setChatExcluded("thread-1", false);
    prefs.setChatAttachmentsEnabled("thread-1", true);
    const policy = prefs.getLocalFilterPolicy();
    expect(policy.filterMode).toBe("opt_in");
    expect(policy.includedIds).toEqual(["gmsg:thread-1"]);
    expect(policy.attachmentsEnabledIds).toEqual(["gmsg:thread-1"]);

    store.close();
  });

  it("preserves ECDH session & cursor across prefs/catalog mutations and fails closed on corrupt JSON or closed store", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const nowMs = Date.parse("2026-12-01T10:00:00.000Z");

    const store = await EncryptedConnectorStore.open({
      dbPath,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => store.close());
    const sessionStore = await EncryptedGoogleMessagesSessionStore.open({
      store,
      secretStore,
      now: () => nowMs,
    });
    activeCleanups.push(() => sessionStore.close());

    sessionStore.saveSession({
      pairKey: "pk-ecdh",
      sessionToken: "tok-ecdh",
      deviceId: "dev-ecdh",
      mobileId: "mob-ecdh",
      pairedAtIso: "2026-12-01T10:00:00.000Z",
      ecdhPrivateKeyPem: "priv-pem",
      ecdhPublicKeyPem: "pub-pem",
      serverPublicKeyBase64: "srv-pub-b64",
    });
    sessionStore.saveSyncCursor({
      lastSyncAtMs: nowMs,
      syncWindow: "live",
      lastConversationCursor: "conv-cur-1",
      lastMessageCursor: "msg-cur-1",
    });

    const prefs = new GoogleMessagesPrefsStore({ store, now: () => nowMs });
    prefs.setSyncSettings({ mode: "backfill", backfillDays: 3, localCapturePaused: true });
    prefs.setLocalFilterMode("opt_in");
    prefs.setChatExcluded("thread-a", true);
    prefs.setChatExcluded("thread-b", false);
    prefs.setChatAttachmentsEnabled("thread-b", true);
    prefs.upsertChatCatalogEntries([
      {
        externalId: "thread-b",
        type: "group",
        title: "Crew",
        lastActivityIso: "2026-12-01T10:05:00.000Z",
      },
    ]);

    // Prefs & catalog updates must not corrupt session or cursor.
    expect(sessionStore.loadSession()).toEqual({
      pairKey: "pk-ecdh",
      sessionToken: "tok-ecdh",
      deviceId: "dev-ecdh",
      mobileId: "mob-ecdh",
      pairedAtIso: "2026-12-01T10:00:00.000Z",
      ecdhPrivateKeyPem: "priv-pem",
      ecdhPublicKeyPem: "pub-pem",
      serverPublicKeyBase64: "srv-pub-b64",
    });
    expect(sessionStore.loadSyncCursor()).toEqual({
      lastSyncAtMs: nowMs,
      syncWindow: "live",
      lastConversationCursor: "conv-cur-1",
      lastMessageCursor: "msg-cur-1",
    });

    // Corrupt JSON in provider_state_kv fails closed (null).
    store.setProviderState("gmessages_session", "session_v1", "{not-valid-json", nowMs);
    store.setProviderState("gmessages_sync_cursor", "cursor_v1", JSON.stringify({ bad: true }), nowMs);
    expect(sessionStore.loadSession()).toBeNull();
    expect(sessionStore.hasSession()).toBe(false);
    expect(sessionStore.loadSyncCursor()).toBeNull();

    sessionStore.close();
    expect(sessionStore.isClosed()).toBe(true);
    expect(() => sessionStore.loadSession()).toThrow(/closed/i);
    expect(() => sessionStore.clearSession()).toThrow(/closed/i);

    store.close();
    await expect(
      EncryptedGoogleMessagesSessionStore.open({ store, secretStore }),
    ).rejects.toMatchObject({ code: "database_closed" });
  });
});
