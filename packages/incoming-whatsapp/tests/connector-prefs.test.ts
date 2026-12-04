import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { ConnectorPrefsStore } from "../src/store/connector-prefs.js";
import { EncryptedSignalStore } from "../src/store/signal-store.js";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("ConnectorPrefsStore", () => {
  it("persists risk disclosure, sync settings, and chat catalog across reopen and clearWhatsAppAuthState, and wipes on wipeLocalState", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-prefs-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();
    const fixedNow = Date.parse("2026-12-01T14:00:00.000Z");

    const store = await EncryptedConnectorStore.open({
      dbPath,
      secretStore,
      now: () => fixedNow,
    });
    const signalStore = await EncryptedSignalStore.open({
      store,
      secretStore,
      now: () => fixedNow,
    });
    const prefs = new ConnectorPrefsStore({ store, now: () => fixedNow });

    expect(prefs.isRiskDisclosureAccepted()).toBe(false);
    const accepted = prefs.acceptRiskDisclosure();
    expect(accepted.accepted).toBe(true);
    expect(accepted.acceptedAtIso).toBe("2026-12-01T14:00:00.000Z");

    expect(() => prefs.setSyncSettings({ mode: "backfill", backfillDays: 0 })).toThrow();
    expect(() => prefs.setSyncSettings({ mode: "backfill", backfillDays: 8 })).toThrow();
    const sync = prefs.setSyncSettings({ mode: "backfill", backfillDays: 5 });
    expect(sync).toEqual({ mode: "backfill", backfillDays: 5, localCapturePaused: false });

    prefs.setChatExcluded("120363099999999999@g.us", true);
    prefs.setChatAttachmentsEnabled("15551234567@s.whatsapp.net", true);
    prefs.upsertChatCatalogEntries([
      {
        externalId: "15551234567:1@s.whatsapp.net",
        type: "direct",
        title: "Alex",
        lastActivityIso: "2026-12-01T14:00:00.000Z",
      },
      {
        externalId: "status@broadcast",
        type: "broadcast",
        title: "Status",
        lastActivityIso: "2026-12-01T14:01:00.000Z",
      },
    ]);

    // Clearing WA auth state on loggedOut / relink MUST preserve wa_app_prefs and wa_chat_catalog.
    signalStore.saveCredsJson('{"registered":true}');
    signalStore.clearWhatsAppAuthState();
    expect(signalStore.loadCredsJson()).toBeNull();
    expect(prefs.isRiskDisclosureAccepted()).toBe(true);
    expect(prefs.getSyncSettings().backfillDays).toBe(5);
    expect(prefs.listChatCatalog()).toHaveLength(1);
    expect(prefs.listChatCatalog()[0]?.externalId).toBe("15551234567@s.whatsapp.net");

    signalStore.close();
    store.close();

    // Reopening store preserves all preferences.
    const reopened = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const reopenedPrefs = new ConnectorPrefsStore({ store: reopened });
    expect(reopenedPrefs.isRiskDisclosureAccepted()).toBe(true);
    expect(reopenedPrefs.getLocalFilterPolicy()).toEqual({
      filterMode: "opt_out",
      excludedIds: ["120363099999999999@g.us"],
      includedIds: [],
      attachmentsEnabledIds: ["15551234567@s.whatsapp.net"],
      attachmentsDisabledIds: [],
    });

    // wipeLocalState deletes everything cleanly.
    await reopened.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);
  });
});
