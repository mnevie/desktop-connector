import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type { TokenProvider } from "@mnevie/connector-kit/auth";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore, SQLITE_DEK_SECRET_KEY } from "@mnevie/connector-kit/storage";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ScopedSourceTokenProvider,
  createScopedSecretStore,
} from "../src/secret-namespace.js";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("Secret namespace & ScopedSourceTokenProvider", () => {
  it("isolates per-source SecretStore clearAll() so shared OAuth creds and sibling DEKs survive", async () => {
    const parentStore = createInMemorySecretStore({
      oauth_credentials_v1: JSON.stringify({ accessToken: "shared-tok", refreshToken: "ref" }),
    });

    const sourceAStore = createScopedSecretStore(parentStore, "apple-messages");
    const sourceBStore = createScopedSecretStore(parentStore, "whatsapp");

    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-out-sec-"));
    tempDirs.push(dir);
    const dbAPath = path.join(dir, "a", "connector.db");
    const dbBPath = path.join(dir, "b", "connector.db");

    const storeA = await EncryptedConnectorStore.open({ dbPath: dbAPath, secretStore: sourceAStore });
    const storeB = await EncryptedConnectorStore.open({ dbPath: dbBPath, secretStore: sourceBStore });

    await sourceAStore.setSecret("extra_key", "val-a");
    await sourceBStore.setSecret("extra_key", "val-b");

    expect(await sourceAStore.hasSecret(SQLITE_DEK_SECRET_KEY)).toBe(true);
    expect(await sourceBStore.hasSecret(SQLITE_DEK_SECRET_KEY)).toBe(true);

    // Wiping source A MUST NOT clear parent OAuth credentials or source B's DEK/secrets.
    await storeA.wipeLocalState();

    expect(fs.existsSync(dbAPath)).toBe(false);
    expect(await sourceAStore.hasSecret(SQLITE_DEK_SECRET_KEY)).toBe(false);
    expect(await sourceAStore.getSecret("extra_key")).toBeNull();

    expect(await parentStore.getSecret("oauth_credentials_v1")).toContain("shared-tok");
    expect(await sourceBStore.hasSecret(SQLITE_DEK_SECRET_KEY)).toBe(true);
    expect(await sourceBStore.getSecret("extra_key")).toBe("val-b");
    expect(fs.existsSync(dbBPath)).toBe(true);

    storeB.close();
    const reopenedB = await EncryptedConnectorStore.open({ dbPath: dbBPath, secretStore: sourceBStore });
    expect(reopenedB.isClosed()).toBe(false);
    reopenedB.close();
  });

  it("handles long and special-character keys without colliding or exceeding key limits", async () => {
    const parentStore = createInMemorySecretStore();
    const s1 = createScopedSecretStore(parentStore, "source/with:special chars & very long prefix name");
    const s2 = createScopedSecretStore(parentStore, "source_with_special_chars___very_long_prefix_name");

    const longKey = `key_${"x".repeat(120)}`;
    await s1.setSecret(longKey, "one");
    await s2.setSecret(longKey, "two");

    expect(await s1.getSecret(longKey)).toBe("one");
    expect(await s2.getSecret(longKey)).toBe("two");

    await s1.clearAll();
    expect(await s1.getSecret(longKey)).toBeNull();
    expect(await s2.getSecret(longKey)).toBe("two");
  });

  it("ScopedSourceTokenProvider isolates clearCredentials() and abortPendingRefresh() by default", async () => {
    const clearShared = vi.fn(async () => {});
    const abortShared = vi.fn();
    const onClearLocal = vi.fn(async () => {});

    const sharedProvider: TokenProvider = {
      mode: "oauth_pkce",
      getAccessToken: async () => "tok-1",
      peekStoredAccessToken: async () => "tok-1",
      abortPendingRefresh: abortShared,
      forceRefresh: async () => "tok-2",
      getStatus: async () => "authenticated",
      clearCredentials: clearShared,
    };

    const scoped = new ScopedSourceTokenProvider({
      sharedProvider,
      onClearCredentials: onClearLocal,
    });

    expect(await scoped.getAccessToken()).toBe("tok-1");
    expect(await scoped.peekStoredAccessToken()).toBe("tok-1");
    expect(await scoped.forceRefresh()).toBe("tok-2");
    expect(await scoped.getStatus()).toBe("authenticated");

    scoped.abortPendingRefresh();
    expect(abortShared).not.toHaveBeenCalled();

    await scoped.clearCredentials();
    expect(onClearLocal).toHaveBeenCalledTimes(1);
    expect(clearShared).not.toHaveBeenCalled();
  });

  it("serializes concurrent setSecret/deleteSecret/clearAll without corrupting index or sibling state", async () => {
    const backing = createInMemorySecretStore({
      oauth_credentials_v1: JSON.stringify({ accessToken: "shared-tok", refreshToken: "ref" }),
    });
    const delay = () => new Promise((r) => setTimeout(r, 2));
    const delayedParent = {
      getSecret: async (k: string) => {
        await delay();
        return backing.getSecret(k);
      },
      setSecret: async (k: string, v: string) => {
        await delay();
        return backing.setSecret(k, v);
      },
      deleteSecret: async (k: string) => {
        await delay();
        return backing.deleteSecret(k);
      },
      hasSecret: async (k: string) => {
        await delay();
        return backing.hasSecret(k);
      },
      clearAll: async () => {
        await delay();
        return backing.clearAll();
      },
    };

    const s1 = createScopedSecretStore(delayedParent, "concurrent-src-1");
    const s2 = createScopedSecretStore(delayedParent, "concurrent-src-2");
    await s2.setSecret("sibling_key", "keep-me");

    await Promise.all([
      s1.setSecret("k1", "v1"),
      s1.setSecret("k2", "v2"),
      s1.deleteSecret("k1"),
      s1.clearAll(),
      s1.setSecret("after_clear", "v3"),
    ]);

    expect(await s1.getSecret("k1")).toBeNull();
    expect(await s1.getSecret("k2")).toBeNull();
    expect(await s1.getSecret("after_clear")).toBe("v3");
    expect(await s2.getSecret("sibling_key")).toBe("keep-me");
    expect(await backing.getSecret("oauth_credentials_v1")).toContain("shared-tok");

    await s1.clearAll();
    expect(await s1.getSecret("after_clear")).toBeNull();
    expect(await s2.getSecret("sibling_key")).toBe("keep-me");
  });

  it("ScopedSourceTokenProvider delegates clearCredentials and abortPendingRefresh when explicitly enabled", async () => {
    const clearShared = vi.fn(async () => {});
    const abortShared = vi.fn();
    const sharedProvider: TokenProvider = {
      mode: "oauth_pkce",
      getAccessToken: async () => "tok-1",
      abortPendingRefresh: abortShared,
      forceRefresh: async () => "tok-2",
      getStatus: async () => "authenticated",
      clearCredentials: clearShared,
    };

    const scoped = new ScopedSourceTokenProvider({
      sharedProvider,
      clearSharedOnWipe: true,
      allowAbortPendingRefresh: true,
    });

    expect(await scoped.peekStoredAccessToken()).toBeNull();
    scoped.abortPendingRefresh();
    expect(abortShared).toHaveBeenCalledTimes(1);

    await scoped.clearCredentials();
    expect(clearShared).toHaveBeenCalledTimes(1);
  });
});
