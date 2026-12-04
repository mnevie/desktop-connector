import crypto from "node:crypto";
import type { TokenProvider, TokenProviderMode, TokenProviderStatus } from "@mnevie/connector-kit/auth";
import type { SecretStore } from "@mnevie/connector-kit/platform";
import { SQLITE_DEK_SECRET_KEY } from "@mnevie/connector-kit/storage";

const MAX_PARENT_SECRET_KEY_LEN = 128;
const SAFE_KEY_SEGMENT_REGEX = /^[a-z0-9_.:-]+$/i;

/**
 * Produces an injective, SecretStore-safe prefix (max ~40 chars, matching `[a-z0-9_.:-]`)
 * so per-source secrets never collide or exceed `ElectronSafeStorageSecretStore`'s 128-char limit.
 */
export function buildSecretNamespacePrefix(namespace: string): string {
  const trimmed = namespace.trim() || "default";
  const slug = trimmed
    .replace(/[^a-z0-9_.-]/gi, "_")
    .replace(/_+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 24) || "src";
  const digest = crypto.createHash("sha256").update(trimmed).digest("hex").slice(0, 8);
  return `src_${slug}_${digest}__`;
}

function validateInnerKey(key: string): string {
  if (!key || !SAFE_KEY_SEGMENT_REGEX.test(key)) {
    throw new Error(`Invalid scoped secret key: "${key}"`);
  }
  return key;
}

/**
 * Wraps a parent `SecretStore` into an isolated per-source namespace.
 * Tracks all written keys in `${prefix}__keys` so `clearAll()` (invoked by
 * `EncryptedConnectorStore.wipeLocalState()`) deletes ONLY keys belonging to this
 * namespace and NEVER calls `parent.clearAll()` — preserving shared Mnevie OAuth
 * credentials and sibling sources' DEKs.
 */
export function createScopedSecretStore(parent: SecretStore, namespace: string): SecretStore {
  const prefix = buildSecretNamespacePrefix(namespace);
  const indexKey = `${prefix}__keys`;
  let mutexTail = Promise.resolve();

  const runWithMutex = <T>(fn: () => Promise<T>): Promise<T> => {
    const next = mutexTail.then(fn, fn);
    mutexTail = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  };

  const toParentKey = (key: string): string => {
    const valid = validateInnerKey(key);
    const combined = `${prefix}${valid}`;
    if (combined.length > MAX_PARENT_SECRET_KEY_LEN) {
      const keyDigest = crypto.createHash("sha256").update(valid).digest("hex").slice(0, 24);
      return `${prefix}k_${keyDigest}`;
    }
    return combined;
  };

  const readIndex = async (): Promise<Set<string>> => {
    const raw = await parent.getSecret(indexKey);
    if (!raw) {
      return new Set<string>();
    }
    try {
      const parsed = JSON.parse(raw) as unknown;
      if (Array.isArray(parsed)) {
        return new Set(parsed.filter((item): item is string => typeof item === "string"));
      }
    } catch {
      // Corrupt index; fall back to empty set.
    }
    return new Set<string>();
  };

  const writeIndex = async (keys: Set<string>): Promise<void> => {
    if (keys.size === 0) {
      await parent.deleteSecret(indexKey);
      return;
    }
    await parent.setSecret(indexKey, JSON.stringify([...keys]));
  };

  return {
    async getSecret(key: string): Promise<string | null> {
      const parentKey = toParentKey(key);
      return await runWithMutex(() => parent.getSecret(parentKey));
    },

    async setSecret(key: string, value: string): Promise<void> {
      const parentKey = toParentKey(key);
      await runWithMutex(async () => {
        const keys = await readIndex();
        keys.add(parentKey);
        await writeIndex(keys);
        await parent.setSecret(parentKey, value);
      });
    },

    async deleteSecret(key: string): Promise<void> {
      const parentKey = toParentKey(key);
      await runWithMutex(async () => {
        await parent.deleteSecret(parentKey);
        const keys = await readIndex();
        if (keys.delete(parentKey)) {
          await writeIndex(keys);
        }
      });
    },

    async hasSecret(key: string): Promise<boolean> {
      const parentKey = toParentKey(key);
      return await runWithMutex(() => parent.hasSecret(parentKey));
    },

    async clearAll(): Promise<void> {
      await runWithMutex(async () => {
        const keys = await readIndex();
        keys.add(toParentKey(SQLITE_DEK_SECRET_KEY));
        for (const parentKey of keys) {
          await parent.deleteSecret(parentKey);
        }
        await parent.deleteSecret(indexKey);
      });
    },
  };
}

export interface ScopedSourceTokenProviderOptions {
  sharedProvider: TokenProvider;
  onClearCredentials?: () => Promise<void> | void;
  clearSharedOnWipe?: boolean;
  allowAbortPendingRefresh?: boolean;
}

/**
 * Wraps a shared `TokenProvider` for an individual source runtime so source-local
 * `executeWipe()` calls do not destroy shared Mnevie OAuth credentials or abort
 * sibling sources' token refreshes unless explicitly configured to do so.
 */
export class ScopedSourceTokenProvider implements TokenProvider {
  readonly mode: TokenProviderMode;
  private readonly sharedProvider: TokenProvider;
  private readonly onClearCredentials?: () => Promise<void> | void;
  private readonly clearSharedOnWipe: boolean;
  private readonly allowAbortPendingRefresh: boolean;

  constructor(options: ScopedSourceTokenProviderOptions) {
    this.sharedProvider = options.sharedProvider;
    this.mode = options.sharedProvider.mode;
    this.onClearCredentials = options.onClearCredentials;
    this.clearSharedOnWipe = options.clearSharedOnWipe ?? false;
    this.allowAbortPendingRefresh = options.allowAbortPendingRefresh ?? false;
  }

  async getAccessToken(): Promise<string> {
    return await this.sharedProvider.getAccessToken();
  }

  async peekStoredAccessToken(): Promise<string | null> {
    if (typeof this.sharedProvider.peekStoredAccessToken === "function") {
      return await this.sharedProvider.peekStoredAccessToken();
    }
    return null;
  }

  abortPendingRefresh(): void {
    if (this.allowAbortPendingRefresh) {
      this.sharedProvider.abortPendingRefresh?.();
    }
  }

  async forceRefresh(): Promise<string> {
    return await this.sharedProvider.forceRefresh();
  }

  async getStatus(): Promise<TokenProviderStatus> {
    return await this.sharedProvider.getStatus();
  }

  async clearCredentials(): Promise<void> {
    await this.onClearCredentials?.();
    if (this.clearSharedOnWipe) {
      await this.sharedProvider.clearCredentials();
    }
  }
}
