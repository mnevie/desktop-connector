import { z } from "zod";
import type { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
} from "../mapper/texting-to-ingest.js";
import type { ContactsPermissionStatus } from "../contacts/contacts-adapter.js";
import type {
  ContactsOnboardingState,
  SyncSettingsState,
} from "../types.js";

export const TXT_APP_PREFS_NAMESPACE = "txt_app_prefs" as const;
export const TXT_CHAT_CATALOG_NAMESPACE = "txt_chat_catalog" as const;

export const CONTACTS_ONBOARDING_KEY = "contacts_onboarding" as const;
export const SYNC_SETTINGS_KEY = "sync_settings" as const;
export const LOCAL_FILTER_POLICY_KEY = "local_filter_policy" as const;
export const RUNTIME_ACTIVITY_KEY = "runtime_activity" as const;
export const CHAT_CATALOG_KEY = "chats_v1" as const;
export const CONTACTS_SNAPSHOT_HASH_KEY = "contacts_snapshot_hash" as const;
export const PENDING_JOIN_ROW_IDS_KEY = "pending_join_row_ids" as const;
export const TAIL_MUTATION_KEYS_KEY = "tail_mutation_keys" as const;
export const EMITTED_METADATA_CACHE_KEY = "emitted_metadata_cache" as const;

export const MAX_CHAT_CATALOG_ENTRIES = 2_000;
export const MAX_PENDING_JOIN_ROW_IDS = 512;
export const MAX_TAIL_MUTATION_KEYS = 256;
export const OFFLINE_NUDGE_THRESHOLD_MS = 24 * 60 * 60 * 1000;

export const ContactsOnboardingStateSchema: z.ZodType<ContactsOnboardingState> = z.object({
  skipped: z.boolean(),
  lastStatus: z.enum([
    "authorized",
    "denied",
    "restricted",
    "not_determined",
    "skipped",
    "unavailable",
  ]),
  promptedAtIso: z.string().nullable(),
});

export const SyncSettingsStateSchema: z.ZodType<SyncSettingsState> = z.object({
  mode: z.enum(["live", "backfill"]),
  backfillDays: z.number().int().min(MIN_BACKFILL_DAYS).max(MAX_BACKFILL_DAYS),
  localCapturePaused: z.boolean(),
});

export const LocalFilterPolicyStateSchema = z.object({
  filterMode: z.enum(["opt_out", "opt_in"]),
  excludedIds: z.array(z.string()),
  includedIds: z.array(z.string()),
  attachmentsEnabledIds: z.array(z.string()),
  attachmentsDisabledIds: z.array(z.string()).default([]),
});
export type LocalFilterPolicyState = z.infer<typeof LocalFilterPolicyStateSchema>;

export const RuntimeActivityStateSchema = z.object({
  lastSeenAtIso: z.string().nullable(),
  offlineSinceIso: z.string().nullable(),
  offlineNudgeNotifiedForSinceIso: z.string().nullable(),
});
export type RuntimeActivityState = z.infer<typeof RuntimeActivityStateSchema>;

export const ChatCatalogEntrySchema = z.object({
  externalId: z.string().min(1),
  type: z.enum(["direct", "group"]),
  title: z.string().nullable(),
  lastActivityIso: z.string().min(1),
});
export type ChatCatalogEntry = z.infer<typeof ChatCatalogEntrySchema>;

const ChatCatalogListSchema = z.array(ChatCatalogEntrySchema);
const PendingJoinRowIdsSchema = z.array(z.number().int().positive());
const TailMutationKeysSchema = z.array(z.tuple([z.number().int().positive(), z.string()]));
const EmittedMetadataCacheSchema = z.object({
  transitionCounter: z.number().int().nonnegative().default(0),
  profileSourceEventIds: z.array(z.string()),
  conversationSourceEventIds: z.array(z.tuple([z.string(), z.string()])),
});

export function normalizeTextingConversationId(rawId: string): string {
  return rawId.trim();
}

function normalizeIdList(ids: readonly string[]): string[] {
  const unique = new Set<string>();
  for (const id of ids) {
    const normalized = normalizeTextingConversationId(id);
    if (!normalized) continue;
    unique.add(normalized);
  }
  return [...unique].sort();
}

function defaultContactsOnboarding(): ContactsOnboardingState {
  return {
    skipped: false,
    lastStatus: "not_determined",
    promptedAtIso: null,
  };
}

function defaultSyncSettings(): SyncSettingsState {
  return {
    mode: "live",
    backfillDays: MAX_BACKFILL_DAYS,
    localCapturePaused: false,
  };
}

function defaultLocalFilterPolicy(): LocalFilterPolicyState {
  return {
    filterMode: "opt_out",
    excludedIds: [],
    includedIds: [],
    attachmentsEnabledIds: [],
    attachmentsDisabledIds: [],
  };
}

function defaultRuntimeActivity(): RuntimeActivityState {
  return {
    lastSeenAtIso: null,
    offlineSinceIso: null,
    offlineNudgeNotifiedForSinceIso: null,
  };
}

export class TextingPrefsStore {
  private readonly store: EncryptedConnectorStore;
  private readonly now: () => number;

  constructor(options: { store: EncryptedConnectorStore; now?: () => number }) {
    this.store = options.store;
    this.now = options.now ?? (() => Date.now());
  }

  private readJson<T>(
    namespace: string,
    key: string,
    schema: z.ZodType<T>,
    fallback: () => T,
  ): T {
    if (this.store.isClosed()) {
      return fallback();
    }
    const raw = this.store.getProviderState(namespace, key);
    if (!raw) {
      return fallback();
    }
    try {
      const parsed = schema.safeParse(JSON.parse(raw));
      return parsed.success ? parsed.data : fallback();
    } catch {
      return fallback();
    }
  }

  private writeJson(namespace: string, key: string, value: unknown): void {
    this.store.setProviderState(namespace, key, JSON.stringify(value), this.now());
  }

  getContactsOnboarding(): ContactsOnboardingState {
    return this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      CONTACTS_ONBOARDING_KEY,
      ContactsOnboardingStateSchema,
      defaultContactsOnboarding,
    );
  }

  setContactsOnboarding(partial: {
    skipped?: boolean;
    lastStatus?: ContactsPermissionStatus;
    promptedAtIso?: string | null;
  }): ContactsOnboardingState {
    const current = this.getContactsOnboarding();
    const next: ContactsOnboardingState = {
      skipped: partial.skipped ?? current.skipped,
      lastStatus: partial.lastStatus ?? current.lastStatus,
      promptedAtIso:
        partial.promptedAtIso !== undefined ? partial.promptedAtIso : current.promptedAtIso,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, CONTACTS_ONBOARDING_KEY, next);
    return next;
  }

  getContactsSnapshotHash(): string | null {
    if (this.store.isClosed()) return null;
    const raw = this.store.getProviderState(TXT_APP_PREFS_NAMESPACE, CONTACTS_SNAPSHOT_HASH_KEY);
    if (!raw) return null;
    try {
      const parsed = JSON.parse(raw) as unknown;
      return typeof parsed === "string" && parsed.length > 0 ? parsed : null;
    } catch {
      return null;
    }
  }

  setContactsSnapshotHash(hash: string | null): void {
    if (this.store.isClosed()) return;
    this.writeJson(TXT_APP_PREFS_NAMESPACE, CONTACTS_SNAPSHOT_HASH_KEY, hash ?? "");
  }

  getPendingJoinRowIds(): number[] {
    return this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      PENDING_JOIN_ROW_IDS_KEY,
      PendingJoinRowIdsSchema,
      () => [],
    );
  }

  setPendingJoinRowIds(rowIds: Iterable<number>): number[] {
    const unique = new Set<number>();
    for (const rowId of rowIds) {
      if (Number.isInteger(rowId) && rowId > 0) {
        unique.add(rowId);
      }
    }
    const next = [...unique].sort((a, b) => a - b).slice(-MAX_PENDING_JOIN_ROW_IDS);
    if (!this.store.isClosed()) {
      this.writeJson(TXT_APP_PREFS_NAMESPACE, PENDING_JOIN_ROW_IDS_KEY, next);
    }
    return next;
  }

  getTailMutationKeys(): Array<[number, string]> {
    return this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      TAIL_MUTATION_KEYS_KEY,
      TailMutationKeysSchema,
      () => [],
    );
  }

  setTailMutationKeys(
    entries: ReadonlyMap<number, string> | ReadonlyArray<readonly [number, string]>,
  ): Array<[number, string]> {
    const list = Array.isArray(entries) ? entries : [...entries.entries()];
    const dedup = new Map<number, string>();
    for (const [rowId, mutKey] of list) {
      if (!Number.isInteger(rowId) || rowId <= 0 || typeof mutKey !== "string" || !mutKey) {
        continue;
      }
      dedup.delete(rowId);
      dedup.set(rowId, mutKey);
    }
    const unmutated: Array<[number, string]> = [];
    const mutated: Array<[number, string]> = [];
    for (const pair of dedup.entries()) {
      if (pair[1] === "0:0") {
        unmutated.push(pair);
      } else {
        mutated.push(pair);
      }
    }
    const keptMutated = mutated.slice(-MAX_TAIL_MUTATION_KEYS);
    const remainingSlots = Math.max(0, MAX_TAIL_MUTATION_KEYS - keptMutated.length);
    const keptUnmutated = remainingSlots > 0 ? unmutated.slice(-remainingSlots) : [];
    const bounded = [...keptUnmutated, ...keptMutated];
    if (!this.store.isClosed()) {
      this.writeJson(TXT_APP_PREFS_NAMESPACE, TAIL_MUTATION_KEYS_KEY, bounded);
    }
    return bounded;
  }

  getEmittedMetadataCache(): {
    transitionCounter: number;
    profileSourceEventIds: string[];
    conversationSourceEventIds: Array<[string, string]>;
  } {
    const raw = this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      EMITTED_METADATA_CACHE_KEY,
      EmittedMetadataCacheSchema,
      () => ({
        transitionCounter: 0,
        profileSourceEventIds: [],
        conversationSourceEventIds: [],
      }),
    );
    return {
      transitionCounter: raw.transitionCounter ?? 0,
      profileSourceEventIds: raw.profileSourceEventIds,
      conversationSourceEventIds: raw.conversationSourceEventIds,
    };
  }

  setEmittedMetadataCache(input: {
    transitionCounter?: number;
    profileSourceEventIds: Iterable<string>;
    conversationSourceEventIds: ReadonlyMap<string, string>;
  }): void {
    if (this.store.isClosed()) return;
    const transitionCounter =
      input.transitionCounter !== undefined
        ? Math.max(0, Math.trunc(input.transitionCounter))
        : this.getEmittedMetadataCache().transitionCounter;
    const profiles = Array.from(new Set(input.profileSourceEventIds)).slice(-32);
    const convEntries = [...input.conversationSourceEventIds.entries()].slice(
      -MAX_CHAT_CATALOG_ENTRIES,
    );
    this.writeJson(TXT_APP_PREFS_NAMESPACE, EMITTED_METADATA_CACHE_KEY, {
      transitionCounter,
      profileSourceEventIds: profiles,
      conversationSourceEventIds: convEntries,
    });
  }

  getSyncSettings(): SyncSettingsState {
    return this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      SYNC_SETTINGS_KEY,
      SyncSettingsStateSchema,
      defaultSyncSettings,
    );
  }

  setSyncSettings(partial: Partial<SyncSettingsState>): SyncSettingsState {
    const current = this.getSyncSettings();
    const rawDays = partial.backfillDays ?? current.backfillDays;
    if (
      !Number.isInteger(rawDays) ||
      rawDays < MIN_BACKFILL_DAYS ||
      rawDays > MAX_BACKFILL_DAYS
    ) {
      throw new Error(
        `backfillDays must be an integer between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS}.`,
      );
    }
    const next: SyncSettingsState = {
      mode: partial.mode ?? current.mode,
      backfillDays: rawDays,
      localCapturePaused: partial.localCapturePaused ?? current.localCapturePaused,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, SYNC_SETTINGS_KEY, next);
    return next;
  }

  getLocalFilterPolicy(): LocalFilterPolicyState {
    const raw = this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      LOCAL_FILTER_POLICY_KEY,
      LocalFilterPolicyStateSchema,
      defaultLocalFilterPolicy,
    );
    return {
      filterMode: raw.filterMode,
      excludedIds: normalizeIdList(raw.excludedIds),
      includedIds: normalizeIdList(raw.includedIds),
      attachmentsEnabledIds: normalizeIdList(raw.attachmentsEnabledIds),
      attachmentsDisabledIds: normalizeIdList(raw.attachmentsDisabledIds ?? []),
    };
  }

  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): LocalFilterPolicyState {
    const current = this.getLocalFilterPolicy();
    const next: LocalFilterPolicyState = {
      ...current,
      filterMode,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatExcluded(conversationExternalId: string, excluded: boolean): LocalFilterPolicyState {
    const normalized = normalizeTextingConversationId(conversationExternalId);
    if (!normalized) {
      throw new Error("Invalid conversation externalId.");
    }
    const current = this.getLocalFilterPolicy();
    const excludedSet = new Set(current.excludedIds);
    const includedSet = new Set(current.includedIds);
    const attachmentsSet = new Set(current.attachmentsEnabledIds);

    if (excluded) {
      excludedSet.add(normalized);
      includedSet.delete(normalized);
      attachmentsSet.delete(normalized);
    } else {
      excludedSet.delete(normalized);
      if (current.filterMode === "opt_in") {
        includedSet.add(normalized);
      }
    }

    const next: LocalFilterPolicyState = {
      filterMode: current.filterMode,
      excludedIds: [...excludedSet].sort(),
      includedIds: [...includedSet].sort(),
      attachmentsEnabledIds: [...attachmentsSet].sort(),
      attachmentsDisabledIds: current.attachmentsDisabledIds,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatIncluded(conversationExternalId: string, included: boolean): LocalFilterPolicyState {
    return this.setChatExcluded(conversationExternalId, !included);
  }

  setChatAttachmentsEnabled(
    conversationExternalId: string,
    enabled: boolean,
  ): LocalFilterPolicyState {
    const normalized = normalizeTextingConversationId(conversationExternalId);
    if (!normalized) {
      throw new Error("Invalid conversation externalId.");
    }
    const current = this.getLocalFilterPolicy();
    const attachmentsSet = new Set(current.attachmentsEnabledIds);
    const disabledSet = new Set(current.attachmentsDisabledIds);
    if (enabled) {
      attachmentsSet.add(normalized);
      disabledSet.delete(normalized);
    } else {
      attachmentsSet.delete(normalized);
      disabledSet.add(normalized);
    }
    const next: LocalFilterPolicyState = {
      ...current,
      attachmentsEnabledIds: [...attachmentsSet].sort(),
      attachmentsDisabledIds: [...disabledSet].sort(),
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  getRuntimeActivity(): RuntimeActivityState {
    return this.readJson(
      TXT_APP_PREFS_NAMESPACE,
      RUNTIME_ACTIVITY_KEY,
      RuntimeActivityStateSchema,
      defaultRuntimeActivity,
    );
  }

  recordLastSeen(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    const next: RuntimeActivityState = {
      ...current,
      lastSeenAtIso: atIso,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markConnected(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const next: RuntimeActivityState = {
      lastSeenAtIso: atIso,
      offlineSinceIso: null,
      offlineNudgeNotifiedForSinceIso: null,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markOfflineIfUnset(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    if (current.offlineSinceIso) {
      return current;
    }
    const next: RuntimeActivityState = {
      ...current,
      offlineSinceIso: atIso,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markOfflineNudgeNotified(sinceIso: string): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    const next: RuntimeActivityState = {
      ...current,
      offlineNudgeNotifiedForSinceIso: sinceIso,
    };
    this.writeJson(TXT_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  listChatCatalog(): ChatCatalogEntry[] {
    const entries = this.readJson(
      TXT_CHAT_CATALOG_NAMESPACE,
      CHAT_CATALOG_KEY,
      ChatCatalogListSchema,
      () => [],
    );
    return [...entries].sort(
      (a, b) => Date.parse(b.lastActivityIso) - Date.parse(a.lastActivityIso),
    );
  }

  upsertChatCatalogEntries(
    incoming: ReadonlyArray<{
      externalId: string;
      type: "direct" | "group";
      title?: string | null;
      lastActivityIso?: string;
    }>,
    options: { overwriteTitle?: boolean } = {},
  ): ChatCatalogEntry[] {
    if (incoming.length === 0 || this.store.isClosed()) {
      return this.listChatCatalog();
    }

    const byId = new Map<string, ChatCatalogEntry>();
    for (const existing of this.listChatCatalog()) {
      byId.set(existing.externalId, existing);
    }

    const fallbackIso = new Date(this.now()).toISOString();
    let changed = false;

    for (const item of incoming) {
      const normalizedId = normalizeTextingConversationId(item.externalId);
      if (!normalizedId) continue;

      const cleanTitle =
        typeof item.title === "string" && item.title.trim().length > 0
          ? item.title.trim().slice(0, 512)
          : null;
      const activityIso = item.lastActivityIso ?? fallbackIso;
      const prev = byId.get(normalizedId);
      if (!prev) {
        byId.set(normalizedId, {
          externalId: normalizedId,
          type: item.type,
          title: cleanTitle,
          lastActivityIso: activityIso,
        });
        changed = true;
      } else {
        const nextTitle = options.overwriteTitle
          ? (cleanTitle ?? prev.title)
          : (cleanTitle ?? prev.title);
        const prevMs = Date.parse(prev.lastActivityIso);
        const nextMs = Date.parse(activityIso);
        const nextActivityIso =
          Number.isFinite(nextMs) && (!Number.isFinite(prevMs) || nextMs > prevMs)
            ? activityIso
            : prev.lastActivityIso;
        if (
          nextTitle !== prev.title ||
          nextActivityIso !== prev.lastActivityIso ||
          item.type !== prev.type
        ) {
          byId.set(normalizedId, {
            externalId: normalizedId,
            type: item.type,
            title: nextTitle,
            lastActivityIso: nextActivityIso,
          });
          changed = true;
        }
      }
    }

    if (!changed) {
      return this.listChatCatalog();
    }

    const sorted = [...byId.values()]
      .sort((a, b) => Date.parse(b.lastActivityIso) - Date.parse(a.lastActivityIso))
      .slice(0, MAX_CHAT_CATALOG_ENTRIES);
    this.writeJson(TXT_CHAT_CATALOG_NAMESPACE, CHAT_CATALOG_KEY, sorted);
    return sorted;
  }
}
