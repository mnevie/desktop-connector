import type { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { z } from "zod";
import { normalizeGoogleMessagesConversationId } from "../mapper/gmessages-to-ingest.js";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  type GoogleMessagesConversationType,
  type SyncSettingsState,
} from "../types.js";

export const GMESSAGES_PREFS_NAMESPACE = "gmessages_prefs" as const;
export const GMESSAGES_CHAT_CATALOG_NAMESPACE = "gmessages_chat_catalog" as const;

export const SYNC_SETTINGS_KEY = "sync_settings" as const;
export const LOCAL_FILTER_POLICY_KEY = "local_filter_policy" as const;
export const RUNTIME_ACTIVITY_KEY = "runtime_activity" as const;
export const CHAT_CATALOG_KEY = "chats_v1" as const;

export const MAX_CHAT_CATALOG_ENTRIES = 2_000;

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

function normalizeConversationIdList(ids: readonly string[]): string[] {
  const unique = new Set<string>();
  for (const id of ids) {
    const normalized = normalizeGoogleMessagesConversationId(id);
    if (normalized) {
      unique.add(normalized);
    }
  }
  return [...unique].sort();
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
  };
}

export class GoogleMessagesPrefsStore {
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

  getSyncSettings(): SyncSettingsState {
    return this.readJson(
      GMESSAGES_PREFS_NAMESPACE,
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
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, SYNC_SETTINGS_KEY, next);
    return next;
  }

  getLocalFilterPolicy(): LocalFilterPolicyState {
    const raw = this.readJson(
      GMESSAGES_PREFS_NAMESPACE,
      LOCAL_FILTER_POLICY_KEY,
      LocalFilterPolicyStateSchema,
      defaultLocalFilterPolicy,
    );
    return {
      filterMode: raw.filterMode,
      excludedIds: normalizeConversationIdList(raw.excludedIds),
      includedIds: normalizeConversationIdList(raw.includedIds),
      attachmentsEnabledIds: normalizeConversationIdList(raw.attachmentsEnabledIds),
      attachmentsDisabledIds: normalizeConversationIdList(raw.attachmentsDisabledIds ?? []),
    };
  }

  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): LocalFilterPolicyState {
    const current = this.getLocalFilterPolicy();
    const next: LocalFilterPolicyState = {
      ...current,
      filterMode,
    };
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatExcluded(externalId: string, excluded: boolean): LocalFilterPolicyState {
    const normalized = normalizeGoogleMessagesConversationId(externalId);
    if (!normalized) {
      throw new Error("Invalid Google Messages conversation ID.");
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
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatAttachmentsEnabled(externalId: string, enabled: boolean): LocalFilterPolicyState {
    const normalized = normalizeGoogleMessagesConversationId(externalId);
    if (!normalized) {
      throw new Error("Invalid Google Messages conversation ID.");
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
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  getRuntimeActivity(): RuntimeActivityState {
    return this.readJson(
      GMESSAGES_PREFS_NAMESPACE,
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
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markConnected(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const next: RuntimeActivityState = {
      lastSeenAtIso: atIso,
      offlineSinceIso: null,
    };
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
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
    this.writeJson(GMESSAGES_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  listChatCatalog(): ChatCatalogEntry[] {
    const entries = this.readJson(
      GMESSAGES_CHAT_CATALOG_NAMESPACE,
      CHAT_CATALOG_KEY,
      ChatCatalogListSchema,
      () => [],
    );
    return [...entries].sort((a, b) => Date.parse(b.lastActivityIso) - Date.parse(a.lastActivityIso));
  }

  upsertChatCatalogEntries(
    incoming: ReadonlyArray<{
      externalId: string;
      type?: GoogleMessagesConversationType;
      title?: string | null;
      lastActivityIso?: string;
    }>,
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
      const normalizedId = normalizeGoogleMessagesConversationId(item.externalId);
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
          type: item.type ?? "direct",
          title: cleanTitle,
          lastActivityIso: activityIso,
        });
        changed = true;
      } else {
        const nextType = item.type ?? prev.type;
        const nextTitle = cleanTitle ?? prev.title;
        const prevMs = Date.parse(prev.lastActivityIso);
        const nextMs = Date.parse(activityIso);
        const nextActivityIso =
          Number.isFinite(nextMs) && (!Number.isFinite(prevMs) || nextMs > prevMs)
            ? activityIso
            : prev.lastActivityIso;
        if (
          nextTitle !== prev.title ||
          nextActivityIso !== prev.lastActivityIso ||
          nextType !== prev.type
        ) {
          byId.set(normalizedId, {
            externalId: normalizedId,
            type: nextType,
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
    this.writeJson(GMESSAGES_CHAT_CATALOG_NAMESPACE, CHAT_CATALOG_KEY, sorted);
    return sorted;
  }
}
