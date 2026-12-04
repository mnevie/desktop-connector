import type { ContactsLookupPort } from "./contacts/contacts-adapter.js";
import type { SyncWindowConfig } from "./mapper/texting-to-ingest.js";
import type { FullDiskAccessProbeResult } from "./reader/chat-db-reader.js";
import type { VerifySchemaOptions } from "./reader/schema-guard.js";

export type ContactsPermissionStatus =
  | "authorized"
  | "denied"
  | "restricted"
  | "not_determined"
  | "skipped"
  | "unavailable";

export type FdaStatus =
  | "granted"
  | "full_disk_access_denied"
  | "chat_db_not_found"
  | "chat_db_invalid"
  | "database_busy"
  | "database_corrupt"
  | "unknown";

export interface SyncSettingsState {
  mode: "live" | "backfill";
  backfillDays: number;
  localCapturePaused: boolean;
}

export interface ContactsOnboardingState {
  skipped: boolean;
  lastStatus: ContactsPermissionStatus;
  promptedAtIso: string | null;
}

export interface AppleMessagesConfig {
  autoStartSync?: boolean;
  watchChatDb?: boolean;
  chatDbPath?: string;
  attachmentsRootDir?: string;
  syncWindow?: SyncWindowConfig;
  pollIntervalMs?: number;
  resyncIntervalMs?: number;
  watchDebounceMs?: number;
  fdaReprobeIntervalMs?: number;
  contactsAdapter?: ContactsLookupPort;
  checkFullDiskAccessImpl?: (dbPath: string) => FullDiskAccessProbeResult;
  schemaOptions?: VerifySchemaOptions;
  now?: () => number;
}
