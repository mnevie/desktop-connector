import type {
  ConnectorSnapshot,
  ConnectorStatus,
  ConnectorUiView,
  UiActionButton,
  UiBlock,
  UiSection,
} from "@mnevie/connector-core";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
} from "./mapper/texting-to-ingest.js";
import type { ChatDbSchemaFamily } from "./reader/schema-guard.js";
import type {
  ContactsPermissionStatus,
  FdaStatus,
  SyncSettingsState,
} from "./types.js";

export interface AppleMessagesUiStateInput {
  status: ConnectorStatus;
  unavailableReason: string | null;
  started: boolean;
  fdaStatus: FdaStatus;
  schemaSupported: boolean;
  schemaFamily: ChatDbSchemaFamily | null;
  schemaErrorReason: string | null;
  contactsStatus: ContactsPermissionStatus;
  contactsSkipped: boolean;
  contactsCount: number;
  syncSettings: SyncSettingsState;
  filterMode: "opt_out" | "opt_in";
  chatsCount: number;
  emittedEventsCount: number;
  accountLabel: string | null;
  lastSeenAtIso: string | null;
  offlineSinceIso: string | null;
  offlineNudgeActive: boolean;
  lastError: string | null;
}

function formatFdaLabel(status: FdaStatus): string {
  switch (status) {
    case "granted":
      return "Granted";
    case "full_disk_access_denied":
      return "Full Disk Access Denied";
    case "chat_db_not_found":
      return "Messages DB Not Found";
    case "chat_db_invalid":
      return "Messages DB Invalid";
    case "database_busy":
      return "Messages DB Busy";
    case "database_corrupt":
      return "Messages DB Corrupt";
    case "unknown":
    default:
      return "Not Checked";
  }
}

function formatContactsLabel(status: ContactsPermissionStatus, skipped: boolean): string {
  if (skipped || status === "skipped") {
    return "Skipped (Handle-only)";
  }
  switch (status) {
    case "authorized":
      return "Authorized";
    case "denied":
      return "Denied";
    case "restricted":
      return "Restricted";
    case "unavailable":
      return "Unavailable";
    case "not_determined":
    default:
      return "Not Requested";
  }
}

export function deriveAppleMessagesStatusLabel(input: AppleMessagesUiStateInput): string {
  if (input.status === "unavailable") {
    return "Unavailable";
  }
  if (!input.schemaSupported) {
    return "Schema Unsupported";
  }
  if (input.status === "paused" || input.syncSettings.localCapturePaused) {
    return "Paused";
  }
  if (input.fdaStatus === "full_disk_access_denied") {
    return "Needs Full Disk Access";
  }
  if (input.fdaStatus === "chat_db_not_found") {
    return "Messages DB Not Found";
  }
  if (input.fdaStatus === "database_corrupt" || input.fdaStatus === "chat_db_invalid") {
    return "Messages DB Error";
  }
  if (input.fdaStatus === "database_busy") {
    return "Messages DB Busy";
  }
  if (input.status === "connected") {
    return "Connected";
  }
  if (input.status === "requires_reconnect") {
    return "Needs Attention";
  }
  return input.started ? "Ready" : "Disconnected";
}

function buildStatusBanners(input: AppleMessagesUiStateInput): UiBlock[] {
  const banners: UiBlock[] = [];

  if (input.status === "unavailable") {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Apple Messages is only available on macOS",
      body: input.unavailableReason ?? "Run Messaging Connector on a Mac to read the local Messages database.",
    });
    return banners;
  }

  if (!input.schemaSupported) {
    banners.push({
      type: "banner",
      tone: "error",
      title: "Unsupported Messages database schema",
      body:
        input.schemaErrorReason ??
        "The local Messages database schema does not match a supported macOS release.",
      actions: [
        {
          actionId: "probe_fda",
          label: "Re-check Database",
          variant: "secondary",
        },
      ],
    });
  } else if (input.fdaStatus === "full_disk_access_denied") {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Full Disk Access required",
      body: "Grant Full Disk Access to Messaging Connector in System Settings so it can read the local Messages database.",
      actions: [
        {
          actionId: "open_fda_settings",
          label: "Open Privacy Settings",
          variant: "primary",
        },
        {
          actionId: "probe_fda",
          label: "Check Access Now",
          variant: "secondary",
        },
      ],
    });
  } else if (
    input.fdaStatus === "chat_db_not_found" ||
    input.fdaStatus === "chat_db_invalid" ||
    input.fdaStatus === "database_busy" ||
    input.fdaStatus === "database_corrupt"
  ) {
    banners.push({
      type: "banner",
      tone: input.fdaStatus === "database_busy" ? "warn" : "error",
      title: formatFdaLabel(input.fdaStatus),
      body:
        input.fdaStatus === "chat_db_not_found"
          ? "Messages.app database was not found at the configured path. Open Messages on this Mac or verify the configured path."
          : "Could not open the local Messages database cleanly.",
      actions: [
        {
          actionId: "probe_fda",
          label: "Retry Database Check",
          variant: "primary",
        },
      ],
    });
  }

  if (input.syncSettings.localCapturePaused) {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Apple Messages capture is paused",
      body: "New messages are not being read until you resume capture.",
      actions: [
        {
          actionId: "resume",
          label: "Resume Capture",
          variant: "primary",
        },
      ],
    });
  }

  if (
    !input.contactsSkipped &&
    input.contactsStatus !== "authorized" &&
    input.contactsStatus !== "unavailable"
  ) {
    banners.push({
      type: "banner",
      tone: "info",
      title: "Optional: Connect Apple Contacts",
      body: "Allow Contacts access to enrich phone numbers and email handles with display names.",
      actions: [
        {
          actionId: "request_contacts",
          label: "Allow Contacts",
          variant: "primary",
        },
        {
          actionId: "open_contacts_settings",
          label: "Contacts Settings",
          variant: "secondary",
        },
        {
          actionId: "skip_contacts",
          label: "Skip for Now",
          variant: "secondary",
        },
      ],
    });
  }

  if (input.offlineNudgeActive && input.offlineSinceIso) {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Apple Messages inactive for over 24 hours",
      body: `Capture has been offline since ${input.offlineSinceIso}. Check Full Disk Access and capture status.`,
    });
  }

  if (
    input.lastError &&
    input.lastError !== input.fdaStatus &&
    input.lastError !== "chat_db_busy" &&
    input.lastError !== "chat_db_corrupt" &&
    input.lastError !== "schema_unsupported"
  ) {
    banners.push({
      type: "banner",
      tone: "error",
      title: "Recent error",
      body: input.lastError,
    });
  }

  return banners;
}

function buildOnboardingSteps(input: AppleMessagesUiStateInput): UiBlock {
  const fdaDone = input.fdaStatus === "granted" && input.schemaSupported;
  const fdaBlocked =
    input.fdaStatus === "full_disk_access_denied" ||
    input.fdaStatus === "database_corrupt" ||
    input.fdaStatus === "chat_db_invalid" ||
    !input.schemaSupported;

  const contactsDone = input.contactsStatus === "authorized" || input.contactsSkipped;
  const syncDone = input.status === "connected" && fdaDone;

  return {
    type: "steps",
    items: [
      {
        id: "fda",
        title: "1. Grant Full Disk Access",
        description: "Allow read-only access to the local Apple Messages database.",
        status: fdaDone ? "done" : fdaBlocked ? "blocked" : "current",
        ...(fdaDone
          ? {}
          : {
              actions: [
                {
                  actionId: "open_fda_settings",
                  label: "Open Privacy Settings",
                  variant: "primary" as const,
                },
                {
                  actionId: "probe_fda",
                  label: "Verify Access",
                  variant: "secondary" as const,
                },
              ],
            }),
      },
      {
        id: "contacts",
        title: "2. Contacts Name Resolution (Optional)",
        description: "Match phone numbers and email handles against Apple Contacts.",
        status: contactsDone ? "done" : fdaDone ? "current" : "pending",
        ...(contactsDone
          ? {}
          : {
              actions: [
                {
                  actionId: "request_contacts",
                  label: "Allow Contacts",
                  variant: "secondary" as const,
                },
                {
                  actionId: "skip_contacts",
                  label: "Skip",
                  variant: "secondary" as const,
                },
              ],
            }),
      },
      {
        id: "sync",
        title: "3. Local Messages Stream",
        description: "Read new messages, edits, unsends, and tapbacks in real time.",
        status: syncDone
          ? "done"
          : input.syncSettings.localCapturePaused
            ? "blocked"
            : fdaDone
              ? "current"
              : "pending",
      },
    ],
  };
}

export function buildAppleMessagesConnectorSnapshot(
  input: AppleMessagesUiStateInput,
): ConnectorSnapshot {
  const statusLabel = deriveAppleMessagesStatusLabel(input);
  const syncModeLabel =
    input.syncSettings.mode === "backfill"
      ? `Backfill (${input.syncSettings.backfillDays}d)`
      : "Live only";

  let primaryAction: UiActionButton | undefined;
  let secondaryAction: UiActionButton | undefined;

  if (input.status !== "unavailable") {
    if (input.fdaStatus !== "granted" || !input.schemaSupported) {
      primaryAction = {
        actionId: "probe_fda",
        label: "Check Access",
        variant: "primary",
      };
      secondaryAction = {
        actionId: "open_fda_settings",
        label: "Privacy Settings",
        variant: "secondary",
      };
    } else if (input.syncSettings.localCapturePaused) {
      primaryAction = {
        actionId: "resume",
        label: "Resume",
        variant: "primary",
      };
      secondaryAction = {
        actionId: "refresh_chats",
        label: "Refresh Chats",
        variant: "secondary",
      };
    } else {
      primaryAction = {
        actionId: "sync_now",
        label: "Sync Now",
        variant: "secondary",
      };
      secondaryAction = {
        actionId: "pause",
        label: "Pause",
        variant: "secondary",
      };
    }
  }

  const controlActions: UiActionButton[] =
    input.status === "unavailable"
      ? []
      : [
          {
            actionId: "sync_now",
            label: "Sync Now",
            variant: "secondary",
            disabled: input.fdaStatus !== "granted" || !input.schemaSupported,
          },
          {
            actionId: "resync_now",
            label: "Check Edits & Tapbacks",
            variant: "secondary",
            disabled: input.fdaStatus !== "granted" || !input.schemaSupported,
          },
          {
            actionId: "refresh_chats",
            label: "Refresh Chat List",
            variant: "secondary",
            disabled: input.fdaStatus !== "granted" || !input.schemaSupported,
          },
          input.syncSettings.localCapturePaused
            ? {
                actionId: "resume",
                label: "Resume Capture",
                variant: "primary",
              }
            : {
                actionId: "pause",
                label: "Pause Capture",
                variant: "secondary",
              },
        ];

  const banners = buildStatusBanners(input);
  const statusBlocks: UiBlock[] = [
    ...banners,
    buildOnboardingSteps(input),
    {
      type: "metrics",
      items: [
        { label: "Full Disk Access", value: formatFdaLabel(input.fdaStatus) },
        { label: "Database Schema", value: input.schemaFamily ?? (input.schemaSupported ? "Unknown" : "Unsupported") },
        { label: "Account", value: input.accountLabel ?? "Local Messages" },
        { label: "Cataloged Chats", value: String(input.chatsCount) },
        { label: "Filter Mode", value: input.filterMode === "opt_in" ? "Opt-In" : "Opt-Out" },
        { label: "Emitted Events", value: String(input.emittedEventsCount) },
        { label: "Last Activity", value: input.lastSeenAtIso ?? "Never" },
      ],
    },
  ];
  if (controlActions.length > 0) {
    statusBlocks.push({
      type: "actions",
      items: controlActions,
    });
  }

  const sections: UiSection[] = [
    {
      id: "status",
      title: "Apple Messages Source",
      description: "Read-only local chat database access, permissions, and live capture controls.",
      blocks: statusBlocks,
    },
    {
      id: "sync-window",
      title: "Sync Window & Catch-Up",
      description: "Choose whether to capture only new messages or backfill up to 7 recent days.",
      blocks: [
        {
          type: "metrics",
          items: [
            { label: "Current Mode", value: syncModeLabel },
            {
              label: "Capture State",
              value: input.syncSettings.localCapturePaused ? "Paused" : "Active",
            },
          ],
        },
        {
          type: "form",
          actionId: "set_sync_settings",
          submitLabel: "Apply Sync Settings",
          fields: [
            {
              name: "mode",
              label: "Sync Mode",
              type: "select",
              value: input.syncSettings.mode,
              options: [
                { label: "Live only (from now)", value: "live" },
                { label: "Backfill recent history", value: "backfill" },
              ],
              required: true,
            },
            {
              name: "backfillDays",
              label: "Backfill Window (Days)",
              type: "number",
              value: input.syncSettings.backfillDays,
              min: MIN_BACKFILL_DAYS,
              max: MAX_BACKFILL_DAYS,
              required: true,
            },
          ],
        },
      ],
    },
    {
      id: "contacts",
      title: "Apple Contacts Enrichment",
      description: "Optional read-only lookup to resolve phone numbers and emails to contact names.",
      blocks: [
        {
          type: "metrics",
          items: [
            {
              label: "Contacts Permission",
              value: formatContactsLabel(input.contactsStatus, input.contactsSkipped),
            },
            { label: "Loaded Contacts", value: String(input.contactsCount) },
          ],
        },
        {
          type: "actions",
          items: [
            {
              actionId: "request_contacts",
              label: "Request Contacts Access",
              variant: "primary",
            },
            {
              actionId: "refresh_contacts",
              label: "Refresh Contacts",
              variant: "secondary",
            },
            {
              actionId: "open_contacts_settings",
              label: "Open Contacts Settings",
              variant: "secondary",
            },
            {
              actionId: "skip_contacts",
              label: "Skip Contacts",
              variant: "secondary",
            },
          ],
        },
      ],
    },
  ];

  const uiView: ConnectorUiView = {
    overviewCard: {
      metrics: [
        { label: "Chats", value: String(input.chatsCount) },
        { label: "Sync", value: syncModeLabel },
        { label: "Contacts", value: formatContactsLabel(input.contactsStatus, input.contactsSkipped) },
      ],
      ...(primaryAction ? { primaryAction } : {}),
      ...(secondaryAction ? { secondaryAction } : {}),
    },
    sections,
  };

  return {
    status: input.status,
    statusLabel,
    lastSeenAtIso: input.lastSeenAtIso,
    unavailableReason: input.unavailableReason,
    uiView,
  };
}
