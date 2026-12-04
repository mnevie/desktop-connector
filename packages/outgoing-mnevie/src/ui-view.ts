import type { AuthState } from "@mnevie/connector-kit/storage";
import type {
  ConnectorSnapshot,
  ConnectorStatus,
  ConnectorUiView,
  UiActionButton,
  UiBlock,
  UiSection,
} from "@mnevie/connector-core";

export interface MnevieSourceUiSummary {
  id: string;
  displayName: string;
  kind: string;
  mode: "shared" | "dedicated";
  status: ConnectorStatus;
  installationId: string | null;
  generation: number;
  queuedEvents: number;
  queueAgeSec: number;
}

export interface MnevieUiStateInput {
  status: ConnectorStatus;
  authState: AuthState;
  installationId: string | null;
  generation: number;
  queuedEvents: number;
  queueAgeSec: number;
  lastSeenAtIso: string | null;
  lastPolicySyncAtIso: string | null;
  lastError: string | null;
  wiped: boolean;
  takeoverDisplaced: boolean;
  updateRequiredMinVersion: string | null;
  capturePaused: boolean;
  localPaused: boolean;
  baseUrl: string;
  authBaseUrl: string;
  oauthClientId: string;
  sources: readonly MnevieSourceUiSummary[];
}

function formatAuthStateLabel(authState: AuthState, takeoverDisplaced: boolean): string {
  if (takeoverDisplaced || authState === "takeover_displaced") {
    return "Displaced by another device";
  }
  switch (authState) {
    case "authenticated":
      return "Signed in";
    case "requires_reconnect":
      return "Reconnect required";
    case "revoked":
      return "Revoked";
    case "signed_out":
    default:
      return "Signed out";
  }
}

export function deriveMnevieStatusLabel(input: MnevieUiStateInput): string {
  if (input.status === "update_required") {
    return input.updateRequiredMinVersion
      ? `Update required (>= ${input.updateRequiredMinVersion})`
      : "Update required";
  }
  if (input.takeoverDisplaced || input.status === "takeover_displaced") {
    return "Active elsewhere";
  }
  if (input.status === "requires_reconnect") {
    return "Reconnect required";
  }
  if (input.status === "paused") {
    return input.localPaused ? "Paused" : "Paused by policy";
  }
  if (input.status === "reconnecting") {
    return "Reconnecting";
  }
  if (input.status === "connecting") {
    return "Connecting";
  }
  if (input.status === "connected") {
    return "Connected";
  }
  return input.authState === "signed_out" ? "Sign in required" : "Disconnected";
}

function buildStatusBanners(input: MnevieUiStateInput): UiBlock[] {
  const banners: UiBlock[] = [];

  if (input.status === "update_required") {
    banners.push({
      type: "banner",
      tone: "error",
      title: "Connector update required",
      body: input.updateRequiredMinVersion
        ? `Please update Messaging Connector to version ${input.updateRequiredMinVersion} or newer to resume uploads.`
        : "Please update Messaging Connector to resume uploads.",
    });
  } else if (input.takeoverDisplaced || input.status === "takeover_displaced") {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Mnevie connection active on another computer",
      body: "Local Mnevie installation state was wiped because another device took over.",
      actions: [
        {
          actionId: "takeover",
          label: "Take Over Here",
          variant: "primary",
        },
      ],
    });
  } else if (input.status === "requires_reconnect" || input.authState === "requires_reconnect") {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Mnevie sign-in expired",
      body: "Sign in again to resume syncing queued events.",
      actions: [
        {
          actionId: "sign_in",
          label: "Reconnect Mnevie",
          variant: "primary",
        },
      ],
    });
  } else if (input.authState === "signed_out") {
    banners.push({
      type: "banner",
      tone: "info",
      title: "Sign in to Mnevie",
      body: "Incoming events remain queued in encrypted local storage until you sign in.",
      actions: [
        {
          actionId: "sign_in",
          label: "Sign In",
          variant: "primary",
        },
      ],
    });
  }

  if (input.capturePaused && input.status !== "takeover_displaced") {
    banners.push({
      type: "banner",
      tone: "warn",
      title: "Capture paused by Mnevie policy",
      body: "Your Mnevie account policy currently has capture disabled.",
      actions: [
        {
          actionId: "refresh_policy",
          label: "Refresh Policy",
          variant: "secondary",
        },
      ],
    });
  }

  if (input.lastError && !input.takeoverDisplaced) {
    banners.push({
      type: "banner",
      tone: "error",
      title: "Last error",
      body: input.lastError,
    });
  }

  return banners;
}

export function buildMnevieConnectorSnapshot(input: MnevieUiStateInput): ConnectorSnapshot {
  const statusLabel = deriveMnevieStatusLabel(input);
  const authLabel = formatAuthStateLabel(input.authState, input.takeoverDisplaced);

  let primaryAction: UiActionButton;
  let secondaryAction: UiActionButton | undefined;

  if (input.takeoverDisplaced || input.wiped) {
    primaryAction = {
      actionId: "takeover",
      label: "Take Over Here",
      variant: "primary",
    };
  } else if (input.authState === "requires_reconnect" || input.status === "requires_reconnect") {
    primaryAction = {
      actionId: "sign_in",
      label: "Reconnect Mnevie",
      variant: "primary",
    };
  } else if (input.authState === "signed_out") {
    primaryAction = {
      actionId: "sign_in",
      label: "Sign In",
      variant: "primary",
    };
  } else {
    primaryAction = {
      actionId: "drain_now",
      label: "Sync Now",
      variant: "secondary",
    };
    secondaryAction = {
      actionId: "refresh_policy",
      label: "Refresh Policy",
      variant: "secondary",
    };
  }

  const accountActions: UiActionButton[] = [];
  if (input.takeoverDisplaced || input.wiped) {
    accountActions.push({
      actionId: "takeover",
      label: "Take Over Here",
      variant: "primary",
    });
  } else if (input.authState !== "authenticated") {
    accountActions.push({
      actionId: "sign_in",
      label: input.authState === "requires_reconnect" ? "Reconnect Mnevie" : "Sign In",
      variant: "primary",
    });
  } else {
    accountActions.push(
      {
        actionId: "refresh_policy",
        label: "Refresh Policy",
        variant: "secondary",
      },
      {
        actionId: "drain_now",
        label: "Sync Now",
        variant: "secondary",
      },
      {
        actionId: "sign_out",
        label: "Sign Out",
        variant: "danger",
        confirmPrompt:
          "Sign out of Mnevie? Queued events will remain encrypted locally until you sign back in.",
      },
    );
  }

  const banners = buildStatusBanners(input);
  const accountBlocks: UiBlock[] = [
    ...banners,
    {
      type: "metrics",
      items: [
        { label: "Account Status", value: authLabel },
        { label: "Installation ID", value: input.installationId ?? "Not assigned" },
        { label: "Generation", value: String(input.generation) },
        { label: "Queued Events", value: String(input.queuedEvents) },
        { label: "Oldest Queue Age", value: `${input.queueAgeSec}s` },
        { label: "Last Policy Sync", value: input.lastPolicySyncAtIso ?? "Never" },
      ],
    },
    {
      type: "actions",
      items: accountActions,
    },
  ];

  const sourceRows: string[][] = input.sources.map((src) => [
    src.displayName,
    src.kind,
    src.status,
    src.installationId ?? "Pending",
    String(src.generation),
    String(src.queuedEvents),
    `${src.queueAgeSec}s`,
  ]);

  const sourceBlocks: UiBlock[] = [
    {
      type: "table",
      columns: ["Source", "Kind", "Status", "Installation ID", "Gen", "Queued", "Queue Age"],
      rows: sourceRows,
      emptyText: "No incoming sources registered yet.",
    },
  ];

  if (input.sources.length > 0) {
    sourceBlocks.push({
      type: "actions",
      items: input.sources.map((src) => ({
        actionId: "unlink_source",
        label: `Unlink ${src.displayName}`,
        variant: "danger" as const,
        confirmPrompt: `Unlink ${src.displayName} from Mnevie and wipe its local encrypted spool?`,
        payload: { sourceId: src.id },
      })),
    });
  }

  const sections: UiSection[] = [
    {
      id: "account",
      title: "Mnevie Account",
      description: "Shared Mnevie OAuth session, policy sync, and queue drain controls.",
      blocks: accountBlocks,
    },
    {
      id: "sources",
      title: "Connected Sources",
      description: "Per-source encrypted spools and Mnevie installation bindings.",
      blocks: sourceBlocks,
    },
    {
      id: "endpoint",
      title: "Endpoint Configuration",
      description: "Mnevie ingestion and authentication endpoints.",
      blocks: [
        {
          type: "metrics",
          items: [
            { label: "Ingestion URL", value: input.baseUrl },
            { label: "Auth URL", value: input.authBaseUrl },
            { label: "OAuth Client", value: input.oauthClientId },
          ],
        },
        {
          type: "form",
          actionId: "set_endpoint",
          submitLabel: "Save Endpoint",
          fields: [
            {
              name: "baseUrl",
              label: "Ingestion API URL",
              type: "text",
              value: input.baseUrl,
              placeholder: "https://ingest.mnevie.com/v1",
              required: true,
            },
            {
              name: "authBaseUrl",
              label: "Auth Base URL",
              type: "text",
              value: input.authBaseUrl,
              placeholder: "https://mnevie.com",
              required: true,
            },
            {
              name: "oauthClientId",
              label: "OAuth Client ID",
              type: "text",
              value: input.oauthClientId,
              placeholder: "mnevie-whatsapp-connector",
              required: true,
            },
          ],
        },
      ],
    },
  ];

  const uiView: ConnectorUiView = {
    overviewCard: {
      metrics: [
        { label: "Account", value: authLabel },
        { label: "Queued", value: String(input.queuedEvents) },
        { label: "Sources", value: String(input.sources.length) },
      ],
      primaryAction,
      ...(secondaryAction ? { secondaryAction } : {}),
    },
    sections,
  };

  return {
    status: input.status,
    statusLabel,
    queuedEvents: input.queuedEvents,
    queueAgeSec: input.queueAgeSec,
    lastSeenAtIso: input.lastSeenAtIso,
    uiView,
  };
}
