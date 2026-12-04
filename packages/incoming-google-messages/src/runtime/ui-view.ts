import type {
  ConnectorSnapshot,
  ConnectorStatus,
  ConnectorUiView,
  UiActionButton,
  UiBlock,
  UiSection,
} from "@mnevie/connector-core";
import type { GoogleMessagesPairingState, SyncSettingsState } from "../types.js";

export interface GoogleMessagesUiStateInput {
  status: ConnectorStatus;
  pairingState: GoogleMessagesPairingState;
  syncSettings: SyncSettingsState;
  qrDataUrl: string | null;
  qrExpiresAtIso: string | null;
  ownAccountLabel: string | null;
  lastSeenAtIso: string | null;
  emittedEventsCount: number;
  chatsCount: number;
  includedChatsCount: number;
  lastError: string | null;
  disconnected: boolean;
}

export function deriveGoogleMessagesStatusLabel(input: GoogleMessagesUiStateInput): string {
  switch (input.status) {
    case "connected":
      return "Connected";
    case "paused":
      return "Paused";
    case "reconnecting":
      return "Reconnecting";
    case "requires_reconnect":
      return "Reconnect required";
    case "connecting":
      return input.pairingState === "qr_ready" ? "Scan QR code" : "Connecting";
    case "unavailable":
      return "Unavailable";
    case "disconnected":
    default:
      return input.disconnected ? "Disconnected" : "Not paired";
  }
}

export function buildGoogleMessagesConnectorSnapshot(
  input: GoogleMessagesUiStateInput,
): ConnectorSnapshot {
  const statusLabel = deriveGoogleMessagesStatusLabel(input);
  const isConnected = input.status === "connected" || input.status === "paused";
  const isPairingQr = input.pairingState === "qr_ready";
  const syncLabel =
    input.syncSettings.mode === "backfill"
      ? `${input.syncSettings.backfillDays}d backfill`
      : "Live only";

  let primaryAction: UiActionButton | undefined;
  let secondaryAction: UiActionButton | undefined;

  if (!isConnected) {
    if (isPairingQr) {
      primaryAction = {
        actionId: "start_pairing",
        label: "Refresh QR Code",
        variant: "primary",
      };
      secondaryAction = {
        actionId: "cancel_pairing",
        label: "Cancel Pairing",
        variant: "secondary",
      };
    } else if (input.status === "requires_reconnect") {
      primaryAction = {
        actionId: "relink",
        label: "Relink Device",
        variant: "primary",
        confirmPrompt:
          "Relink your Android device? You will need to scan a new QR code in Google Messages.",
      };
    } else {
      primaryAction = {
        actionId: "start_pairing",
        label: "Pair with QR Code",
        variant: "primary",
      };
    }
  } else {
    primaryAction = input.syncSettings.localCapturePaused
      ? { actionId: "resume", label: "Resume Sync", variant: "primary" }
      : { actionId: "pause", label: "Pause Sync", variant: "secondary" };
    secondaryAction = {
      actionId: "relink",
      label: "Relink Device",
      variant: "secondary",
      confirmPrompt:
        "Relink your Android device? Existing Google Messages pairing keys will be replaced.",
    };
  }

  const pairingBlocks: UiBlock[] = [];

  if (input.status === "requires_reconnect" || input.pairingState === "requires_reconnect") {
    pairingBlocks.push({
      type: "banner",
      tone: "warn",
      title: "Google Messages session expired",
      body: "Your Google Messages for Web pairing expired or was revoked on your phone. Relink this device to resume syncing SMS, MMS, and RCS messages.",
      actions: [
        {
          actionId: "relink",
          label: "Relink Device",
          variant: "primary",
          confirmPrompt:
            "Relink your Android device? Existing Google Messages pairing keys will be replaced.",
        },
      ],
    });
  } else if (input.status === "reconnecting") {
    pairingBlocks.push({
      type: "banner",
      tone: "info",
      title: "Reconnecting to Google Messages",
      body: "Attempting to restore your Google Messages for Web session.",
    });
  }

  if (input.lastError) {
    pairingBlocks.push({
      type: "banner",
      tone: "error",
      title: "Connection error",
      body: input.lastError,
    });
  }

  if (input.qrDataUrl) {
    pairingBlocks.push({
      type: "qr",
      dataUrl: input.qrDataUrl,
      caption: "Open Google Messages on Android -> Profile/Menu -> Device pairing -> QR code scanner",
      ...(input.qrExpiresAtIso ? { expiresAtIso: input.qrExpiresAtIso } : {}),
    });
  } else if (isPairingQr) {
    pairingBlocks.push({
      type: "banner",
      tone: "info",
      title: "Google Messages pairing window open",
      body: "Complete pairing in the Google Messages window using QR code or Google Account sign-in.",
      actions: [
        {
          actionId: "open_web_window",
          label: "Open Google Messages Window",
          variant: "primary",
        },
      ],
    });
  }

  pairingBlocks.push({
    type: "steps",
    items: [
      {
        id: "open_app",
        title: "Open Google Messages on Android",
        description: "Tap your profile icon or menu and choose Device pairing.",
        status: isConnected ? "done" : isPairingQr ? "done" : "current",
      },
      {
        id: "scan_qr",
        title: "Scan the QR code",
        description: "Point your phone camera at the QR code shown here.",
        status: isConnected ? "done" : isPairingQr ? "current" : "pending",
      },
      {
        id: "sync_ready",
        title: "Sync SMS, MMS & RCS conversations",
        description: "Conversations and messages stay encrypted locally.",
        status: isConnected ? "done" : "pending",
      },
    ],
  });

  if (!isConnected) {
    const pairingActions: UiActionButton[] = [
      {
        actionId: "start_pairing",
        label: isPairingQr ? "Refresh QR Code" : "Pair with QR Code",
        variant: "primary",
      },
    ];
    if (isPairingQr) {
      pairingActions.push({
        actionId: "cancel_pairing",
        label: "Cancel Pairing",
        variant: "secondary",
      });
    }
    if (input.status === "requires_reconnect" || input.status === "reconnecting") {
      pairingActions.push({
        actionId: "relink",
        label: "Relink Device",
        variant: "secondary",
        confirmPrompt:
          "Relink your Android device? Existing Google Messages pairing keys will be replaced.",
      });
    }
    pairingBlocks.push({
      type: "actions",
      items: pairingActions,
    });
  } else {
    pairingBlocks.push({
      type: "banner",
      tone: input.status === "paused" ? "info" : "ok",
      title:
        input.status === "paused"
          ? "Google Messages capture paused"
          : "Google Messages device linked",
      body: input.ownAccountLabel
        ? `Linked phone: ${input.ownAccountLabel}`
        : "Connected to Google Messages for Web (SMS, MMS & RCS).",
    });
  }

  const controlActions: UiActionButton[] = [
    input.syncSettings.localCapturePaused
      ? {
          actionId: "resume",
          label: "Resume Sync",
          variant: "primary",
        }
      : {
          actionId: "pause",
          label: "Pause Sync",
          variant: "secondary",
        },
    {
      actionId: "open_web_window",
      label: "Open Google Messages Window",
      variant: "secondary",
      disabled: !isConnected,
    },
    {
      actionId: "refresh_chats",
      label: "Refresh Chats",
      variant: "secondary",
      disabled: !isConnected,
    },
    {
      actionId: "relink",
      label: "Relink Device",
      variant: "secondary",
      confirmPrompt:
        "Relink your Android device? Existing Google Messages pairing keys will be cleared and you will scan a new QR code.",
    },
    {
      actionId: "disconnect",
      label: "Disconnect & Unlink",
      variant: "danger",
      confirmPrompt:
        "Disconnect and unlink Google Messages? This wipes local pairing keys and session state without affecting outgoing destinations.",
    },
  ];

  const sections: UiSection[] = [
    {
      id: "pairing",
      title: "Google Messages Device Pairing",
      description: "Pair your Android phone via Google Messages for Web QR pairing.",
      blocks: pairingBlocks,
    },
    {
      id: "sync",
      title: "Sync & Capture Controls",
      description: "Configure live or backfill sync window and capture state.",
      blocks: [
        {
          type: "metrics",
          items: [
            { label: "Status", value: statusLabel },
            { label: "Account", value: input.ownAccountLabel ?? "Not paired" },
            { label: "Sync Window", value: syncLabel },
            { label: "Events Emitted", value: String(input.emittedEventsCount) },
            {
              label: "Chats",
              value: `${input.includedChatsCount} included / ${input.chatsCount} total`,
            },
            { label: "Last Activity", value: input.lastSeenAtIso ?? "Never" },
          ],
        },
        {
          type: "form",
          actionId: "set_sync_settings",
          submitLabel: "Save Sync Settings",
          fields: [
            {
              name: "mode",
              label: "Sync Mode",
              type: "select",
              value: input.syncSettings.mode,
              options: [
                { label: "Live only (new messages)", value: "live" },
                { label: "Backfill recent history", value: "backfill" },
              ],
            },
            {
              name: "backfillDays",
              label: "Backfill Days (1-7)",
              type: "number",
              value: input.syncSettings.backfillDays,
              min: 1,
              max: 7,
            },
          ],
        },
        {
          type: "actions",
          items: controlActions,
        },
      ],
    },
  ];

  const uiView: ConnectorUiView = {
    overviewCard: {
      metrics: [
        { label: "Session", value: statusLabel },
        { label: "Sync Mode", value: syncLabel },
        { label: "Events", value: String(input.emittedEventsCount) },
      ],
      ...(primaryAction ? { primaryAction } : {}),
      ...(secondaryAction ? { secondaryAction } : {}),
    },
    sections,
  };

  return {
    status: input.status,
    statusLabel,
    queuedEvents: 0,
    queueAgeSec: 0,
    lastSeenAtIso: input.lastSeenAtIso,
    uiView,
  };
}
