import type {
  ConnectorSnapshot,
  ConnectorStatus,
  ConnectorUiView,
  UiActionButton,
  UiBlock,
  UiSection,
} from "@mnevie/connector-core";
import type { RiskDisclosureState, SyncSettingsState, WhatsAppPairingState } from "../types.js";

export interface WhatsAppUiStateInput {
  status: ConnectorStatus;
  pairingState: WhatsAppPairingState;
  riskDisclosure: RiskDisclosureState;
  syncSettings: SyncSettingsState;
  qrDataUrl: string | null;
  pairingCode: string | null;
  ownAccountLabel: string | null;
  lastSeenAtIso: string | null;
  offlineDurationSec: number;
  offlineNudgeActive: boolean;
  emittedEventsCount: number;
  chatsCount: number;
  includedChatsCount: number;
  lastError: string | null;
  disconnected: boolean;
}

export function deriveWhatsAppStatusLabel(input: WhatsAppUiStateInput): string {
  if (!input.riskDisclosure.accepted) {
    return "Setup required";
  }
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
      return input.pairingState === "qr_ready"
        ? "Scan QR code"
        : input.pairingState === "code_ready"
          ? "Enter pairing code"
          : "Connecting";
    case "unavailable":
      return "Unavailable";
    case "disconnected":
    default:
      return input.disconnected ? "Disconnected" : "Not linked";
  }
}

export function buildWhatsAppConnectorSnapshot(input: WhatsAppUiStateInput): ConnectorSnapshot {
  const statusLabel = deriveWhatsAppStatusLabel(input);
  const isConnected = input.status === "connected" || input.status === "paused";
  const syncLabel =
    input.syncSettings.mode === "backfill"
      ? `${input.syncSettings.backfillDays}d backfill`
      : "Live only";

  let primaryAction: UiActionButton | undefined;
  let secondaryAction: UiActionButton | undefined;

  if (!input.riskDisclosure.accepted) {
    primaryAction = {
      actionId: "accept_risk",
      label: "Accept & Continue",
      variant: "primary",
    };
  } else if (!isConnected) {
    primaryAction = {
      actionId: "start_qr",
      label: input.pairingState === "qr_ready" ? "Refresh QR Code" : "Pair with QR Code",
      variant: "primary",
    };
    if (input.pairingState === "requires_reconnect" || input.status === "connecting") {
      secondaryAction = {
        actionId: "relink",
        label: "Relink Device",
        variant: "secondary",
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
    };
  }

  const pairingBlocks: UiBlock[] = [];

  if (!input.riskDisclosure.accepted) {
    pairingBlocks.push({
      type: "banner",
      tone: "warn",
      title: "Unofficial WhatsApp Protocol Risk Disclosure",
      body: "Linking uses an unofficial WhatsApp Web multi-device protocol. WhatsApp may log out or restrict linked sessions at its discretion. Accept this disclosure before pairing.",
      actions: [
        {
          actionId: "accept_risk",
          label: "Accept Risk Disclosure",
          variant: "primary",
        },
      ],
    });
  } else {
    if (input.pairingState === "requires_reconnect" || input.status === "requires_reconnect") {
      pairingBlocks.push({
        type: "banner",
        tone: "warn",
        title: "WhatsApp session logged out",
        body: "Your linked WhatsApp session was logged out on your phone. Relink this device to resume syncing.",
        actions: [
          {
            actionId: "relink",
            label: "Relink Device",
            variant: "primary",
          },
        ],
      });
    }

    if (input.offlineNudgeActive) {
      pairingBlocks.push({
        type: "banner",
        tone: "warn",
        title: "WhatsApp disconnected for over 24 hours",
        body: "Open WhatsApp on your phone or relink this device to resume syncing messages.",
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
        caption: "Open WhatsApp on your phone -> Linked Devices -> Link a Device",
      });
    }

    if (input.pairingCode) {
      pairingBlocks.push({
        type: "code",
        label: "WhatsApp Pairing Code",
        value: input.pairingCode,
        hint: "Enter this code in WhatsApp -> Linked Devices -> Link with phone number",
      });
    }

    if (!isConnected) {
      const pairingActions: UiActionButton[] = [
        {
          actionId: "start_qr",
          label: input.pairingState === "qr_ready" ? "Refresh QR Code" : "Pair with QR Code",
          variant: "primary",
        },
      ];
      if (input.pairingState === "requires_reconnect" || input.status === "reconnecting") {
        pairingActions.push({
          actionId: "relink",
          label: "Relink Device",
          variant: "secondary",
        });
      }
      pairingBlocks.push({
        type: "actions",
        items: pairingActions,
      });
      pairingBlocks.push({
        type: "form",
        actionId: "request_pairing_code",
        submitLabel: "Pair with Phone Number",
        fields: [
          {
            name: "phoneNumber",
            label: "Phone Number (E.164)",
            type: "text",
            placeholder: "+15551234567",
            required: true,
          },
        ],
      });
    } else {
      pairingBlocks.push({
        type: "banner",
        tone: input.status === "paused" ? "info" : "ok",
        title: input.status === "paused" ? "WhatsApp capture paused" : "WhatsApp device linked",
        body: input.ownAccountLabel
          ? `Linked account: ${input.ownAccountLabel}`
          : "Connected passively to WhatsApp Web multi-device.",
      });
    }
  }

  const controlActions: UiActionButton[] = [
    input.syncSettings.localCapturePaused
      ? {
          actionId: "resume",
          label: "Resume Sync",
          variant: "primary",
          disabled: !input.riskDisclosure.accepted,
        }
      : {
          actionId: "pause",
          label: "Pause Sync",
          variant: "secondary",
          disabled: !input.riskDisclosure.accepted,
        },
    {
      actionId: "relink",
      label: "Relink Device",
      variant: "secondary",
      disabled: !input.riskDisclosure.accepted,
      confirmPrompt:
        "Relink your WhatsApp device? You will need to scan a new QR code or enter a new pairing code.",
    },
    {
      actionId: "disconnect",
      label: "Disconnect & Unlink",
      variant: "danger",
      confirmPrompt:
        "Disconnect and unlink WhatsApp? This clears your local WhatsApp session keys without affecting any outgoing destinations.",
    },
  ];

  const sections: UiSection[] = [
    {
      id: "pairing",
      title: "WhatsApp Device Link",
      description: "Passive multi-device WhatsApp link via QR code or phone pairing code.",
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
            { label: "Account", value: input.ownAccountLabel ?? "Not linked" },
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
