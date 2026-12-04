export type PlatformKind = "macos" | "windows" | "linux";

export type ConnectorDirection = "incoming" | "outgoing";

export type ConnectorStatus =
  | "disconnected"
  | "connecting"
  | "connected"
  | "paused"
  | "reconnecting"
  | "requires_reconnect"
  | "takeover_displaced"
  | "update_required"
  | "unavailable";

export interface ConnectorCapabilities {
  /** Auto-generates a "Filters" sub-item in the sidebar and standard filter controls. */
  chatFilters?: boolean;
  /** Supports per-chat attachment inclusion toggles. */
  attachments?: boolean;
  /** Supports live vs. N-day backfill sync window settings. */
  syncWindow?: boolean;
  /** Supports exporting sanitized diagnostics snapshots. */
  diagnostics?: boolean;
  /** Outgoing plugin manages separate per-source installations/spools (e.g., Mnevie). */
  perSourceInstallations?: boolean;
}

export interface ConnectorPluginManifest {
  apiVersion: "1.0";
  /** Unique, URL-safe identifier (e.g., "apple-messages", "whatsapp", "google-messages", "mnevie", "muse"). */
  id: string;
  direction: ConnectorDirection;
  displayName: string;
  subtitle: string;
  /** Supported OS platforms. If current OS is not listed, host marks slot "unavailable". */
  platforms: readonly PlatformKind[];
  capabilities: ConnectorCapabilities;
  /** JSON Schema (or Zod-derived schema) describing plugin-specific config in connectors.config.json. */
  configSchema: Record<string, unknown>;
  defaultConfig?: Record<string, unknown>;
}

export interface UiActionButton {
  actionId: string;
  label: string;
  variant?: "primary" | "secondary" | "danger";
  disabled?: boolean;
  /** Optional confirmation dialog text before invoking actionId. */
  confirmPrompt?: string;
  /** Optional static payload merged when invoked. */
  payload?: Record<string, unknown>;
}

export interface UiFormField {
  name: string;
  label: string;
  type: "text" | "password" | "number" | "select" | "toggle" | "checkbox";
  value?: string | number | boolean;
  placeholder?: string;
  required?: boolean;
  options?: readonly { label: string; value: string }[];
  min?: number;
  max?: number;
}

export type UiBlock =
  | {
      type: "banner";
      tone: "info" | "warn" | "error" | "ok";
      title: string;
      body?: string;
      actions?: readonly UiActionButton[];
    }
  | {
      type: "metrics";
      items: readonly { label: string; value: string }[];
    }
  | {
      type: "steps";
      items: readonly {
        id: string;
        title: string;
        description?: string;
        status: "done" | "current" | "pending" | "blocked";
        actions?: readonly UiActionButton[];
      }[];
    }
  | {
      type: "qr";
      /** Safe data:image/(png|jpeg|webp|svg+xml);base64,... URL (allowed by CSP img-src 'self' data:). */
      dataUrl: string;
      caption?: string;
      expiresAtIso?: string;
    }
  | {
      type: "code";
      label: string;
      value: string;
      hint?: string;
    }
  | {
      type: "form";
      actionId: string;
      submitLabel: string;
      fields: readonly UiFormField[];
    }
  | {
      type: "actions";
      items: readonly UiActionButton[];
    }
  | {
      type: "table";
      columns: readonly string[];
      rows: readonly (readonly string[])[];
      emptyText?: string;
    };

export interface UiSection {
  id: string;
  title: string;
  description?: string;
  blocks: readonly UiBlock[];
}

export interface OverviewCardSpec {
  metrics: readonly { label: string; value: string }[];
  primaryAction?: UiActionButton;
  secondaryAction?: UiActionButton;
}

export interface ConnectorUiView {
  overviewCard: OverviewCardSpec;
  sections: readonly UiSection[];
}

export interface ConnectorSnapshot {
  status: ConnectorStatus;
  /** Short badge text, e.g. "Connected", "Needs FDA", "Sign in required". */
  statusLabel: string;
  queuedEvents?: number;
  queueAgeSec?: number;
  lastSeenAtIso?: string | null;
  unavailableReason?: string | null;
  /** Declarative UI blocks rendered by the core desktop shell. */
  uiView: ConnectorUiView;
}

export interface ConnectorActionResult {
  ok: boolean;
  /** Optional transient data returned to the UI (e.g., generated pairing code). */
  data?: Record<string, unknown>;
  errorCode?: string;
  errorMessage?: string;
}

export interface ChatFilterItem {
  externalId: string;
  displayName: string;
  isGroup: boolean;
  excluded: boolean;
  attachmentsEnabled: boolean;
  lastMessageAtIso?: string;
}

export interface IncomingFilterState {
  filterMode: "opt_out" | "opt_in";
  includedCount: number;
  excludedCount: number;
  chats: readonly ChatFilterItem[];
}

export interface RouteStatusView {
  incomingId: string;
  outgoingId: string;
  enabled: boolean;
  queuedEvents: number;
  droppedEvents: number;
  deliveredEvents: number;
  failedDeliveries: number;
  lastError?: string | null;
  lastDeliveredAtIso?: string | null;
}
