import type {
  ConnectorPluginContext,
  IncomingConnectorPlugin,
} from "@mnevie/connector-core";
import { GoogleMessagesIncomingInstance } from "./runtime/google-messages-connector.js";
import type { GoogleMessagesIncomingConfig } from "./types.js";

export const googleMessagesIncomingPlugin: IncomingConnectorPlugin<GoogleMessagesIncomingConfig> = {
  manifest: {
    apiVersion: "1.0",
    id: "google-messages",
    direction: "incoming",
    displayName: "Google Messages",
    subtitle: "Android SMS, MMS & RCS via Google Messages for Web",
    platforms: ["macos", "windows"],
    capabilities: {
      chatFilters: true,
      attachments: true,
      syncWindow: true,
      diagnostics: true,
    },
    configSchema: {
      type: "object",
      properties: {
        autoStartWorker: {
          type: "boolean",
          title: "Auto-start Google Messages worker",
          default: true,
        },
        autoConnect: {
          type: "boolean",
          title: "Auto-connect paired session on startup",
          default: true,
        },
        syncMode: {
          type: "string",
          title: "Initial sync mode",
          enum: ["live", "backfill"],
          default: "live",
        },
        backfillDays: {
          type: "integer",
          title: "Backfill window (days)",
          minimum: 1,
          maximum: 7,
          default: 7,
        },
        mediaDownloadTimeoutMs: {
          type: "integer",
          title: "Media download timeout (ms)",
          minimum: 1000,
          default: 30000,
        },
      },
      additionalProperties: true,
    },
    defaultConfig: {
      autoStartWorker: true,
      autoConnect: true,
    },
  },

  async create(
    ctx: ConnectorPluginContext<GoogleMessagesIncomingConfig>,
  ): Promise<GoogleMessagesIncomingInstance> {
    return await GoogleMessagesIncomingInstance.create(ctx);
  },
};

export const plugin = googleMessagesIncomingPlugin;
export default googleMessagesIncomingPlugin;
