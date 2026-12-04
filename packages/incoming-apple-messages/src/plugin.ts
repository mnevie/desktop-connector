import type {
  ConnectorPluginContext,
  IncomingConnectorPlugin,
} from "@mnevie/connector-core";
import { AppleMessagesIncomingInstance } from "./runtime/apple-messages-connector.js";
import type { AppleMessagesConfig } from "./types.js";

export const appleMessagesIncomingPlugin: IncomingConnectorPlugin<AppleMessagesConfig> = {
  manifest: {
    apiVersion: "1.0",
    id: "apple-messages",
    direction: "incoming",
    displayName: "Apple Messages",
    subtitle: "iMessage, SMS & RCS via local Messages database",
    platforms: ["macos"],
    capabilities: {
      chatFilters: true,
      attachments: true,
      syncWindow: true,
      diagnostics: true,
    },
    configSchema: {
      type: "object",
      properties: {
        autoStartSync: {
          type: "boolean",
          title: "Start Sync Automatically",
          default: true,
        },
        watchChatDb: {
          type: "boolean",
          title: "Watch Local Messages Database",
          default: true,
        },
        chatDbPath: {
          type: "string",
          title: "Messages Database Path (optional)",
        },
        attachmentsRootDir: {
          type: "string",
          title: "Attachments Directory (optional)",
        },
      },
      additionalProperties: true,
    },
    defaultConfig: {
      autoStartSync: true,
      watchChatDb: true,
    },
  },

  async create(
    ctx: ConnectorPluginContext<AppleMessagesConfig>,
  ): Promise<AppleMessagesIncomingInstance> {
    return await AppleMessagesIncomingInstance.create(ctx);
  },
};

export const plugin = appleMessagesIncomingPlugin;
export default appleMessagesIncomingPlugin;
