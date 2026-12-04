import type {
  ConnectorPluginContext,
  OutgoingConnectorPlugin,
} from "@mnevie/connector-core";
import { DEFAULT_AUTH_BASE_URL } from "@mnevie/connector-kit/auth";
import { INGESTION_API_BASE_URL } from "@mnevie/ingestion-protocol";
import {
  DEFAULT_MNEVIE_OAUTH_CLIENT_ID,
  MnevieOutgoingInstance,
  type MnevieOutgoingConfig,
} from "./mnevie-outgoing.js";

export const mnevieOutgoingPlugin: OutgoingConnectorPlugin<MnevieOutgoingConfig> = {
  manifest: {
    apiVersion: "1.0",
    id: "mnevie",
    direction: "outgoing",
    displayName: "Mnevie",
    subtitle: "Encrypted sync to your Mnevie memory cloud",
    platforms: ["macos", "windows", "linux"],
    capabilities: {
      diagnostics: true,
      perSourceInstallations: true,
    },
    configSchema: {
      type: "object",
      properties: {
        baseUrl: {
          type: "string",
          title: "Ingestion API URL",
          default: INGESTION_API_BASE_URL,
        },
        authBaseUrl: {
          type: "string",
          title: "Auth Base URL",
          default: DEFAULT_AUTH_BASE_URL,
        },
        oauthClientId: {
          type: "string",
          title: "OAuth Client ID",
          default: DEFAULT_MNEVIE_OAUTH_CLIENT_ID,
        },
        personalToken: {
          type: "string",
          title: "Personal Token (optional)",
          format: "password",
        },
      },
      additionalProperties: true,
    },
    defaultConfig: {
      baseUrl: INGESTION_API_BASE_URL,
      authBaseUrl: DEFAULT_AUTH_BASE_URL,
      oauthClientId: DEFAULT_MNEVIE_OAUTH_CLIENT_ID,
    },
  },

  async create(ctx: ConnectorPluginContext<MnevieOutgoingConfig>): Promise<MnevieOutgoingInstance> {
    return await MnevieOutgoingInstance.create(ctx);
  },
};

export const plugin = mnevieOutgoingPlugin;
export default mnevieOutgoingPlugin;
