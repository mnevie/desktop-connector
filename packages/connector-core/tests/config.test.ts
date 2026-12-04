import { describe, expect, it } from "vitest";
import {
  isSecretConfigSchemaProperty,
  mergeConnectorConfigs,
  parseConnectorAppConfig,
  stripSecretConfigFields,
  validateAndSplitDestinationConfig,
  type ConnectorAppConfig,
} from "../src/index.js";

describe("ConnectorAppConfig parsing and merging", () => {
  it("parses valid config with defaults", () => {
    const parsed = parseConnectorAppConfig({
      incoming: [
        {
          id: "apple-messages",
          package: "@mnevie/incoming-apple-messages",
          enabled: true,
          config: { watchChatDb: true },
        },
      ],
      outgoing: [
        {
          id: "mnevie",
          package: "@mnevie/outgoing-mnevie",
        },
      ],
      routes: [
        {
          incomingId: "apple-messages",
          outgoingId: "mnevie",
        },
      ],
    });

    expect(parsed.incoming).toHaveLength(1);
    expect(parsed.outgoing[0]?.enabled).toBe(true);
    expect(parsed.outgoing[0]?.config).toEqual({});
    expect(parsed.routes[0]?.enabled).toBe(true);
  });

  it("rejects duplicate incoming, outgoing, and route entries", () => {
    expect(() =>
      parseConnectorAppConfig({
        incoming: [
          { id: "whatsapp", package: "@mnevie/incoming-whatsapp" },
          { id: "whatsapp", package: "@mnevie/incoming-whatsapp-2" },
        ],
      }),
    ).toThrow(/Duplicate incoming connector id/);

    expect(() =>
      parseConnectorAppConfig({
        outgoing: [
          { id: "mnevie", package: "@mnevie/outgoing-mnevie" },
          { id: "mnevie", package: "@mnevie/outgoing-mnevie" },
        ],
      }),
    ).toThrow(/Duplicate outgoing connector id/);

    expect(() =>
      parseConnectorAppConfig({
        routes: [
          { incomingId: "whatsapp", outgoingId: "mnevie", enabled: true },
          { incomingId: "whatsapp", outgoingId: "mnevie", enabled: false },
        ],
      }),
    ).toThrow(/Duplicate route/);
  });

  it("merges user overrides without losing base packages, defaults, or sibling entries", () => {
    const base: ConnectorAppConfig = parseConnectorAppConfig({
      incoming: [
        {
          id: "apple-messages",
          package: "@mnevie/incoming-apple-messages",
          enabled: true,
          config: {
            watchChatDb: true,
            sync: { mode: "live", backfillDays: 7 },
          },
        },
        {
          id: "whatsapp",
          package: "@mnevie/incoming-whatsapp",
          enabled: true,
          config: { autoStartWorker: true },
        },
      ],
      outgoing: [
        {
          id: "mnevie",
          package: "@mnevie/outgoing-mnevie",
          enabled: true,
          config: {
            ingestBaseUrl: "https://ingest.mnevie.com",
            authBaseUrl: "https://mnevie.com",
          },
        },
      ],
      routes: [
        { incomingId: "apple-messages", outgoingId: "mnevie", enabled: true },
        { incomingId: "whatsapp", outgoingId: "mnevie", enabled: true },
      ],
    });

    const merged = mergeConnectorConfigs(base, {
      incoming: [
        {
          id: "apple-messages",
          config: { sync: { backfillDays: 30 } },
        },
        {
          id: "whatsapp",
          enabled: false,
        },
      ],
      outgoing: [
        {
          id: "muse",
          package: "@mnevie/outgoing-muse",
          enabled: true,
          config: { endpoint: "https://example.invalid" },
        },
      ],
      routes: [
        { incomingId: "whatsapp", outgoingId: "mnevie", enabled: false },
        { incomingId: "apple-messages", outgoingId: "muse", enabled: true },
      ],
    });

    expect(merged.incoming[0]?.package).toBe("@mnevie/incoming-apple-messages");
    expect(merged.incoming[0]?.config).toEqual({
      watchChatDb: true,
      sync: { mode: "live", backfillDays: 30 },
    });
    expect(merged.incoming[1]?.enabled).toBe(false);
    expect(merged.incoming[1]?.config).toEqual({ autoStartWorker: true });

    expect(merged.outgoing).toHaveLength(2);
    expect(merged.outgoing[0]?.config).toEqual({
      ingestBaseUrl: "https://ingest.mnevie.com",
      authBaseUrl: "https://mnevie.com",
    });
    expect(merged.outgoing[1]?.id).toBe("muse");

    expect(merged.routes).toEqual([
      { incomingId: "apple-messages", outgoingId: "mnevie", enabled: true },
      { incomingId: "whatsapp", outgoingId: "mnevie", enabled: false },
      { incomingId: "apple-messages", outgoingId: "muse", enabled: true },
    ]);

    // Base config must remain unmutated
    expect(base.incoming[1]?.enabled).toBe(true);
    expect(base.outgoing).toHaveLength(1);
  });

  it("ignores stale user overrides for unknown ids without a package specifier", () => {
    const base = parseConnectorAppConfig({
      incoming: [{ id: "whatsapp", package: "@mnevie/incoming-whatsapp" }],
      outgoing: [],
      routes: [],
    });

    const merged = mergeConnectorConfigs(base, {
      incoming: [{ id: "removed-plugin", enabled: false }],
    });

    expect(merged.incoming).toHaveLength(1);
    expect(merged.incoming[0]?.id).toBe("whatsapp");
  });

  it("preserves disabled base entries across nested partial overrides and replaces arrays cleanly", () => {
    const base = parseConnectorAppConfig({
      incoming: [
        {
          id: "google-messages",
          package: "@mnevie/incoming-google-messages",
          enabled: false,
          config: {
            sync: { mode: "live", backfillDays: 7, tags: ["a", "b"] },
            autoStartWorker: true,
          },
        },
      ],
      outgoing: [],
      routes: [{ incomingId: "google-messages", outgoingId: "mnevie", enabled: false }],
    });

    const merged = mergeConnectorConfigs(base, {
      incoming: [
        {
          id: "google-messages",
          config: {
            sync: { backfillDays: 14, tags: ["c"] },
            autoStartWorker: false,
          },
        },
      ],
    });

    expect(merged.incoming[0]?.enabled).toBe(false);
    expect(merged.incoming[0]?.config).toEqual({
      sync: { mode: "live", backfillDays: 14, tags: ["c"] },
      autoStartWorker: false,
    });
    expect(merged.routes).toEqual([
      { incomingId: "google-messages", outgoingId: "mnevie", enabled: false },
    ]);
  });

  it("validates destination configSchema and separates password secrets from non-secret config", () => {
    const schema = {
      type: "object",
      properties: {
        endpointUrl: { type: "string", title: "Endpoint URL" },
        apiKey: { type: "password", title: "API Key" },
        secondaryToken: { type: "string", format: "password", title: "Secondary Token" },
        batchSize: { type: "integer", title: "Batch Size", minimum: 1, maximum: 100, default: 25 },
        mode: { type: "string", enum: ["fast", "reliable"], default: "reliable" },
        dryRun: { type: "boolean", default: false },
      },
      required: ["endpointUrl", "apiKey"],
      additionalProperties: false,
    };

    expect(isSecretConfigSchemaProperty(schema.properties.apiKey)).toBe(true);
    expect(isSecretConfigSchemaProperty(schema.properties.secondaryToken)).toBe(true);
    expect(isSecretConfigSchemaProperty(schema.properties.endpointUrl)).toBe(false);

    const missing = validateAndSplitDestinationConfig(schema, {
      endpointUrl: "https://sink.example.invalid/ingest",
    });
    expect(missing).toEqual({
      ok: false,
      errorCode: "invalid_destination_config",
      errorMessage: 'Missing required field "API Key".',
    });

    const badBatch = validateAndSplitDestinationConfig(schema, {
      endpointUrl: "https://sink.example.invalid/ingest",
      apiKey: "sec-123",
      batchSize: 500,
    });
    expect(badBatch.ok).toBe(false);

    const unknownProp = validateAndSplitDestinationConfig(schema, {
      endpointUrl: "https://sink.example.invalid/ingest",
      apiKey: "sec-123",
      extra: "nope",
    });
    expect(unknownProp.ok).toBe(false);

    const valid = validateAndSplitDestinationConfig(schema, {
      endpointUrl: "https://sink.example.invalid/ingest",
      apiKey: "sec-123",
      secondaryToken: "sec-456",
      dryRun: true,
    });
    expect(valid).toEqual({
      ok: true,
      nonSecretConfig: {
        endpointUrl: "https://sink.example.invalid/ingest",
        batchSize: 25,
        mode: "reliable",
        dryRun: true,
      },
      secretFields: {
        apiKey: "sec-123",
        secondaryToken: "sec-456",
      },
      effectiveConfig: {
        endpointUrl: "https://sink.example.invalid/ingest",
        apiKey: "sec-123",
        secondaryToken: "sec-456",
        batchSize: 25,
        mode: "reliable",
        dryRun: true,
      },
    });

    expect(
      stripSecretConfigFields(schema, {
        endpointUrl: "https://sink.example.invalid/ingest",
        apiKey: "sec-123",
        secondaryToken: "sec-456",
      }),
    ).toEqual({
      endpointUrl: "https://sink.example.invalid/ingest",
    });
  });
});
