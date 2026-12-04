import { buildSanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import { describe, expect, it } from "vitest";
import type {
  ConnectorActionResult,
  ConnectorPluginContext,
  ConnectorSnapshot,
  ConnectorStatus,
  IncomingConnectorPlugin,
  IncomingFilterState,
  NormalizedIncomingEvent,
  OutgoingConnectorPlugin,
  OutgoingSourceRegistration,
} from "../src/index.js";
import {
  assertValidConfigSchema,
  assertValidConnectorUiView,
  runIncomingPluginConformance,
  runOutgoingPluginConformance,
} from "../src/testing/index.js";

function makeSnapshot(status: ConnectorStatus, statusLabel: string): ConnectorSnapshot {
  return {
    status,
    statusLabel,
    uiView: {
      overviewCard: {
        metrics: [{ label: "Status", value: statusLabel }],
        primaryAction: { actionId: "refresh", label: "Refresh", variant: "secondary" },
      },
      sections: [
        {
          id: "general",
          title: "General",
          blocks: [
            {
              type: "banner",
              tone: "ok",
              title: "Ready",
            },
            {
              type: "qr",
              dataUrl: "data:image/png;base64,AAAA",
              caption: "Test QR",
            },
          ],
        },
      ],
    },
  };
}

function createMuseTemplatePlugin(options?: {
  leakInDiagnostics?: string;
  failOnAttachmentReadError?: boolean;
}): OutgoingConnectorPlugin<{ endpointUrl?: string; apiKey?: string }> {
  return {
    manifest: {
      apiVersion: "1.0",
      id: "muse-template",
      direction: "outgoing",
      displayName: "Muse",
      subtitle: "Custom sink template for Muse memory ingestion",
      platforms: ["macos", "windows", "linux"],
      capabilities: {
        perSourceInstallations: true,
        diagnostics: true,
      },
      configSchema: {
        type: "object",
        properties: {
          endpointUrl: {
            type: "string",
            title: "Endpoint URL",
            default: "https://muse.example.invalid/ingest",
          },
          apiKey: {
            type: "password",
            title: "API Key",
          },
        },
        required: ["endpointUrl"],
      },
      defaultConfig: {
        endpointUrl: "https://muse.example.invalid/ingest",
      },
    },
    async create(ctx: ConnectorPluginContext<{ endpointUrl?: string; apiKey?: string }>) {
      const listeners = new Set<(s: ConnectorSnapshot) => void>();
      const sources = new Map<string, OutgoingSourceRegistration>();
      const deliveredBySource = new Map<string, string[]>();
      let status: ConnectorStatus = ctx.config.apiKey ? "connected" : "disconnected";
      let statusLabel = ctx.config.apiKey ? "Connected" : "Sign in required";
      let stopped = false;

      const emit = () => {
        const snap = makeSnapshot(status, statusLabel);
        for (const l of listeners) {
          l(snap);
        }
      };

      return {
        async start() {
          if (stopped) return;
          if (status === "disconnected" && ctx.config.apiKey) {
            status = "connected";
            statusLabel = "Connected";
          }
          emit();
        },
        async stop() {
          if (stopped) return;
          stopped = true;
          status = "disconnected";
          statusLabel = "Disconnected";
          emit();
        },
        async registerSource(source) {
          sources.set(source.id, source);
          if (!deliveredBySource.has(source.id)) {
            deliveredBySource.set(source.id, []);
          }
        },
        async ingest(sourceId, events: readonly NormalizedIncomingEvent[]) {
          if (stopped || events.length === 0) return;
          const bucket = deliveredBySource.get(sourceId) ?? [];
          for (const item of events) {
            if (item.attachments?.length) {
              for (const att of item.attachments) {
                try {
                  await att.readBytes();
                } catch (err) {
                  if (options?.failOnAttachmentReadError) {
                    throw err;
                  }
                  // Isolate attachment read failure by downgrading to placeholder.
                }
              }
            }
            bucket.push(item.event.sourceEventId);
          }
          deliveredBySource.set(sourceId, bucket);
        },
        getSnapshot() {
          return makeSnapshot(status, statusLabel);
        },
        onStateChanged(listener) {
          listeners.add(listener);
          return () => listeners.delete(listener);
        },
        async invokeAction(actionId, payload): Promise<ConnectorActionResult> {
          if (actionId === "refresh") {
            return { ok: true };
          }
          if (actionId === "connect") {
            const key = typeof payload?.["apiKey"] === "string" ? payload["apiKey"] : "token";
            await ctx.secretStore.setSecret("config:apiKey", key);
            status = "connected";
            statusLabel = "Connected";
            emit();
            return { ok: true };
          }
          if (actionId === "disconnect") {
            await ctx.secretStore.deleteSecret("config:apiKey");
            status = "disconnected";
            statusLabel = "Disconnected";
            emit();
            return { ok: true };
          }
          return { ok: false, errorCode: "unknown_action" };
        },
        async exportDiagnostics() {
          const uploadedCount = Array.from(deliveredBySource.values()).reduce(
            (sum, list) => sum + list.length,
            0,
          );
          const base = buildSanitizedDiagnosticsSnapshot({
            appId: `test-${ctx.connectorId}`,
            clientVersion: ctx.appVersion,
            status: status === "connected" ? "connected" : "disconnected",
            counters: {
              uploadedEvents: uploadedCount,
              queuedEvents: 0,
            },
          });
          if (options?.leakInDiagnostics) {
            return {
              ...base,
              recentErrors: [
                {
                  timestamp: base.generatedAt,
                  errorCode: options.leakInDiagnostics,
                },
              ],
            };
          }
          return base;
        },
      };
    },
  };
}

describe("Plugin conformance helpers", () => {
  it("passes runIncomingPluginConformance for a valid incoming plugin with auth lifecycle and diagnostics", async () => {
    const filterState: IncomingFilterState = {
      filterMode: "opt_out",
      includedCount: 1,
      excludedCount: 0,
      chats: [
        {
          externalId: "chat-1",
          displayName: "Test Contact",
          isGroup: false,
          excluded: false,
          attachmentsEnabled: true,
        },
      ],
    };

    const plugin: IncomingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "mock-incoming",
        direction: "incoming",
        displayName: "Mock Incoming",
        subtitle: "Synthetic test source",
        platforms: ["macos", "windows", "linux"],
        capabilities: { chatFilters: true, attachments: true, diagnostics: true },
        configSchema: { type: "object" },
      },
      async create(ctx) {
        const listeners = new Set<(s: ConnectorSnapshot) => void>();
        let status: ConnectorStatus = "disconnected";
        let label = "Disconnected";
        const emit = () => {
          const s = makeSnapshot(status, label);
          for (const l of listeners) l(s);
        };
        return {
          async start() {
            status = "connected";
            label = "Running";
            emit();
          },
          async stop() {
            status = "disconnected";
            label = "Stopped";
            emit();
          },
          getSnapshot: () => makeSnapshot(status, label),
          onStateChanged(listener) {
            listeners.add(listener);
            return () => listeners.delete(listener);
          },
          onEvents() {
            return () => {};
          },
          async invokeAction(actionId): Promise<ConnectorActionResult> {
            if (actionId === "refresh") return { ok: true };
            if (actionId === "pause") {
              status = "paused";
              label = "Paused";
              emit();
              return { ok: true };
            }
            if (actionId === "resume") {
              status = "connected";
              label = "Connected";
              emit();
              return { ok: true };
            }
            return { ok: false, errorCode: "unknown_action" };
          },
          filters: {
            getFilterState: () => filterState,
            async setFilterMode() {},
            async toggleChatExcluded() {},
            async toggleChatAttachments() {},
            async refreshChats() {},
          },
          async exportDiagnostics() {
            return buildSanitizedDiagnosticsSnapshot({
              appId: `test-${ctx.connectorId}`,
              clientVersion: ctx.appVersion,
              status: "connected",
              counters: {},
            });
          },
        };
      },
    };

    await runIncomingPluginConformance({
      plugin,
      sampleAction: { actionId: "refresh" },
      authLifecycle: {
        signInActionId: "pause",
        expectedSignedInStatuses: ["paused"],
        signOutActionId: "resume",
        expectedSignedOutStatuses: ["connected"],
      },
    });
  });

  it("passes runOutgoingPluginConformance for a Muse-ready outgoing plugin including auth lifecycle, multi-source isolation, and attachment fault isolation", async () => {
    const plugin = createMuseTemplatePlugin();
    await runOutgoingPluginConformance({
      plugin,
      sampleAction: { actionId: "refresh" },
      authLifecycle: {
        signInActionId: "connect",
        signInPayload: { apiKey: "synthetic-muse-key" },
        expectedSignedInStatuses: ["connected"],
        signOutActionId: "disconnect",
        expectedSignedOutStatuses: ["disconnected"],
      },
      forbiddenDiagnosticSubstrings: ["synthetic-muse-key"],
    });
  });

  it("rejects incoming plugin declaring chatFilters=true without filters API", async () => {
    const brokenPlugin: IncomingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "broken-incoming",
        direction: "incoming",
        displayName: "Broken",
        subtitle: "Missing filters",
        platforms: ["macos", "windows", "linux"],
        capabilities: { chatFilters: true },
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {},
          getSnapshot: () => makeSnapshot("connected", "Connected"),
          onStateChanged: () => () => {},
          onEvents: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };

    await expect(
      runIncomingPluginConformance({ plugin: brokenPlugin }),
    ).rejects.toThrow(/filters/);
  });

  it("rejects outgoing plugin declaring diagnostics=true without exportDiagnostics()", async () => {
    const brokenOutgoing: OutgoingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "broken-diag",
        direction: "outgoing",
        displayName: "Broken Diag",
        subtitle: "Missing exportDiagnostics",
        platforms: ["macos", "windows"],
        capabilities: { diagnostics: true },
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {},
          async ingest() {},
          getSnapshot: () => makeSnapshot("connected", "Connected"),
          onStateChanged: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };

    await expect(
      runOutgoingPluginConformance({ plugin: brokenOutgoing }),
    ).rejects.toThrow(/exportDiagnostics/);
  });

  it("rejects outgoing plugin that fails to isolate attachment readBytes() errors", async () => {
    const unisolated = createMuseTemplatePlugin({ failOnAttachmentReadError: true });
    await expect(runOutgoingPluginConformance({ plugin: unisolated })).rejects.toThrow(
      /conformance_simulated_attachment_read_failure/,
    );
  });

  it("rejects outgoing plugin leaking secret or forbidden substrings in exportDiagnostics()", async () => {
    const leaky = createMuseTemplatePlugin({
      leakInDiagnostics: "secret_token_leaked_123",
    });
    await expect(
      runOutgoingPluginConformance({
        plugin: leaky,
        forbiddenDiagnosticSubstrings: ["secret_token_leaked_123"],
      }),
    ).rejects.toThrow(/exportDiagnostics\(\) must not leak/);
  });

  it("rejects duplicate UiSection ids, mismatched table columns, and invalid configSchema", () => {
    expect(() =>
      assertValidConnectorUiView({
        overviewCard: { metrics: [] },
        sections: [
          { id: "dup", title: "First", blocks: [] },
          { id: "dup", title: "Second", blocks: [] },
        ],
      }),
    ).toThrow(/Duplicate UiSection id/);

    expect(() =>
      assertValidConnectorUiView({
        overviewCard: { metrics: [] },
        sections: [
          {
            id: "tbl",
            title: "Table",
            blocks: [
              {
                type: "table",
                columns: ["A", "B"],
                rows: [["only-one-cell"]],
              },
            ],
          },
        ],
      }),
    ).toThrow(/must match columns length/);

    expect(() =>
      assertValidConfigSchema({
        type: "object",
        properties: "not-an-object",
      }),
    ).toThrow(/properties must be a plain object/);
  });

  it("rejects incoming and outgoing plugins that leak secrets, throw in stop(), return duplicate UiSection ids, or emit unsafe QR URLs", async () => {
    const dupSnapshot = (): ConnectorSnapshot => ({
      status: "connected",
      statusLabel: "Connected",
      uiView: {
        overviewCard: { metrics: [] },
        sections: [
          { id: "dup-sec", title: "First", blocks: [] },
          { id: "dup-sec", title: "Second", blocks: [] },
        ],
      },
    });

    const badStopOut: OutgoingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "bad-stop-out",
        direction: "outgoing",
        displayName: "Bad Stop Out",
        subtitle: "Throws in stop",
        platforms: ["macos", "windows", "linux"],
        capabilities: {},
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {
            throw new Error("conformance_stop_boom_out");
          },
          async ingest() {},
          getSnapshot: () => makeSnapshot("connected", "Connected"),
          onStateChanged: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };
    await expect(runOutgoingPluginConformance({ plugin: badStopOut })).rejects.toThrow(
      /conformance_stop_boom_out/,
    );

    const badStopIn: IncomingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "bad-stop-in",
        direction: "incoming",
        displayName: "Bad Stop In",
        subtitle: "Throws in stop",
        platforms: ["macos", "windows", "linux"],
        capabilities: {},
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {
            throw new Error("conformance_stop_boom_in");
          },
          getSnapshot: () => makeSnapshot("connected", "Connected"),
          onStateChanged: () => () => {},
          onEvents: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };
    await expect(runIncomingPluginConformance({ plugin: badStopIn })).rejects.toThrow(
      /conformance_stop_boom_in/,
    );

    const leakyIn: IncomingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "leaky-in",
        direction: "incoming",
        displayName: "Leaky In",
        subtitle: "Leaks secret in diagnostics",
        platforms: ["macos", "windows", "linux"],
        capabilities: { diagnostics: true },
        configSchema: { type: "object" },
      },
      async create(ctx) {
        return {
          async start() {},
          async stop() {},
          getSnapshot: () => makeSnapshot("connected", "Connected"),
          onStateChanged: () => () => {},
          onEvents: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
          async exportDiagnostics() {
            return {
              ...buildSanitizedDiagnosticsSnapshot({
                appId: `test-${ctx.connectorId}`,
                clientVersion: "0.1.0",
                status: "connected",
                counters: {},
              }),
              recentErrors: [
                {
                  timestamp: "2026-01-15T12:00:00.000Z",
                  errorCode: "leaked_incoming_secret_42",
                },
              ],
            };
          },
        };
      },
    };
    await expect(
      runIncomingPluginConformance({
        plugin: leakyIn,
        forbiddenDiagnosticSubstrings: ["leaked_incoming_secret_42"],
      }),
    ).rejects.toThrow(/exportDiagnostics\(\) must not leak/);

    const dupSectionOut: OutgoingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "dup-sec-out",
        direction: "outgoing",
        displayName: "Dup Sec Out",
        subtitle: "Duplicate sections",
        platforms: ["macos", "windows", "linux"],
        capabilities: {},
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {},
          async ingest() {},
          getSnapshot: dupSnapshot,
          onStateChanged: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };
    await expect(runOutgoingPluginConformance({ plugin: dupSectionOut })).rejects.toThrow(
      /Duplicate UiSection id/,
    );

    const unsafeQrIn: IncomingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "unsafe-qr-in",
        direction: "incoming",
        displayName: "Unsafe QR In",
        subtitle: "Unsafe QR URL",
        platforms: ["macos", "windows", "linux"],
        capabilities: {},
        configSchema: { type: "object" },
      },
      async create() {
        return {
          async start() {},
          async stop() {},
          getSnapshot: () => ({
            status: "connected",
            statusLabel: "Connected",
            uiView: {
              overviewCard: { metrics: [] },
              sections: [
                {
                  id: "qr-sec",
                  title: "QR",
                  blocks: [{ type: "qr", dataUrl: "javascript:alert(1)" }],
                },
              ],
            },
          }),
          onStateChanged: () => () => {},
          onEvents: () => () => {},
          invokeAction: async () => ({ ok: false, errorCode: "unknown_action" }),
        };
      },
    };
    await expect(runIncomingPluginConformance({ plugin: unsafeQrIn })).rejects.toThrow(
      /QR dataUrl must be safe/,
    );
  });
});
