import { describe, expect, it } from "vitest";
import type {
  ConnectorActionResult,
  ConnectorSnapshot,
  IncomingConnectorPlugin,
  IncomingFilterState,
  OutgoingConnectorPlugin,
} from "../src/index.js";
import {
  runIncomingPluginConformance,
  runOutgoingPluginConformance,
} from "../src/testing/index.js";

function makeSnapshot(statusLabel: string): ConnectorSnapshot {
  return {
    status: "connected",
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

describe("Plugin conformance helpers", () => {
  it("passes runIncomingPluginConformance for a valid incoming plugin", async () => {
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
        capabilities: { chatFilters: true, attachments: true },
        configSchema: { type: "object" },
      },
      async create() {
        const listeners = new Set<(s: ConnectorSnapshot) => void>();
        let snap = makeSnapshot("Connected");
        return {
          async start() {
            snap = makeSnapshot("Running");
            for (const l of listeners) l(snap);
          },
          async stop() {
            snap = makeSnapshot("Stopped");
            for (const l of listeners) l(snap);
          },
          getSnapshot() {
            return snap;
          },
          onStateChanged(listener) {
            listeners.add(listener);
            return () => listeners.delete(listener);
          },
          onEvents() {
            return () => {};
          },
          async invokeAction(actionId): Promise<ConnectorActionResult> {
            if (actionId === "refresh") {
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
        };
      },
    };

    await runIncomingPluginConformance({
      plugin,
      sampleAction: { actionId: "refresh" },
    });
  });

  it("passes runOutgoingPluginConformance for a valid outgoing plugin", async () => {
    const plugin: OutgoingConnectorPlugin = {
      manifest: {
        apiVersion: "1.0",
        id: "mock-outgoing",
        direction: "outgoing",
        displayName: "Mock Outgoing",
        subtitle: "Synthetic test destination",
        platforms: ["macos", "windows", "linux"],
        capabilities: { perSourceInstallations: true },
        configSchema: { type: "object" },
      },
      async create() {
        const listeners = new Set<(s: ConnectorSnapshot) => void>();
        const sources = new Set<string>();
        let snap = makeSnapshot("Ready");
        return {
          async start() {
            snap = makeSnapshot("Connected");
            for (const l of listeners) l(snap);
          },
          async stop() {
            snap = makeSnapshot("Disconnected");
            for (const l of listeners) l(snap);
          },
          async registerSource(source) {
            sources.add(source.id);
          },
          async ingest(sourceId) {
            expect(sources.has(sourceId)).toBe(true);
          },
          getSnapshot() {
            return snap;
          },
          onStateChanged(listener) {
            listeners.add(listener);
            return () => listeners.delete(listener);
          },
          async invokeAction(): Promise<ConnectorActionResult> {
            return { ok: false, errorCode: "unknown_action" };
          },
        };
      },
    };

    await runOutgoingPluginConformance({ plugin });
  });

  it("fails conformance when an incoming plugin declares chatFilters=true without filters API", async () => {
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
          getSnapshot: () => makeSnapshot("Connected"),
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
});
