import { describe, expect, it } from "vitest";
import {
  PluginLoadError,
  PluginLoader,
  parseConnectorAppConfig,
  type ConnectorPluginManifest,
  type IncomingConnectorPlugin,
  type OutgoingConnectorPlugin,
} from "../src/index.js";

function makeIncomingPlugin(
  overrides?: Partial<ConnectorPluginManifest>,
): IncomingConnectorPlugin {
  return {
    manifest: {
      apiVersion: "1.0",
      id: "apple-messages",
      direction: "incoming",
      displayName: "Apple Messages",
      subtitle: "Local macOS Messages",
      platforms: ["macos"],
      capabilities: { chatFilters: true, attachments: true },
      configSchema: { type: "object" },
      defaultConfig: { watchChatDb: true, pollMs: 1500 },
      ...overrides,
    } as ConnectorPluginManifest & { direction: "incoming" },
    async create() {
      throw new Error("not called in loader test");
    },
  };
}

function makeOutgoingPlugin(
  overrides?: Partial<ConnectorPluginManifest>,
): OutgoingConnectorPlugin {
  return {
    manifest: {
      apiVersion: "1.0",
      id: "mnevie",
      direction: "outgoing",
      displayName: "Mnevie",
      subtitle: "Mnevie Ingestion Cloud",
      platforms: ["macos", "windows", "linux"],
      capabilities: { perSourceInstallations: true, diagnostics: true },
      configSchema: { type: "object" },
      defaultConfig: { ingestBaseUrl: "https://ingest.mnevie.com" },
      ...overrides,
    } as ConnectorPluginManifest & { direction: "outgoing" },
    async create() {
      throw new Error("not called in loader test");
    },
  };
}

describe("PluginLoader", () => {
  it("loads default and named plugin exports, merges defaultConfig, and checks platform availability", async () => {
    const incoming = makeIncomingPlugin();
    const outgoing = makeOutgoingPlugin();
    const imported: string[] = [];

    const loader = new PluginLoader({
      async importer(pkgName) {
        imported.push(pkgName);
        if (pkgName === "@mnevie/incoming-apple-messages") {
          return { default: incoming };
        }
        if (pkgName === "@mnevie/outgoing-mnevie") {
          return { plugin: outgoing };
        }
        throw new Error(`Unknown package ${pkgName}`);
      },
    });

    const config = parseConnectorAppConfig({
      incoming: [
        {
          id: "apple-messages",
          package: "@mnevie/incoming-apple-messages",
          enabled: true,
          config: { pollMs: 2500 },
        },
      ],
      outgoing: [
        {
          id: "mnevie",
          package: "@mnevie/outgoing-mnevie",
          enabled: true,
          config: {},
        },
      ],
      routes: [],
    });

    const loadedWindows = await loader.loadConfiguredPlugins(config, "windows");
    expect(imported).toEqual([
      "@mnevie/incoming-apple-messages",
      "@mnevie/outgoing-mnevie",
    ]);

    expect(loadedWindows.incoming[0]?.available).toBe(false);
    expect(loadedWindows.incoming[0]?.unavailableReason).toContain("macos");
    expect(loadedWindows.incoming[0]?.resolvedConfig).toEqual({
      watchChatDb: true,
      pollMs: 2500,
    });
    expect(loadedWindows.outgoing[0]?.available).toBe(true);
    expect(loadedWindows.outgoing[0]?.unavailableReason).toBeNull();

    const loadedMac = await loader.loadConfiguredPlugins(config, "macos");
    expect(loadedMac.incoming[0]?.available).toBe(true);
    expect(loadedMac.incoming[0]?.unavailableReason).toBeNull();
  });

  it("supports test overrides without invoking importer", async () => {
    const outgoing = makeOutgoingPlugin();
    const loader = new PluginLoader({
      async importer() {
        throw new Error("importer should not be called when override matches");
      },
      overrides: {
        "@mnevie/outgoing-mnevie": { default: outgoing },
      },
    });

    const descriptor = await loader.loadPlugin(
      {
        id: "mnevie",
        package: "@mnevie/outgoing-mnevie",
        enabled: true,
        config: {},
      },
      "outgoing",
      "macos",
    );
    expect(descriptor.manifest.id).toBe("mnevie");
  });

  it("rejects mismatched id, mismatched direction, invalid apiVersion, or missing exports", async () => {
    const loader = new PluginLoader({
      async importer(pkg) {
        if (pkg === "bad-export") return {};
        if (pkg === "bad-version") {
          return {
            default: {
              manifest: {
                ...makeIncomingPlugin().manifest,
                apiVersion: "2.0",
              },
              create: async () => ({}),
            },
          };
        }
        if (pkg === "wrong-id") {
          return { default: makeIncomingPlugin({ id: "other-id" }) };
        }
        if (pkg === "wrong-dir") {
          return { default: makeOutgoingPlugin({ id: "apple-messages" }) };
        }
        throw new Error("module not found");
      },
    });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "missing-pkg", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "plugin_import_failed", name: "PluginLoadError" });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "bad-export", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toBeInstanceOf(PluginLoadError);

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "bad-version", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "invalid_plugin_manifest" });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "wrong-id", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "plugin_id_mismatch" });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "wrong-dir", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "plugin_direction_mismatch" });
  });

  it("rejects non-function create, empty platforms, and supports direct exports and id-keyed overrides", async () => {
    const loader = new PluginLoader({
      async importer(pkg) {
        if (pkg === "non-fn-create") {
          return {
            default: {
              manifest: makeIncomingPlugin().manifest,
              create: "not-a-function",
            },
          };
        }
        if (pkg === "empty-platforms") {
          return {
            default: makeIncomingPlugin({ platforms: [] }),
          };
        }
        if (pkg === "direct-export") {
          return makeIncomingPlugin({ platforms: ["linux"] });
        }
        throw new Error(`unexpected import ${pkg}`);
      },
      overrides: {
        mnevie: makeOutgoingPlugin({ platforms: ["windows"] }),
      },
    });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "non-fn-create", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "invalid_plugin_factory" });

    await expect(
      loader.loadPlugin(
        { id: "apple-messages", package: "empty-platforms", enabled: true, config: {} },
        "incoming",
        "macos",
      ),
    ).rejects.toMatchObject({ code: "invalid_plugin_manifest" });

    const direct = await loader.loadPlugin(
      { id: "apple-messages", package: "direct-export", enabled: true, config: {} },
      "incoming",
      "macos",
    );
    expect(direct.available).toBe(false);
    expect(direct.unavailableReason).toContain("linux");

    const byId = await loader.loadPlugin(
      { id: "mnevie", package: "@mnevie/outgoing-mnevie", enabled: true, config: {} },
      "outgoing",
      "windows",
    );
    expect(byId.available).toBe(true);
    expect(byId.unavailableReason).toBeNull();
  });
});
