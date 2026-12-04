import { z } from "zod";
import {
  deepMergeRecords,
  type ConnectorAppConfig,
  type ConnectorPluginEntryConfig,
} from "./config.js";
import type {
  IncomingConnectorPlugin,
  OutgoingConnectorPlugin,
} from "./contracts.js";
import type {
  ConnectorDirection,
  ConnectorPluginManifest,
  PlatformKind,
} from "./ui-types.js";

export const PlatformKindSchema = z.enum(["macos", "windows", "linux"]);
export const ConnectorDirectionSchema = z.enum(["incoming", "outgoing"]);

export const ConnectorCapabilitiesSchema = z.object({
  chatFilters: z.boolean().optional(),
  attachments: z.boolean().optional(),
  syncWindow: z.boolean().optional(),
  diagnostics: z.boolean().optional(),
  perSourceInstallations: z.boolean().optional(),
});

export const ConnectorPluginManifestSchema = z.object({
  apiVersion: z.literal("1.0"),
  id: z
    .string()
    .trim()
    .min(1)
    .regex(/^[a-z0-9][a-z0-9-]*$/, "Manifest id must be lowercase alphanumeric/hyphenated"),
  direction: ConnectorDirectionSchema,
  displayName: z.string().trim().min(1),
  subtitle: z.string().trim().min(1),
  platforms: z.array(PlatformKindSchema).min(1),
  capabilities: ConnectorCapabilitiesSchema,
  configSchema: z.record(z.unknown()),
  defaultConfig: z.record(z.unknown()).optional(),
});

export class PluginLoadError extends Error {
  readonly code: string;
  readonly connectorId: string;
  readonly packageName: string;

  constructor(
    code: string,
    connectorId: string,
    packageName: string,
    message: string,
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = "PluginLoadError";
    this.code = code;
    this.connectorId = connectorId;
    this.packageName = packageName;
  }
}

export interface PluginLoaderOptions {
  /**
   * Host-controlled dynamic importer, e.g. `(pkg) => import(pkg)` in `apps/desktop`,
   * so module resolution stays anchored in the Electron app / ASAR bundle.
   */
  importer: (packageName: string) => Promise<unknown>;
  /** Optional in-memory module/plugin overrides keyed by package name or connector id (for tests). */
  overrides?: Record<string, unknown>;
}

export interface LoadedIncomingPluginDescriptor {
  entry: ConnectorPluginEntryConfig;
  manifest: ConnectorPluginManifest & { direction: "incoming" };
  plugin: IncomingConnectorPlugin;
  available: boolean;
  unavailableReason: string | null;
  resolvedConfig: Record<string, unknown>;
}

export interface LoadedOutgoingPluginDescriptor {
  entry: ConnectorPluginEntryConfig;
  manifest: ConnectorPluginManifest & { direction: "outgoing" };
  plugin: OutgoingConnectorPlugin;
  available: boolean;
  unavailableReason: string | null;
  resolvedConfig: Record<string, unknown>;
}

export type LoadedPluginDescriptor<TDirection extends ConnectorDirection = ConnectorDirection> =
  TDirection extends "incoming"
    ? LoadedIncomingPluginDescriptor
    : LoadedOutgoingPluginDescriptor;

export interface LoadedConfiguredPlugins {
  incoming: LoadedIncomingPluginDescriptor[];
  outgoing: LoadedOutgoingPluginDescriptor[];
}

export function validateConnectorPluginManifest(raw: unknown): ConnectorPluginManifest {
  return ConnectorPluginManifestSchema.parse(raw);
}

export function isPluginAvailableOnPlatform(
  manifest: ConnectorPluginManifest,
  platform: PlatformKind,
): boolean {
  return manifest.platforms.includes(platform);
}

function isPluginCandidate(
  value: unknown,
): value is { manifest: unknown; create: unknown } {
  return (
    typeof value === "object" &&
    value !== null &&
    "manifest" in value &&
    "create" in value
  );
}

function extractPluginExport(
  loadedModule: unknown,
  connectorId: string,
  packageName: string,
): { manifest: ConnectorPluginManifest; create: (...args: never[]) => unknown } {
  let candidate: unknown = null;

  if (typeof loadedModule === "object" && loadedModule !== null) {
    const modRecord = loadedModule as Record<string, unknown>;
    if (isPluginCandidate(modRecord["default"])) {
      candidate = modRecord["default"];
    } else if (isPluginCandidate(modRecord["plugin"])) {
      candidate = modRecord["plugin"];
    } else if (isPluginCandidate(loadedModule)) {
      candidate = loadedModule;
    }
  }

  if (!isPluginCandidate(candidate)) {
    throw new PluginLoadError(
      "invalid_plugin_export",
      connectorId,
      packageName,
      `Module "${packageName}" for connector "${connectorId}" does not export a valid default or named "plugin" object`,
    );
  }

  if (typeof candidate.create !== "function") {
    throw new PluginLoadError(
      "invalid_plugin_factory",
      connectorId,
      packageName,
      `Plugin "${packageName}" for connector "${connectorId}" is missing a create(ctx) function`,
    );
  }

  let manifest: ConnectorPluginManifest;
  try {
    manifest = validateConnectorPluginManifest(candidate.manifest);
  } catch (err) {
    throw new PluginLoadError(
      "invalid_plugin_manifest",
      connectorId,
      packageName,
      `Plugin "${packageName}" for connector "${connectorId}" has an invalid manifest: ${
        err instanceof Error ? err.message : String(err)
      }`,
      { cause: err },
    );
  }

  return {
    manifest,
    create: candidate.create as (...args: never[]) => unknown,
  };
}

export class PluginLoader {
  private readonly importer: (packageName: string) => Promise<unknown>;
  private readonly overrides: Record<string, unknown>;

  constructor(options: PluginLoaderOptions) {
    if (typeof options?.importer !== "function") {
      throw new TypeError("PluginLoader requires an importer function");
    }
    this.importer = options.importer;
    this.overrides = options.overrides ?? {};
  }

  async loadPlugin<TDirection extends ConnectorDirection>(
    entry: ConnectorPluginEntryConfig,
    expectedDirection: TDirection,
    platform: PlatformKind,
  ): Promise<LoadedPluginDescriptor<TDirection>> {
    let rawModule: unknown;
    if (Object.prototype.hasOwnProperty.call(this.overrides, entry.package)) {
      rawModule = this.overrides[entry.package];
    } else if (Object.prototype.hasOwnProperty.call(this.overrides, entry.id)) {
      rawModule = this.overrides[entry.id];
    } else {
      try {
        rawModule = await this.importer(entry.package);
      } catch (err) {
        throw new PluginLoadError(
          "plugin_import_failed",
          entry.id,
          entry.package,
          `Failed to import plugin package "${entry.package}" for connector "${entry.id}": ${
            err instanceof Error ? err.message : String(err)
          }`,
          { cause: err },
        );
      }
    }

    const extracted = extractPluginExport(rawModule, entry.id, entry.package);
    const { manifest } = extracted;

    if (manifest.id !== entry.id) {
      throw new PluginLoadError(
        "plugin_id_mismatch",
        entry.id,
        entry.package,
        `Plugin package "${entry.package}" manifest.id "${manifest.id}" does not match configured id "${entry.id}"`,
      );
    }

    if (manifest.direction !== expectedDirection) {
      throw new PluginLoadError(
        "plugin_direction_mismatch",
        entry.id,
        entry.package,
        `Plugin "${entry.id}" (${entry.package}) has direction "${manifest.direction}", expected "${expectedDirection}"`,
      );
    }

    const available = isPluginAvailableOnPlatform(manifest, platform);
    const unavailableReason = available
      ? null
      : `${manifest.displayName} is only available on ${manifest.platforms.join(", ")} (current platform: ${platform}).`;

    const resolvedConfig = deepMergeRecords(
      manifest.defaultConfig ?? {},
      entry.config ?? {},
    );

    const pluginObj =
      Object.prototype.hasOwnProperty.call(
        typeof rawModule === "object" && rawModule !== null
          ? (rawModule as Record<string, unknown>)
          : {},
        "default",
      ) &&
      isPluginCandidate((rawModule as Record<string, unknown>)["default"])
        ? (rawModule as Record<string, unknown>)["default"]
        : typeof rawModule === "object" &&
            rawModule !== null &&
            isPluginCandidate((rawModule as Record<string, unknown>)["plugin"])
          ? (rawModule as Record<string, unknown>)["plugin"]
          : rawModule;

    return {
      entry,
      manifest: manifest as ConnectorPluginManifest & { direction: TDirection },
      plugin: pluginObj as TDirection extends "incoming"
        ? IncomingConnectorPlugin
        : OutgoingConnectorPlugin,
      available,
      unavailableReason,
      resolvedConfig,
    } as LoadedPluginDescriptor<TDirection>;
  }

  async loadConfiguredPlugins(
    config: ConnectorAppConfig,
    platform: PlatformKind,
  ): Promise<LoadedConfiguredPlugins> {
    const incoming: LoadedIncomingPluginDescriptor[] = [];
    for (const entry of config.incoming) {
      incoming.push(await this.loadPlugin(entry, "incoming", platform));
    }

    const outgoing: LoadedOutgoingPluginDescriptor[] = [];
    for (const entry of config.outgoing) {
      outgoing.push(await this.loadPlugin(entry, "outgoing", platform));
    }

    return { incoming, outgoing };
  }
}
