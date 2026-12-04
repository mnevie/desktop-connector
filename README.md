# Messaging Connector

Unified open-source Electron desktop application for [mnevie.com](https://mnevie.com) built on a configuration-driven **Incoming / Outgoing** plugin architecture:

- **`packages/connector-core` (`@mnevie/connector-core`)**: Shared Incoming/Outgoing plugin contracts, declarative `ConnectorUiView` / `UiBlock` schemas, `ConnectorAppConfig` loader, `PluginLoader`, `ConnectorRouter`, and conformance test suites (`@mnevie/connector-core/testing`).
- **`packages/incoming-apple-messages` (`@mnevie/incoming-apple-messages`)**: macOS-only read-only Apple Messages (`~/Library/Messages/chat.db`) incoming plugin with optional macOS Contacts enrichment and local chat filters.
- **`packages/incoming-whatsapp` (`@mnevie/incoming-whatsapp`)**: Cross-platform (macOS + Windows) isolated WhatsApp linked-device incoming plugin (`@whiskeysockets/baileys`) with encrypted Signal key storage and local chat filters.
- **`packages/incoming-google-messages` (`@mnevie/incoming-google-messages`)**: Cross-platform (macOS + Windows) clean-room Google Messages for Web incoming plugin (`sms`, `mms`, `rcs`) running in an isolated Electron `utilityProcess` with encrypted session storage, lazy attachment handles, and local chat filters.
- **`packages/outgoing-mnevie` (`@mnevie/outgoing-mnevie`)**: Mnevie cloud sink plugin managing a single shared Mnevie OAuth session, per-source installation bindings and encrypted spools (`registerSource()`), policy sync, and GCS V4 attachment uploads.
- **`apps/desktop` (`@mnevie/messaging-connector`)**: Generalized Electron shell (`DesktopHostService`), tray, auto-updater, startup legacy storage migration (`channels/*` → `incoming/*`), `connectors.config.json` plugin registry, generic `MessagingConnectorBridge` IPC, and schema-driven UI renderer.

## Architecture & Isolation

- **Shared foundation:** Built on `@mnevie/connector-kit` and `@mnevie/ingestion-protocol` (`schemaVersion: "2.0"`).
- **Strict directional boundaries:**
  - `packages/connector-core` cannot import `incoming-*`, `outgoing-*`, or `@mnevie/ingestion-client`.
  - `packages/incoming-*` plugins are source-only: they cannot import `outgoing-*`, `@mnevie/ingestion-client`, or each other.
  - `packages/outgoing-*` plugins cannot import `incoming-*` or each other.
  - `apps/desktop/src/runtime/` and `apps/desktop/src/ui/` load plugins dynamically via `PluginLoader` and `connectors.config.json` with zero static plugin imports or connector-specific UI code.
- **Isolated storage:** Each plugin operates in its own directory (`incoming/<id>/` or `outgoing/<id>/`) with an isolated `AppPaths`, encrypted SQLite store, and `SecretStore` namespace.

## Authoring a New Connector (Muse / Custom Sinks)

New incoming sources and outgoing destinations (such as Muse or custom sinks) plug into Messaging Connector without modifying `DesktopHostService`, `ConnectorRouter`, IPC bridges, or `renderer.ts`.

### 1. Implement `OutgoingConnectorPlugin`

Create a workspace package (e.g. `packages/outgoing-muse`) exporting default `OutgoingConnectorPlugin`:

```ts
import type {
  ConnectorPluginContext,
  OutgoingConnectorInstance,
  OutgoingConnectorPlugin,
} from "@mnevie/connector-core";
import { buildSanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";

export const museOutgoingPlugin: OutgoingConnectorPlugin<{
  endpointUrl?: string;
  apiKey?: string;
}> = {
  manifest: {
    apiVersion: "1.0",
    id: "muse",
    direction: "outgoing",
    displayName: "Muse",
    subtitle: "Custom memory destination",
    platforms: ["macos", "windows", "linux"],
    capabilities: { diagnostics: true, perSourceInstallations: true },
    configSchema: {
      type: "object",
      properties: {
        endpointUrl: { type: "string", title: "Endpoint URL" },
        // Fields with type: "password" or format: "password" are masked in UI,
        // encrypted via ctx.secretStore ("config:<fieldName>"), and never stored in connectors.user.json.
        apiKey: { type: "password", title: "API Key" },
      },
      required: ["endpointUrl", "apiKey"],
      additionalProperties: false,
    },
  },
  async create(ctx: ConnectorPluginContext<{ endpointUrl?: string; apiKey?: string }>): Promise<OutgoingConnectorInstance> {
    const apiKey = ctx.config.apiKey ?? (await ctx.secretStore.getSecret("config:apiKey"));
    // Implement start(), stop(), registerSource(), ingest(), getSnapshot(), onStateChanged(),
    // invokeAction(), and exportDiagnostics() (when capabilities.diagnostics === true).
    // Isolate per-attachment readBytes() errors so one failed attachment never drops a batch.
    return { /* ... */ } as OutgoingConnectorInstance;
  },
};
```

### 2. Verify with `@mnevie/connector-core/testing`

Every plugin must pass the reusable conformance suite exported from `@mnevie/connector-core/testing`:

```ts
import { runOutgoingPluginConformance } from "@mnevie/connector-core/testing";

await runOutgoingPluginConformance({
  plugin: museOutgoingPlugin,
  config: { endpointUrl: "https://muse.example.invalid/ingest", apiKey: "synthetic-key" },
  forbiddenDiagnosticSubstrings: ["synthetic-key"],
});
```

Available helpers in `@mnevie/connector-core/testing`:
- `runOutgoingPluginConformance` / `runIncomingPluginConformance` (manifest & `configSchema` validation, `start`/`stop` idempotency, auth/status lifecycle, `registerSource` & multi-source `ingest` isolation, `LocalAttachmentHandle.readBytes()` fault isolation, `invokeAction`, `ConnectorUiView` schema checks, and `exportDiagnostics` PII/secret redaction)
- `createTestPluginContext` and `createSyntheticNormalizedIncomingEvent`

### 3. Register via Configuration Only

1. Add the package dependency to `apps/desktop/package.json` and allowlist its `@mnevie/...` package name in `scripts/check-boundaries.mjs` (`ALLOWED_MNEVIE_PACKAGES`).
2. Register the plugin in `apps/desktop/connectors.config.json` under `"outgoing"` (or `"incoming"`):
   - Set `"enabled": true` to boot automatically with default routes in `"routes"`.
   - Set `"enabled": false` to expose it as a template in the **Outgoing → + Add destination** catalog; users can configure its `configSchema` form, store encrypted secrets in `SecretStore`, persist non-secret fields to `connectors.user.json`, and hot-load it live without restarting.

## Local Quickstart

```bash
pnpm install --frozen-lockfile
pnpm run lint
pnpm run typecheck
pnpm run test
pnpm run package:smoke
pnpm run smoke:electron
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) and [SECURITY.md](SECURITY.md).
