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
