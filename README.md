# Mnevie Desktop Connector

Unified open-source Electron desktop application for [mnevie.com](https://mnevie.com) combining local channel drivers:

- **`packages/channel-texting` (`@mnevie/channel-texting`)**: macOS-only read-only Apple Messages (`~/Library/Messages/chat.db`) reader with optional macOS Contacts enrichment.
- **`packages/channel-whatsapp` (`@mnevie/channel-whatsapp`)**: Cross-platform (macOS + Windows) isolated WhatsApp linked-device worker (`@whiskeysockets/baileys`) with local encrypted Signal key storage.
- **`apps/desktop` (`@mnevie/desktop-connector`)**: Single Electron shell, tray, auto-updater, isolated per-channel storage/secrets, OS gating, and unified UI with channel-specific **Filters** sub-items.

## Architecture & Isolation

- **Shared foundation:** Built on `@mnevie/connector-kit`, `@mnevie/ingestion-protocol` (`schemaVersion: "2.0"`), and `@mnevie/ingestion-client`.
- **Strict driver boundaries:** `packages/channel-texting` contains zero WhatsApp/Baileys code; `packages/channel-whatsapp` contains zero Apple Messages/`chat.db` code; `apps/desktop` imports drivers strictly by package name.
- **Independent channel state:** Each channel maintains its own `installationId`, `generation` fence, encrypted SQLite store, and `SecretStore` namespace.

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
