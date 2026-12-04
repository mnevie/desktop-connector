# Contributing to Messaging Connector

Thank you for contributing to `mnevie/messaging-connector`! All contributions are licensed under the [Apache License, Version 2.0](LICENSE).

## Developer Certificate of Origin (DCO)

Every commit in this repository **must** include a DCO `Signed-off-by` trailer certifying your right to submit the contribution under the [Developer Certificate of Origin v1.1](https://developercertificate.org/):

```bash
git commit -s -m "feat: add connector runtime check"
```

This adds a line of the form:

```text
Signed-off-by: Your Name <you@example.com>
```

## Architectural & OSS Boundaries

1. **Zero private Mnevie core imports:** Only public `Apache-2.0` Mnevie SDKs (`@mnevie/ingestion-protocol`, `@mnevie/ingestion-client`, `@mnevie/connector-kit`) are permitted (`check:boundaries` enforces this).
2. **Directional plugin isolation:** `incoming-*` packages cannot import `outgoing-*`, `@mnevie/ingestion-client`, or other `incoming-*` packages; `outgoing-*` packages cannot import `incoming-*` or other `outgoing-*` packages; `apps/desktop/src/runtime/` and `apps/desktop/src/ui/` must load plugins dynamically via `PluginLoader` and `connectors.config.json`.
3. **Platform isolation:** Direct `process.platform` or `os.platform()` access is forbidden in `src/`; delegate OS-specific behavior to `@mnevie/connector-kit/platform` (enforced by ESLint).
4. **Zero secrets, internal URLs, or PII:** Never commit tokens, WhatsApp auth states, internal cluster addresses, or real user phone numbers/emails/message payloads.

## Authoring a New Connector (Muse / Custom Sinks)

1. Implement `OutgoingConnectorPlugin` (or `IncomingConnectorPlugin`) from `@mnevie/connector-core` in a dedicated `packages/outgoing-*` (or `packages/incoming-*`) workspace.
2. Declare a JSON Schema `manifest.configSchema`:
   - Mark sensitive credentials with `"type": "password"` or `"format": "password"`. The desktop host automatically masks these fields in the **+ Add destination** UI, stores them encrypted via `SecretStore` (`config:<fieldName>`), and keeps `connectors.user.json` plaintext-free.
3. Return declarative `ConnectorUiView` blocks (`banner`, `metrics`, `steps`, `qr`, `code`, `form`, `actions`, `table`) — never raw HTML/JS strings.
4. Run `@mnevie/connector-core/testing` conformance tests (`runOutgoingPluginConformance` / `runIncomingPluginConformance`) in your package's unit test suite to verify `start`/`stop` idempotency, `registerSource`, `ingest` fault isolation, `invokeAction`, `ConnectorUiView` validity, and `exportDiagnostics` sanitization.
5. Register the plugin solely via `apps/desktop/package.json`, `scripts/check-boundaries.mjs` (`ALLOWED_MNEVIE_PACKAGES`), and `apps/desktop/connectors.config.json` (using `"enabled": false` to surface it in **+ Add destination**, or `"enabled": true` to start at boot).

## Local Verification

Before opening a pull request, run:

```bash
pnpm install --frozen-lockfile
pnpm run lint
pnpm run typecheck
pnpm run test
pnpm run package:smoke
pnpm run smoke:electron
```
