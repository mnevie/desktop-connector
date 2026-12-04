import assert from "node:assert/strict";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { SanitizedDiagnosticsSnapshotSchema } from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPermissionSettingsUrl,
  getPlatformInfo,
  type PermissionAdapter,
} from "@mnevie/connector-kit/platform";
import { z } from "zod";
import type {
  ConnectorPluginContext,
  ConnectorPluginLogger,
  IncomingConnectorPlugin,
  NormalizedIncomingEvent,
  OutgoingConnectorPlugin,
  OutgoingSourceRegistration,
} from "../contracts.js";
import { validateConnectorPluginManifest } from "../plugin-loader.js";
import type {
  ConnectorActionResult,
  ConnectorSnapshot,
  ConnectorStatus,
  ConnectorUiView,
  IncomingFilterState,
} from "../ui-types.js";

const SAFE_QR_DATA_URL_REGEX =
  /^data:image\/(?:png|jpeg|webp|svg\+xml);base64,[A-Za-z0-9+/=]+$/;

export const ConnectorStatusSchema = z.enum([
  "disconnected",
  "connecting",
  "connected",
  "paused",
  "reconnecting",
  "requires_reconnect",
  "takeover_displaced",
  "update_required",
  "unavailable",
]);

export const UiActionButtonSchema = z.object({
  actionId: z.string().min(1),
  label: z.string().min(1),
  variant: z.enum(["primary", "secondary", "danger"]).optional(),
  disabled: z.boolean().optional(),
  confirmPrompt: z.string().optional(),
  payload: z.record(z.unknown()).optional(),
});

export const UiFormFieldSchema = z.object({
  name: z.string().min(1),
  label: z.string().min(1),
  type: z.enum(["text", "password", "number", "select", "toggle", "checkbox"]),
  value: z.union([z.string(), z.number(), z.boolean()]).optional(),
  placeholder: z.string().optional(),
  required: z.boolean().optional(),
  options: z
    .array(z.object({ label: z.string(), value: z.string() }))
    .optional(),
  min: z.number().optional(),
  max: z.number().optional(),
});

export const UiBlockSchema = z.discriminatedUnion("type", [
  z.object({
    type: z.literal("banner"),
    tone: z.enum(["info", "warn", "error", "ok"]),
    title: z.string().min(1),
    body: z.string().optional(),
    actions: z.array(UiActionButtonSchema).optional(),
  }),
  z.object({
    type: z.literal("metrics"),
    items: z.array(z.object({ label: z.string(), value: z.string() })),
  }),
  z.object({
    type: z.literal("steps"),
    items: z.array(
      z.object({
        id: z.string().min(1),
        title: z.string().min(1),
        description: z.string().optional(),
        status: z.enum(["done", "current", "pending", "blocked"]),
        actions: z.array(UiActionButtonSchema).optional(),
      }),
    ),
  }),
  z.object({
    type: z.literal("qr"),
    dataUrl: z.string().regex(SAFE_QR_DATA_URL_REGEX, "QR dataUrl must be safe base64 image data URI"),
    caption: z.string().optional(),
    expiresAtIso: z.string().optional(),
  }),
  z.object({
    type: z.literal("code"),
    label: z.string().min(1),
    value: z.string(),
    hint: z.string().optional(),
  }),
  z.object({
    type: z.literal("form"),
    actionId: z.string().min(1),
    submitLabel: z.string().min(1),
    fields: z.array(UiFormFieldSchema),
  }),
  z.object({
    type: z.literal("actions"),
    items: z.array(UiActionButtonSchema),
  }),
  z.object({
    type: z.literal("table"),
    columns: z.array(z.string()),
    rows: z.array(z.array(z.string())),
    emptyText: z.string().optional(),
  }),
]);

export const UiSectionSchema = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  description: z.string().optional(),
  blocks: z.array(UiBlockSchema),
});

export const OverviewCardSpecSchema = z.object({
  metrics: z.array(z.object({ label: z.string(), value: z.string() })),
  primaryAction: UiActionButtonSchema.optional(),
  secondaryAction: UiActionButtonSchema.optional(),
});

export const ConnectorUiViewSchema = z.object({
  overviewCard: OverviewCardSpecSchema,
  sections: z.array(UiSectionSchema),
});

export const ConnectorSnapshotSchema = z.object({
  status: ConnectorStatusSchema,
  statusLabel: z.string().min(1),
  queuedEvents: z.number().optional(),
  queueAgeSec: z.number().optional(),
  lastSeenAtIso: z.string().nullable().optional(),
  unavailableReason: z.string().nullable().optional(),
  uiView: ConnectorUiViewSchema,
});

export const ConnectorActionResultSchema = z.object({
  ok: z.boolean(),
  data: z.record(z.unknown()).optional(),
  errorCode: z.string().optional(),
  errorMessage: z.string().optional(),
});

export const ChatFilterItemSchema = z.object({
  externalId: z.string().min(1),
  displayName: z.string(),
  isGroup: z.boolean(),
  excluded: z.boolean(),
  attachmentsEnabled: z.boolean(),
  lastMessageAtIso: z.string().optional(),
});

export const IncomingFilterStateSchema = z.object({
  filterMode: z.enum(["opt_out", "opt_in"]),
  includedCount: z.number().int().nonnegative(),
  excludedCount: z.number().int().nonnegative(),
  chats: z.array(ChatFilterItemSchema),
});

export function assertValidConfigSchema(
  configSchema: Record<string, unknown>,
): Record<string, unknown> {
  assert.ok(
    typeof configSchema === "object" && configSchema !== null && !Array.isArray(configSchema),
    "manifest.configSchema must be a plain object",
  );
  if (configSchema["type"] !== undefined) {
    assert.equal(
      configSchema["type"],
      "object",
      'manifest.configSchema.type (when specified) must be "object"',
    );
  }
  if (configSchema["properties"] !== undefined) {
    const props = configSchema["properties"];
    assert.ok(
      typeof props === "object" && props !== null && !Array.isArray(props),
      "manifest.configSchema.properties must be a plain object",
    );
    for (const [key, prop] of Object.entries(props)) {
      assert.ok(key.trim().length > 0, "configSchema property key must be non-empty");
      assert.ok(
        typeof prop === "object" && prop !== null && !Array.isArray(prop),
        `configSchema.properties["${key}"] must be a plain object`,
      );
      const propRecord = prop as Record<string, unknown>;
      if (propRecord["type"] !== undefined) {
        assert.equal(
          typeof propRecord["type"],
          "string",
          `configSchema.properties["${key}"].type must be a string`,
        );
      }
      if (propRecord["enum"] !== undefined) {
        assert.ok(
          Array.isArray(propRecord["enum"]) && propRecord["enum"].length > 0,
          `configSchema.properties["${key}"].enum must be a non-empty array`,
        );
      }
    }
  }
  if (configSchema["required"] !== undefined) {
    assert.ok(
      Array.isArray(configSchema["required"]) &&
        configSchema["required"].every((item) => typeof item === "string" && item.trim().length > 0),
      "manifest.configSchema.required must be an array of non-empty strings",
    );
  }
  return configSchema;
}

export function assertValidConnectorUiView(view: ConnectorUiView): ConnectorUiView {
  ConnectorUiViewSchema.parse(view);
  const seenSectionIds = new Set<string>();
  for (const section of view.sections) {
    assert.ok(
      !seenSectionIds.has(section.id),
      `Duplicate UiSection id "${section.id}" in ConnectorUiView`,
    );
    seenSectionIds.add(section.id);
    for (const block of section.blocks) {
      if (block.type === "table") {
        for (const [rowIndex, row] of block.rows.entries()) {
          assert.equal(
            row.length,
            block.columns.length,
            `Table block in section "${section.id}" row ${rowIndex} length (${row.length}) must match columns length (${block.columns.length})`,
          );
        }
      }
    }
  }
  return view;
}

export function assertValidConnectorSnapshot(
  snapshot: ConnectorSnapshot,
): ConnectorSnapshot {
  ConnectorSnapshotSchema.parse(snapshot);
  assertValidConnectorUiView(snapshot.uiView);
  return snapshot;
}

export function assertValidIncomingFilterState(
  state: IncomingFilterState,
): IncomingFilterState {
  IncomingFilterStateSchema.parse(state);
  return state;
}

export function assertValidConnectorActionResult(
  result: ConnectorActionResult,
): ConnectorActionResult {
  ConnectorActionResultSchema.parse(result);
  if (!result.ok) {
    assert.ok(
      typeof result.errorCode === "string" || typeof result.errorMessage === "string",
      "Failed ConnectorActionResult (ok: false) must include errorCode or errorMessage",
    );
  }
  return result;
}

export interface TestPluginContextHandle<TConfig = Record<string, unknown>> {
  context: ConnectorPluginContext<TConfig>;
  logs: Array<{ level: "info" | "warn" | "error"; code: string; meta?: unknown }>;
  errors: unknown[];
  cleanup(): void;
}

export function createTestPluginContext<TConfig = Record<string, unknown>>(options: {
  connectorId: string;
  config: TConfig;
  appName?: string;
  appVersion?: string;
  baseDir?: string;
}): TestPluginContextHandle<TConfig> {
  const ownsTempDir = !options.baseDir;
  const baseDir =
    options.baseDir ??
    fs.mkdtempSync(path.join(tmpdir(), `mnevie-conformance-${options.connectorId}-`));
  const paths = createDirectoryAppPaths(baseDir);
  ensureAppDirectories(paths);

  const platformInfo = getPlatformInfo();
  const logs: Array<{ level: "info" | "warn" | "error"; code: string; meta?: unknown }> = [];
  const errors: unknown[] = [];

  const logger: ConnectorPluginLogger = {
    info(code, meta) {
      logs.push({ level: "info", code, meta });
    },
    warn(code, meta) {
      logs.push({ level: "warn", code, meta });
    },
    error(code, err) {
      logs.push({ level: "error", code, meta: err });
    },
  };

  const permissions: PermissionAdapter = {
    getSettingsUrl(kind) {
      return getPermissionSettingsUrl(kind, platformInfo.kind);
    },
    async openSettings() {
      return false;
    },
  };

  const context: ConnectorPluginContext<TConfig> = {
    connectorId: options.connectorId,
    appName: options.appName ?? "Messaging Connector",
    appVersion: options.appVersion ?? "0.1.0-test",
    platform: platformInfo.kind,
    platformInfo,
    config: options.config,
    paths,
    secretStore: createInMemorySecretStore(),
    permissions,
    notifications: createNoopNotificationAdapter(),
    updater: createNoopUpdaterAdapter(),
    async openExternalUrl() {
      // No-op in conformance harness
    },
    logger,
    onError(err) {
      errors.push(err);
    },
  };

  return {
    context,
    logs,
    errors,
    cleanup() {
      if (ownsTempDir) {
        fs.rmSync(baseDir, { recursive: true, force: true });
      }
    },
  };
}

export function createSyntheticNormalizedIncomingEvent(
  sourceId: string,
  overrides?: {
    sourceEventId?: string;
    conversationExternalId?: string;
    text?: string;
    transport?: "whatsapp" | "imessage" | "sms" | "rcs" | "email";
  },
): NormalizedIncomingEvent {
  const nowIso = "2026-01-15T12:00:00.000Z";
  return {
    sourceId,
    receivedAtIso: nowIso,
    event: {
      sourceEventId: overrides?.sourceEventId ?? `conformance-evt-${Date.now()}`,
      kind: "message.created",
      occurredAt: nowIso,
      mode: "live",
      conversation: {
        externalId: overrides?.conversationExternalId ?? "conformance-chat-1",
        type: "direct",
        title: "Conformance Test Contact",
      },
      direction: "inbound",
      sender: {
        externalId: "+15550000100",
        displayName: "Conformance Contact",
        isSelf: false,
        identifiers: [{ type: "phone_e164", value: "+15550000100" }],
      },
      message: {
        transport: overrides?.transport ?? "sms",
        contentType: "text",
        text: overrides?.text ?? "Hello from plugin conformance suite",
      },
    },
  };
}

export interface ConformanceAuthLifecycleOptions {
  signInActionId: string;
  signInPayload?: Record<string, unknown>;
  expectedSignedInStatuses?: readonly ConnectorStatus[];
  signOutActionId?: string;
  signOutPayload?: Record<string, unknown>;
  expectedSignedOutStatuses?: readonly ConnectorStatus[];
}

export interface IncomingConformanceOptions<TConfig = Record<string, unknown>> {
  plugin: IncomingConnectorPlugin<TConfig>;
  config?: TConfig;
  context?: ConnectorPluginContext<TConfig>;
  unknownActionId?: string;
  sampleAction?: { actionId: string; payload?: Record<string, unknown> };
  authLifecycle?: ConformanceAuthLifecycleOptions;
  validateFilters?: boolean;
  forbiddenDiagnosticSubstrings?: readonly string[];
}

export async function runIncomingPluginConformance<TConfig = Record<string, unknown>>(
  options: IncomingConformanceOptions<TConfig>,
): Promise<void> {
  const { plugin } = options;
  const manifest = validateConnectorPluginManifest(plugin.manifest);
  assert.equal(manifest.apiVersion, "1.0");
  assert.equal(manifest.direction, "incoming");
  assertValidConfigSchema(manifest.configSchema);

  const ctxHandle = options.context
    ? null
    : createTestPluginContext({
        connectorId: manifest.id,
        config: (options.config ?? manifest.defaultConfig ?? {}) as TConfig,
      });

  const ctx = options.context ?? ctxHandle!.context;

  try {
    const instance = await plugin.create(ctx);
    assert.equal(typeof instance.start, "function");
    assert.equal(typeof instance.stop, "function");
    assert.equal(typeof instance.getSnapshot, "function");
    assert.equal(typeof instance.onStateChanged, "function");
    assert.equal(typeof instance.onEvents, "function");
    assert.equal(typeof instance.invokeAction, "function");

    const initialSnapshot = assertValidConnectorSnapshot(instance.getSnapshot());
    assert.ok(initialSnapshot.uiView.overviewCard);

    const stateEventsA: ConnectorSnapshot[] = [];
    const stateEventsB: ConnectorSnapshot[] = [];
    const unsubscribeStateA = instance.onStateChanged((snapshot) => {
      stateEventsA.push(assertValidConnectorSnapshot(snapshot));
    });
    const unsubscribeStateB = instance.onStateChanged((snapshot) => {
      stateEventsB.push(assertValidConnectorSnapshot(snapshot));
    });
    assert.equal(typeof unsubscribeStateA, "function");
    assert.equal(typeof unsubscribeStateB, "function");

    const receivedBatches: NormalizedIncomingEvent[][] = [];
    const unsubscribeEvents = instance.onEvents((events) => {
      receivedBatches.push(events.slice());
    });
    assert.equal(typeof unsubscribeEvents, "function");

    await instance.start();
    // start() must be idempotent
    await instance.start();

    assertValidConnectorSnapshot(instance.getSnapshot());

    const unknownResult = assertValidConnectorActionResult(
      await instance.invokeAction(options.unknownActionId ?? "__conformance_unknown_action__"),
    );
    assert.equal(unknownResult.ok, false);

    if (options.sampleAction) {
      const actionRes = await instance.invokeAction(
        options.sampleAction.actionId,
        options.sampleAction.payload,
      );
      assertValidConnectorActionResult(actionRes);
      assertValidConnectorSnapshot(instance.getSnapshot());
    }

    if (options.authLifecycle) {
      const signInRes = assertValidConnectorActionResult(
        await instance.invokeAction(
          options.authLifecycle.signInActionId,
          options.authLifecycle.signInPayload,
        ),
      );
      assert.equal(signInRes.ok, true, "authLifecycle.signInActionId must return ok: true");
      const signedInSnap = assertValidConnectorSnapshot(instance.getSnapshot());
      if (options.authLifecycle.expectedSignedInStatuses?.length) {
        assert.ok(
          options.authLifecycle.expectedSignedInStatuses.includes(signedInSnap.status),
          `Expected status after sign-in to be one of [${options.authLifecycle.expectedSignedInStatuses.join(", ")}], got "${signedInSnap.status}"`,
        );
      }
      if (options.authLifecycle.signOutActionId) {
        const signOutRes = assertValidConnectorActionResult(
          await instance.invokeAction(
            options.authLifecycle.signOutActionId,
            options.authLifecycle.signOutPayload,
          ),
        );
        assert.equal(signOutRes.ok, true, "authLifecycle.signOutActionId must return ok: true");
        const signedOutSnap = assertValidConnectorSnapshot(instance.getSnapshot());
        if (options.authLifecycle.expectedSignedOutStatuses?.length) {
          assert.ok(
            options.authLifecycle.expectedSignedOutStatuses.includes(signedOutSnap.status),
            `Expected status after sign-out to be one of [${options.authLifecycle.expectedSignedOutStatuses.join(", ")}], got "${signedOutSnap.status}"`,
          );
        }
      }
    }

    if (manifest.capabilities.chatFilters && options.validateFilters !== false) {
      assert.ok(
        instance.filters,
        "Incoming plugin declaring capabilities.chatFilters=true must provide instance.filters",
      );
      assert.equal(typeof instance.filters.getFilterState, "function");
      assert.equal(typeof instance.filters.setFilterMode, "function");
      assert.equal(typeof instance.filters.toggleChatExcluded, "function");
      assert.equal(typeof instance.filters.toggleChatAttachments, "function");
      assert.equal(typeof instance.filters.refreshChats, "function");
      assertValidIncomingFilterState(instance.filters.getFilterState());
    }

    if (manifest.capabilities.diagnostics) {
      assert.equal(
        typeof instance.exportDiagnostics,
        "function",
        "Incoming plugin declaring capabilities.diagnostics=true must implement exportDiagnostics()",
      );
      const diag = await instance.exportDiagnostics!();
      SanitizedDiagnosticsSnapshotSchema.parse(diag);
      const serialized = JSON.stringify(diag);
      for (const forbidden of options.forbiddenDiagnosticSubstrings ?? []) {
        assert.ok(
          !serialized.includes(forbidden),
          "exportDiagnostics() must not leak forbidden content or secrets",
        );
      }
    }

    unsubscribeStateA();
    const stateCountAAtUnsubscribe = stateEventsA.length;
    unsubscribeEvents();

    await instance.stop();
    // stop() must be idempotent
    await instance.stop();
    assertValidConnectorSnapshot(instance.getSnapshot());
    assert.equal(
      stateEventsA.length,
      stateCountAAtUnsubscribe,
      "Unsubscribed onStateChanged listener must not receive events after unsubscribe",
    );
    unsubscribeStateB();
  } finally {
    ctxHandle?.cleanup();
  }
}

export interface OutgoingConformanceOptions<TConfig = Record<string, unknown>> {
  plugin: OutgoingConnectorPlugin<TConfig>;
  config?: TConfig;
  context?: ConnectorPluginContext<TConfig>;
  sourceRegistration?: OutgoingSourceRegistration;
  skipSecondarySource?: boolean;
  sampleEvents?: readonly NormalizedIncomingEvent[];
  testFaultIsolation?: boolean;
  unknownActionId?: string;
  sampleAction?: { actionId: string; payload?: Record<string, unknown> };
  authLifecycle?: ConformanceAuthLifecycleOptions;
  forbiddenDiagnosticSubstrings?: readonly string[];
}

export async function runOutgoingPluginConformance<TConfig = Record<string, unknown>>(
  options: OutgoingConformanceOptions<TConfig>,
): Promise<void> {
  const { plugin } = options;
  const manifest = validateConnectorPluginManifest(plugin.manifest);
  assert.equal(manifest.apiVersion, "1.0");
  assert.equal(manifest.direction, "outgoing");
  assertValidConfigSchema(manifest.configSchema);

  const ctxHandle = options.context
    ? null
    : createTestPluginContext({
        connectorId: manifest.id,
        config: (options.config ?? manifest.defaultConfig ?? {}) as TConfig,
      });

  const ctx = options.context ?? ctxHandle!.context;

  try {
    const instance = await plugin.create(ctx);
    assert.equal(typeof instance.start, "function");
    assert.equal(typeof instance.stop, "function");
    assert.equal(typeof instance.ingest, "function");
    assert.equal(typeof instance.getSnapshot, "function");
    assert.equal(typeof instance.onStateChanged, "function");
    assert.equal(typeof instance.invokeAction, "function");

    assertValidConnectorSnapshot(instance.getSnapshot());

    const stateEventsA: ConnectorSnapshot[] = [];
    const stateEventsB: ConnectorSnapshot[] = [];
    const unsubscribeStateA = instance.onStateChanged((snapshot) => {
      stateEventsA.push(assertValidConnectorSnapshot(snapshot));
    });
    const unsubscribeStateB = instance.onStateChanged((snapshot) => {
      stateEventsB.push(assertValidConnectorSnapshot(snapshot));
    });
    assert.equal(typeof unsubscribeStateA, "function");
    assert.equal(typeof unsubscribeStateB, "function");

    const sourceReg: OutgoingSourceRegistration = options.sourceRegistration ?? {
      id: "conformance-source",
      displayName: "Conformance Source",
      kind: "sms",
    };
    const secondarySourceReg: OutgoingSourceRegistration = {
      id: `${sourceReg.id}-secondary`,
      displayName: `${sourceReg.displayName} Secondary`,
      kind: "whatsapp",
    };

    if (typeof instance.registerSource === "function") {
      await instance.registerSource(sourceReg);
      // registerSource must be idempotent for the same source id
      await instance.registerSource(sourceReg);
      if (!options.skipSecondarySource) {
        await instance.registerSource(secondarySourceReg);
      }
    }

    await instance.start();
    // start() must be idempotent
    await instance.start();

    assertValidConnectorSnapshot(instance.getSnapshot());

    const syntheticText = "Hello from plugin conformance suite";
    const events = options.sampleEvents ?? [
      createSyntheticNormalizedIncomingEvent(sourceReg.id, { text: syntheticText }),
    ];
    await instance.ingest(sourceReg.id, events);
    await instance.ingest(sourceReg.id, []);
    if (!options.skipSecondarySource && typeof instance.registerSource === "function") {
      await instance.ingest(secondarySourceReg.id, [
        createSyntheticNormalizedIncomingEvent(secondarySourceReg.id, {
          sourceEventId: "conformance-secondary-evt-1",
          transport: "whatsapp",
          text: syntheticText,
        }),
      ]);
    }

    if (options.testFaultIsolation !== false) {
      const nowIso = "2026-01-15T12:00:00.000Z";
      const faultIsolatedEvent: NormalizedIncomingEvent = {
        sourceId: sourceReg.id,
        receivedAtIso: nowIso,
        event: {
          sourceEventId: "conformance-fault-att-evt-1",
          kind: "message.created",
          occurredAt: nowIso,
          mode: "live",
          conversation: {
            externalId: "conformance-chat-1",
            type: "direct",
            title: "Conformance Test Contact",
          },
          direction: "inbound",
          sender: {
            externalId: "+15550000100",
            displayName: "Conformance Contact",
            isSelf: false,
            identifiers: [{ type: "phone_e164", value: "+15550000100" }],
          },
          message: {
            transport: "sms",
            contentType: "image",
            text: syntheticText,
            attachments: [
              {
                kind: "image",
                uploaded: false,
                mimeType: "image/png",
                sizeBytes: 128,
              },
            ],
          },
        },
        attachments: [
          {
            attachmentId: "conformance-failing-att",
            mimeType: "image/png",
            sizeBytes: 128,
            async readBytes() {
              throw new Error("conformance_simulated_attachment_read_failure");
            },
          },
        ],
      };
      await instance.ingest(sourceReg.id, [faultIsolatedEvent]);
    }

    assertValidConnectorSnapshot(instance.getSnapshot());

    const unknownResult = assertValidConnectorActionResult(
      await instance.invokeAction(options.unknownActionId ?? "__conformance_unknown_action__"),
    );
    assert.equal(unknownResult.ok, false);

    if (options.sampleAction) {
      const actionRes = await instance.invokeAction(
        options.sampleAction.actionId,
        options.sampleAction.payload,
      );
      assertValidConnectorActionResult(actionRes);
      assertValidConnectorSnapshot(instance.getSnapshot());
    }

    if (options.authLifecycle) {
      const signInRes = assertValidConnectorActionResult(
        await instance.invokeAction(
          options.authLifecycle.signInActionId,
          options.authLifecycle.signInPayload,
        ),
      );
      assert.equal(signInRes.ok, true, "authLifecycle.signInActionId must return ok: true");
      const signedInSnap = assertValidConnectorSnapshot(instance.getSnapshot());
      if (options.authLifecycle.expectedSignedInStatuses?.length) {
        assert.ok(
          options.authLifecycle.expectedSignedInStatuses.includes(signedInSnap.status),
          `Expected status after sign-in to be one of [${options.authLifecycle.expectedSignedInStatuses.join(", ")}], got "${signedInSnap.status}"`,
        );
      }
      if (options.authLifecycle.signOutActionId) {
        const signOutRes = assertValidConnectorActionResult(
          await instance.invokeAction(
            options.authLifecycle.signOutActionId,
            options.authLifecycle.signOutPayload,
          ),
        );
        assert.equal(signOutRes.ok, true, "authLifecycle.signOutActionId must return ok: true");
        const signedOutSnap = assertValidConnectorSnapshot(instance.getSnapshot());
        if (options.authLifecycle.expectedSignedOutStatuses?.length) {
          assert.ok(
            options.authLifecycle.expectedSignedOutStatuses.includes(signedOutSnap.status),
            `Expected status after sign-out to be one of [${options.authLifecycle.expectedSignedOutStatuses.join(", ")}], got "${signedOutSnap.status}"`,
          );
        }
      }
    }

    if (manifest.capabilities.diagnostics) {
      assert.equal(
        typeof instance.exportDiagnostics,
        "function",
        "Outgoing plugin declaring capabilities.diagnostics=true must implement exportDiagnostics()",
      );
      const diag = await instance.exportDiagnostics!();
      SanitizedDiagnosticsSnapshotSchema.parse(diag);
      const serialized = JSON.stringify(diag);
      assert.ok(
        !serialized.includes(syntheticText),
        "exportDiagnostics() must not leak raw message text",
      );
      for (const forbidden of options.forbiddenDiagnosticSubstrings ?? []) {
        assert.ok(
          !serialized.includes(forbidden),
          "exportDiagnostics() must not leak forbidden content or secrets",
        );
      }
    }

    unsubscribeStateA();
    const stateCountAAtUnsubscribe = stateEventsA.length;
    await instance.stop();
    // stop() must be idempotent
    await instance.stop();
    assertValidConnectorSnapshot(instance.getSnapshot());
    assert.equal(
      stateEventsA.length,
      stateCountAAtUnsubscribe,
      "Unsubscribed onStateChanged listener must not receive events after unsubscribe",
    );
    unsubscribeStateB();
  } finally {
    ctxHandle?.cleanup();
  }
}
