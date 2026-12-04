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
  ConnectorSnapshot,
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

export function assertValidConnectorUiView(view: ConnectorUiView): ConnectorUiView {
  ConnectorUiViewSchema.parse(view);
  return view;
}

export function assertValidConnectorSnapshot(
  snapshot: ConnectorSnapshot,
): ConnectorSnapshot {
  ConnectorSnapshotSchema.parse(snapshot);
  return snapshot;
}

export function assertValidIncomingFilterState(
  state: IncomingFilterState,
): IncomingFilterState {
  IncomingFilterStateSchema.parse(state);
  return state;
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

export interface IncomingConformanceOptions<TConfig = Record<string, unknown>> {
  plugin: IncomingConnectorPlugin<TConfig>;
  config?: TConfig;
  context?: ConnectorPluginContext<TConfig>;
  unknownActionId?: string;
  sampleAction?: { actionId: string; payload?: Record<string, unknown> };
  validateFilters?: boolean;
}

export async function runIncomingPluginConformance<TConfig = Record<string, unknown>>(
  options: IncomingConformanceOptions<TConfig>,
): Promise<void> {
  const { plugin } = options;
  const manifest = validateConnectorPluginManifest(plugin.manifest);
  assert.equal(manifest.apiVersion, "1.0");
  assert.equal(manifest.direction, "incoming");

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

    const stateEvents: ConnectorSnapshot[] = [];
    const unsubscribeState = instance.onStateChanged((snapshot) => {
      stateEvents.push(assertValidConnectorSnapshot(snapshot));
    });
    assert.equal(typeof unsubscribeState, "function");

    const receivedBatches: NormalizedIncomingEvent[][] = [];
    const unsubscribeEvents = instance.onEvents((events) => {
      receivedBatches.push(events.slice());
    });
    assert.equal(typeof unsubscribeEvents, "function");

    await instance.start();
    // start() must be idempotent
    await instance.start();

    assertValidConnectorSnapshot(instance.getSnapshot());

    const unknownResult = await instance.invokeAction(
      options.unknownActionId ?? "__conformance_unknown_action__",
    );
    ConnectorActionResultSchema.parse(unknownResult);
    assert.equal(unknownResult.ok, false);
    assert.ok(
      typeof unknownResult.errorCode === "string" ||
        typeof unknownResult.errorMessage === "string",
      "Unknown invokeAction result must include errorCode or errorMessage",
    );

    if (options.sampleAction) {
      const actionRes = await instance.invokeAction(
        options.sampleAction.actionId,
        options.sampleAction.payload,
      );
      ConnectorActionResultSchema.parse(actionRes);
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

    if (manifest.capabilities.diagnostics && typeof instance.exportDiagnostics === "function") {
      const diag = await instance.exportDiagnostics();
      SanitizedDiagnosticsSnapshotSchema.parse(diag);
    }

    unsubscribeState();
    unsubscribeEvents();

    const stateCountAtUnsubscribe = stateEvents.length;
    await instance.stop();
    // stop() must be idempotent
    await instance.stop();
    assert.equal(
      stateEvents.length,
      stateCountAtUnsubscribe,
      "Unsubscribed onStateChanged listener must not receive events after unsubscribe",
    );
  } finally {
    ctxHandle?.cleanup();
  }
}

export interface OutgoingConformanceOptions<TConfig = Record<string, unknown>> {
  plugin: OutgoingConnectorPlugin<TConfig>;
  config?: TConfig;
  context?: ConnectorPluginContext<TConfig>;
  sourceRegistration?: OutgoingSourceRegistration;
  sampleEvents?: readonly NormalizedIncomingEvent[];
  unknownActionId?: string;
  sampleAction?: { actionId: string; payload?: Record<string, unknown> };
}

export async function runOutgoingPluginConformance<TConfig = Record<string, unknown>>(
  options: OutgoingConformanceOptions<TConfig>,
): Promise<void> {
  const { plugin } = options;
  const manifest = validateConnectorPluginManifest(plugin.manifest);
  assert.equal(manifest.apiVersion, "1.0");
  assert.equal(manifest.direction, "outgoing");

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

    const stateEvents: ConnectorSnapshot[] = [];
    const unsubscribeState = instance.onStateChanged((snapshot) => {
      stateEvents.push(assertValidConnectorSnapshot(snapshot));
    });
    assert.equal(typeof unsubscribeState, "function");

    const sourceReg: OutgoingSourceRegistration = options.sourceRegistration ?? {
      id: "conformance-source",
      displayName: "Conformance Source",
      kind: "sms",
    };

    if (typeof instance.registerSource === "function") {
      await instance.registerSource(sourceReg);
      // registerSource should be idempotent for the same source id
      await instance.registerSource(sourceReg);
    }

    await instance.start();
    // start() must be idempotent
    await instance.start();

    assertValidConnectorSnapshot(instance.getSnapshot());

    const events = options.sampleEvents ?? [
      createSyntheticNormalizedIncomingEvent(sourceReg.id),
    ];
    await instance.ingest(sourceReg.id, events);
    await instance.ingest(sourceReg.id, []);

    const unknownResult = await instance.invokeAction(
      options.unknownActionId ?? "__conformance_unknown_action__",
    );
    ConnectorActionResultSchema.parse(unknownResult);
    assert.equal(unknownResult.ok, false);
    assert.ok(
      typeof unknownResult.errorCode === "string" ||
        typeof unknownResult.errorMessage === "string",
      "Unknown invokeAction result must include errorCode or errorMessage",
    );

    if (options.sampleAction) {
      const actionRes = await instance.invokeAction(
        options.sampleAction.actionId,
        options.sampleAction.payload,
      );
      ConnectorActionResultSchema.parse(actionRes);
    }

    if (manifest.capabilities.diagnostics && typeof instance.exportDiagnostics === "function") {
      const diag = await instance.exportDiagnostics();
      SanitizedDiagnosticsSnapshotSchema.parse(diag);
    }

    unsubscribeState();
    const stateCountAtUnsubscribe = stateEvents.length;
    await instance.stop();
    // stop() must be idempotent
    await instance.stop();
    assert.equal(
      stateEvents.length,
      stateCountAtUnsubscribe,
      "Unsubscribed onStateChanged listener must not receive events after unsubscribe",
    );
  } finally {
    ctxHandle?.cleanup();
  }
}
