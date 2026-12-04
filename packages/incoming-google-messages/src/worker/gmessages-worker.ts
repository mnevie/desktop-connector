import {
  isMainToWorkerMessage,
  type MainToWorkerMessage,
  type WorkerToMainMessage,
} from "./ipc-protocol.js";
import {
  WebGoogleMessagesTransport,
  type GoogleMessagesProtocolClient,
} from "./protocol.js";
import type {
  GoogleMessagesSessionRecord,
  GoogleMessagesSyncCursor,
  ParentPortLike,
} from "../types.js";

export interface GoogleMessagesWorkerControllerDeps {
  createProtocolClient?: (config?: { endpointBaseUrl?: string }) => GoogleMessagesProtocolClient;
  baseReconnectDelayMs?: number;
  maxReconnectDelayMs?: number;
  maxReconnectAttempts?: number;
}

export interface GoogleMessagesWorkerController {
  dispose(): void;
}

export function createGoogleMessagesWorkerController(
  port: ParentPortLike,
  deps: GoogleMessagesWorkerControllerDeps = {},
): GoogleMessagesWorkerController {
  const baseDelayMs = deps.baseReconnectDelayMs ?? 1_000;
  const maxDelayMs = deps.maxReconnectDelayMs ?? 30_000;
  const maxReconnectAttempts = deps.maxReconnectAttempts ?? 5;

  let client: GoogleMessagesProtocolClient | null = null;
  let initConfig: { endpointBaseUrl?: string; maxAttachmentBytes?: number } = {};
  let activeSession: GoogleMessagesSessionRecord | null = null;
  let activeSyncOptions: {
    syncCursor?: GoogleMessagesSyncCursor | null;
    syncWindow?: "live" | "backfill";
    backfillDays?: number;
  } | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let reconnectAttempt = 0;
  let disposed = false;
  let intentionallyDisconnected = false;
  let terminalRequiresReconnect = false;

  function post(message: WorkerToMainMessage): void {
    if (!disposed) {
      port.postMessage(message);
    }
  }

  function clearReconnectTimer(): void {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  }

  function enterTerminalRequiresReconnect(errorCode: string): void {
    clearReconnectTimer();
    activeSession = null;
    activeSyncOptions = null;
    if (terminalRequiresReconnect) {
      return;
    }
    terminalRequiresReconnect = true;
    post({
      type: "state_changed",
      state: "requires_reconnect",
      errorCode,
    });
  }

  function scheduleReconnect(errorCode?: string): void {
    if (disposed || intentionallyDisconnected || terminalRequiresReconnect || !activeSession) {
      return;
    }
    if (errorCode === "session_expired") {
      enterTerminalRequiresReconnect("session_expired");
      return;
    }
    if (reconnectAttempt >= maxReconnectAttempts) {
      enterTerminalRequiresReconnect(errorCode ?? "reconnect_exhausted");
      return;
    }

    clearReconnectTimer();
    reconnectAttempt += 1;
    const delayMs = Math.min(maxDelayMs, baseDelayMs * 2 ** (reconnectAttempt - 1));
    post({
      type: "state_changed",
      state: "reconnecting",
      ...(errorCode ? { errorCode } : {}),
      retryAttempt: reconnectAttempt,
      retryDelayMs: delayMs,
    });

    const targetSession = activeSession;
    const targetOpts = activeSyncOptions ?? undefined;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (disposed || intentionallyDisconnected || !activeSession) {
        return;
      }
      const c = ensureClient();
      void c.connectWithSession(targetSession, targetOpts).catch((err) => {
        const code = extractErrorCode(err, "reconnect_failed");
        scheduleReconnect(code);
      });
    }, delayMs);
  }

  function ensureClient(): GoogleMessagesProtocolClient {
    if (client) {
      return client;
    }
    const factory =
      deps.createProtocolClient ??
      ((cfg) => new WebGoogleMessagesTransport({ endpointBaseUrl: cfg?.endpointBaseUrl }));
    const created = factory(initConfig);
    created.setHandlers({
      onQrCode: (qrPayload, expiresAtIso) => {
        post({
          type: "qr_updated",
          qrPayload,
          ...(expiresAtIso ? { expiresAtIso } : {}),
        });
      },
      onPaired: (session) => {
        activeSession = session;
        reconnectAttempt = 0;
        intentionallyDisconnected = false;
        terminalRequiresReconnect = false;
        clearReconnectTimer();
        post({
          type: "state_changed",
          state: "connected",
          session,
        });
      },
      onStateChanged: (state, info) => {
        if (state === "connected") {
          reconnectAttempt = 0;
          terminalRequiresReconnect = false;
          clearReconnectTimer();
          if (info?.session) {
            activeSession = info.session;
          }
          post({
            type: "state_changed",
            state: "connected",
            ...(info?.session ? { session: info.session } : {}),
          });
          return;
        }
        if (state === "requires_reconnect") {
          enterTerminalRequiresReconnect(info?.errorCode ?? "session_expired");
          return;
        }
        if (terminalRequiresReconnect) {
          return;
        }
        if (state === "reconnecting") {
          scheduleReconnect(info?.errorCode);
          return;
        }
        post({
          type: "state_changed",
          state,
          ...(info?.errorCode ? { errorCode: info.errorCode } : {}),
        });
      },
      onConversations: (conversations) => {
        if (conversations.length > 0) {
          post({ type: "events_received", conversations });
        }
      },
      onMessages: (messages, opts) => {
        if (messages.length > 0) {
          post({
            type: "events_received",
            messages,
            ...(opts?.fromHistorySync !== undefined
              ? { fromHistorySync: opts.fromHistorySync }
              : {}),
            ...(opts?.nextCursor !== undefined ? { nextCursor: opts.nextCursor } : {}),
          });
        }
      },
      onMessageEdited: (edit) => {
        post({ type: "events_received", edits: [edit] });
      },
      onMessageDeleted: (deletion) => {
        post({ type: "events_received", deletions: [deletion] });
      },
      onReaction: (reaction) => {
        post({ type: "events_received", reactions: [reaction] });
      },
      onError: (errorCode, message) => {
        post({ type: "error", errorCode, ...(message ? { message } : {}) });
      },
    });
    client = created;
    return created;
  }

  async function teardownClient(unlink: boolean): Promise<void> {
    intentionallyDisconnected = true;
    clearReconnectTimer();
    reconnectAttempt = 0;
    activeSession = null;
    activeSyncOptions = null;
    if (client) {
      const current = client;
      client = null;
      try {
        await current.disconnect({ unlink });
      } finally {
        current.dispose();
      }
    }
  }

  async function handleCommand(msg: MainToWorkerMessage): Promise<void> {
    switch (msg.type) {
      case "ping": {
        post({ type: "pong", requestId: msg.requestId });
        return;
      }
      case "init": {
        initConfig = { ...(msg.config ?? {}) };
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
      case "start_pairing": {
        intentionallyDisconnected = false;
        terminalRequiresReconnect = false;
        clearReconnectTimer();
        reconnectAttempt = 0;
        const c = ensureClient();
        const res = await c.startPairing();
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data: res });
        return;
      }
      case "connect_session": {
        intentionallyDisconnected = false;
        terminalRequiresReconnect = false;
        clearReconnectTimer();
        reconnectAttempt = 0;
        activeSession = msg.session;
        activeSyncOptions = {
          syncCursor: msg.syncCursor,
          syncWindow: msg.syncWindow,
          backfillDays: msg.backfillDays,
        };
        const c = ensureClient();
        try {
          await c.connectWithSession(msg.session, activeSyncOptions);
          post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        } catch (err) {
          const code = extractErrorCode(err, "connect_failed");
          if (code === "session_expired") {
            enterTerminalRequiresReconnect("session_expired");
            post({
              type: "rpc_error",
              requestId: msg.requestId,
              errorCode: "session_expired",
              message: err instanceof Error ? err.message : "Session expired",
            });
            return;
          }
          scheduleReconnect(code);
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: code,
            message: err instanceof Error ? err.message : "Connect failed",
          });
        }
        return;
      }
      case "disconnect_unlink": {
        await teardownClient(msg.revoke);
        post({ type: "state_changed", state: "disconnected" });
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
      case "fetch_history": {
        if (!client) {
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: "session_not_connected",
            message: "Google Messages session is not connected.",
          });
          return;
        }
        const res = await client.fetchHistory({
          sinceMs: msg.sinceMs,
          cursor: msg.cursor,
        });
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data: res });
        return;
      }
      case "download_media": {
        if (!client) {
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: "session_not_connected",
            message: "Google Messages session is not connected.",
          });
          return;
        }
        try {
          const bytes = await client.downloadMedia(msg.mediaDescriptor, {
            maxBytes: msg.maxBytes,
            timeoutMs: msg.timeoutMs,
          });
          post({ type: "rpc_result", requestId: msg.requestId, ok: true, data: { bytes } });
        } catch (err) {
          const code = extractErrorCode(err, "gmessages_media_download_failed");
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: code,
            message: err instanceof Error ? err.message : code,
          });
        }
        return;
      }
      case "stop": {
        await teardownClient(Boolean(msg.revoke));
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
    }
  }

  const onMessage = (ev: { data: unknown }): void => {
    const msg = ev.data;
    if (!isMainToWorkerMessage(msg)) {
      return;
    }
    void handleCommand(msg).catch((err) => {
      const code = extractErrorCode(err, "worker_command_failed");
      if ("requestId" in msg && typeof msg.requestId === "string") {
        post({
          type: "rpc_error",
          requestId: msg.requestId,
          errorCode: code,
          message: err instanceof Error ? err.message : "Worker command failed",
        });
      } else {
        post({ type: "error", errorCode: code });
      }
    });
  };

  port.on("message", onMessage);
  post({ type: "ready", pid: process.pid });

  return {
    dispose(): void {
      disposed = true;
      intentionallyDisconnected = true;
      clearReconnectTimer();
      port.off?.("message", onMessage);
      if (client) {
        const current = client;
        client = null;
        void current.disconnect({ unlink: false }).catch(() => {});
        current.dispose();
      }
    },
  };
}

function extractErrorCode(err: unknown, fallback: string): string {
  if (err && typeof err === "object" && "code" in err) {
    const raw = (err as { code?: unknown }).code;
    if (typeof raw === "string" && raw.trim()) {
      return raw.trim();
    }
  }
  return fallback;
}

if (typeof process.parentPort !== "undefined" && process.parentPort !== null) {
  createGoogleMessagesWorkerController(process.parentPort as ParentPortLike);
}
