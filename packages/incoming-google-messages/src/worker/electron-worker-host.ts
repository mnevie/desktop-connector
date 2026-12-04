import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import {
  isWorkerToMainMessage,
  type MainToWorkerMessage,
  type WorkerToMainMessage,
} from "./ipc-protocol.js";
import type {
  GoogleMessagesAttachmentDescriptor,
  GoogleMessagesConversation,
  GoogleMessagesMessage,
  GoogleMessagesMessageDelete,
  GoogleMessagesMessageEdit,
  GoogleMessagesReaction,
  GoogleMessagesSessionRecord,
  GoogleMessagesSyncCursor,
  GoogleMessagesWorkerConnectionState,
  WorkerTransport,
} from "../types.js";

const require = createRequire(import.meta.url);

interface ElectronUtilityProcessLike {
  postMessage(message: unknown): void;
  on(event: "message", listener: (message: unknown) => void): unknown;
  on(event: "exit", listener: (code: number) => void): unknown;
  off?(event: "message", listener: (message: unknown) => void): unknown;
  off?(event: "exit", listener: (code: number) => void): unknown;
  removeListener?(event: "message" | "exit", listener: (...args: unknown[]) => void): unknown;
  kill(): boolean;
}

interface ElectronWithUtilityProcess {
  utilityProcess?: {
    fork(
      modulePath: string,
      args?: string[],
      options?: {
        serviceName?: string;
        env?: Record<string, string | undefined>;
      },
    ): ElectronUtilityProcessLike;
  };
}

export interface CreateElectronGoogleMessagesTransportOptions {
  workerModulePath?: string;
  serviceName?: string;
  env?: Record<string, string | undefined>;
}

export function createElectronGoogleMessagesTransport(
  options: CreateElectronGoogleMessagesTransportOptions = {},
): WorkerTransport {
  const electronMod = require("electron") as ElectronWithUtilityProcess;
  if (!electronMod?.utilityProcess) {
    throw new Error("Electron utilityProcess API is unavailable outside an Electron runtime.");
  }

  const workerModulePath =
    options.workerModulePath ?? fileURLToPath(new URL("./gmessages-worker.js", import.meta.url));
  const child = electronMod.utilityProcess.fork(workerModulePath, [], {
    serviceName: options.serviceName ?? "mnevie-google-messages-worker",
    ...(options.env ? { env: options.env } : {}),
  });

  return {
    postMessage(message: unknown): void {
      child.postMessage(message);
    },
    onMessage(listener: (message: unknown) => void): () => void {
      child.on("message", listener);
      return () => {
        if (typeof child.off === "function") {
          child.off("message", listener);
        } else if (typeof child.removeListener === "function") {
          child.removeListener("message", listener as (...args: unknown[]) => void);
        }
      };
    },
    onExit(listener: (code: number) => void): () => void {
      child.on("exit", listener);
      return () => {
        if (typeof child.off === "function") {
          child.off("exit", listener);
        } else if (typeof child.removeListener === "function") {
          child.removeListener("exit", listener as (...args: unknown[]) => void);
        }
      };
    },
    kill(): boolean {
      return child.kill();
    },
  };
}

export interface GoogleMessagesStateChangedPayload {
  state: GoogleMessagesWorkerConnectionState;
  session?: GoogleMessagesSessionRecord;
  syncCursor?: GoogleMessagesSyncCursor;
  errorCode?: string;
  retryAttempt?: number;
  retryDelayMs?: number;
}

export interface GoogleMessagesEventsReceivedPayload {
  conversations?: GoogleMessagesConversation[];
  messages?: GoogleMessagesMessage[];
  edits?: GoogleMessagesMessageEdit[];
  deletions?: GoogleMessagesMessageDelete[];
  reactions?: GoogleMessagesReaction[];
  fromHistorySync?: boolean;
  nextCursor?: string | null;
}

export interface GoogleMessagesWorkerBridgeHandlers {
  onStateChanged?: (payload: GoogleMessagesStateChangedPayload) => Promise<void> | void;
  onQrUpdated?: (payload: { qrPayload: string; expiresAtIso?: string }) => Promise<void> | void;
  onEventsReceived?: (payload: GoogleMessagesEventsReceivedPayload) => Promise<void> | void;
  onError?: (errorCode: string, message?: string) => void;
  onExit?: (code: number) => void;
}

export interface GoogleMessagesWorkerBridgeOptions {
  transport: WorkerTransport;
  handlers?: GoogleMessagesWorkerBridgeHandlers;
  rpcTimeoutMs?: number;
}

export class GoogleMessagesWorkerBridge {
  private readonly transport: WorkerTransport;
  private readonly handlers: GoogleMessagesWorkerBridgeHandlers;
  private readonly rpcTimeoutMs: number;
  private readonly pendingRpcs = new Map<
    string,
    {
      resolve: (value: unknown) => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  private readyPromise: Promise<{ pid?: number }>;
  private resolveReady!: (value: { pid?: number }) => void;
  private rejectReady!: (err: Error) => void;
  private isReady = false;
  private disposed = false;
  private readonly unsubMessage: () => void;
  private readonly unsubExit: () => void;

  constructor(options: GoogleMessagesWorkerBridgeOptions) {
    this.transport = options.transport;
    this.handlers = options.handlers ?? {};
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 30_000;

    this.readyPromise = new Promise((resolve, reject) => {
      this.resolveReady = resolve;
      this.rejectReady = reject;
    });
    this.readyPromise.catch(() => {});

    this.unsubMessage = this.transport.onMessage((raw) => {
      this.handleWorkerMessage(raw);
    });
    this.unsubExit = this.transport.onExit((code) => {
      this.rejectAllPending(new Error(`Google Messages worker exited with code ${code}`));
      this.handlers.onExit?.(code);
    });
  }

  private rejectAllPending(err: Error): void {
    if (!this.isReady) {
      this.isReady = true;
      this.rejectReady(err);
    }
    for (const [id, pending] of this.pendingRpcs) {
      clearTimeout(pending.timer);
      pending.reject(err);
      this.pendingRpcs.delete(id);
    }
  }

  private post(message: MainToWorkerMessage): void {
    if (this.disposed) {
      throw new Error("GoogleMessagesWorkerBridge is disposed.");
    }
    this.transport.postMessage(message);
  }

  private callRpc<T>(
    buildMessage: (requestId: string) => MainToWorkerMessage,
    timeoutMsOverride?: number,
  ): Promise<T> {
    if (this.disposed) {
      return Promise.reject(new Error("GoogleMessagesWorkerBridge is disposed."));
    }
    const requestId = randomUUID();
    const timeoutMs = timeoutMsOverride ?? this.rpcTimeoutMs;
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRpcs.delete(requestId);
        reject(
          Object.assign(new Error(`Google Messages worker RPC timed out (${requestId})`), {
            code: "gmessages_worker_rpc_timeout",
          }),
        );
      }, timeoutMs);
      this.pendingRpcs.set(requestId, {
        resolve: resolve as (v: unknown) => void,
        reject,
        timer,
      });
      this.post(buildMessage(requestId));
    });
  }

  private handleWorkerMessage(raw: unknown): void {
    if (!isWorkerToMainMessage(raw)) {
      return;
    }

    switch (raw.type) {
      case "ready": {
        if (!this.isReady) {
          this.isReady = true;
          this.resolveReady({ pid: raw.pid });
        }
        return;
      }
      case "pong": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.resolve({ ok: true });
        return;
      }
      case "rpc_result": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.resolve(raw.data);
        return;
      }
      case "rpc_error": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.reject(
          Object.assign(new Error(`${raw.errorCode}: ${raw.message}`), {
            code: raw.errorCode,
          }),
        );
        return;
      }
      case "state_changed": {
        void this.dispatchAsync(this.handlers.onStateChanged?.(raw));
        return;
      }
      case "qr_updated": {
        void this.dispatchAsync(
          this.handlers.onQrUpdated?.({
            qrPayload: raw.qrPayload,
            ...(raw.expiresAtIso ? { expiresAtIso: raw.expiresAtIso } : {}),
          }),
        );
        return;
      }
      case "events_received": {
        void this.dispatchAsync(this.handlers.onEventsReceived?.(raw));
        return;
      }
      case "error": {
        this.handlers.onError?.(raw.errorCode, raw.message);
        return;
      }
    }
  }

  private async dispatchAsync(maybePromise: Promise<void> | void): Promise<void> {
    try {
      await maybePromise;
    } catch {
      this.handlers.onError?.("worker_event_handler_failed");
    }
  }

  async waitUntilReady(timeoutMs = this.rpcTimeoutMs): Promise<{ pid?: number }> {
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      return await Promise.race([
        this.readyPromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error("Timed out waiting for Google Messages worker ready")),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  async ping(): Promise<boolean> {
    await this.callRpc<{ ok: true }>((requestId) => ({ type: "ping", requestId }));
    return true;
  }

  async showWindow(): Promise<void> {
    await this.callRpc<void>((requestId) => ({ type: "show_window", requestId }));
  }

  async init(config?: { endpointBaseUrl?: string; maxAttachmentBytes?: number }): Promise<void> {
    await this.callRpc<void>((requestId) => ({
      type: "init",
      requestId,
      ...(config ? { config } : {}),
    }));
  }

  async startPairing(): Promise<{ qrPayload: string; expiresAtIso?: string }> {
    return await this.callRpc<{ qrPayload: string; expiresAtIso?: string }>((requestId) => ({
      type: "start_pairing",
      requestId,
    }));
  }

  async connectSession(
    session: GoogleMessagesSessionRecord,
    options?: {
      syncCursor?: GoogleMessagesSyncCursor | null;
      syncWindow?: "live" | "backfill";
      backfillDays?: number;
    },
  ): Promise<void> {
    await this.callRpc<void>((requestId) => ({
      type: "connect_session",
      requestId,
      session,
      ...(options?.syncCursor !== undefined ? { syncCursor: options.syncCursor } : {}),
      ...(options?.syncWindow !== undefined ? { syncWindow: options.syncWindow } : {}),
      ...(options?.backfillDays !== undefined ? { backfillDays: options.backfillDays } : {}),
    }));
  }

  async disconnectUnlink(revoke: boolean): Promise<void> {
    await this.callRpc<void>((requestId) => ({
      type: "disconnect_unlink",
      requestId,
      revoke,
    }));
  }

  async fetchHistory(options?: {
    sinceMs?: number;
    cursor?: string | null;
  }): Promise<{
    conversations: GoogleMessagesConversation[];
    messages: GoogleMessagesMessage[];
    nextCursor?: string | null;
  }> {
    return await this.callRpc((requestId) => ({
      type: "fetch_history",
      requestId,
      ...(options?.sinceMs !== undefined ? { sinceMs: options.sinceMs } : {}),
      ...(options?.cursor !== undefined ? { cursor: options.cursor } : {}),
    }));
  }

  async downloadMedia(
    mediaDescriptor: GoogleMessagesAttachmentDescriptor,
    options: { maxBytes: number; timeoutMs?: number },
  ): Promise<Uint8Array> {
    const timeoutMs = options.timeoutMs ?? 30_000;
    const bridgeTimeoutMs = Math.max(this.rpcTimeoutMs, timeoutMs + 5_000);
    const res = await this.callRpc<{ bytes: Uint8Array }>(
      (requestId) => ({
        type: "download_media",
        requestId,
        mediaDescriptor,
        maxBytes: options.maxBytes,
        timeoutMs,
      }),
      bridgeTimeoutMs,
    );
    return res.bytes instanceof Uint8Array ? res.bytes : new Uint8Array(res.bytes);
  }

  async stop(options?: { timeoutMs?: number; revoke?: boolean }): Promise<void> {
    if (this.disposed) {
      return;
    }
    const timeoutMs = Math.max(50, options?.timeoutMs ?? 5_000);
    const revoke = Boolean(options?.revoke);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        this.callRpc<void>(
          (requestId) => ({ type: "stop", requestId, revoke }),
          timeoutMs,
        ).catch(() => {}),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      this.dispose();
    }
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.unsubMessage();
    this.unsubExit();
    this.rejectAllPending(new Error("GoogleMessagesWorkerBridge disposed"));
    this.transport.kill();
  }
}

export type GoogleMessagesWorkerEvent = WorkerToMainMessage;
