import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { isMainToWorkerMessage, type WorkerToMainMessage } from "./ipc-protocol.js";
import type {
  GoogleMessagesConversation,
  GoogleMessagesMessage,
  GoogleMessagesSessionRecord,
  WorkerTransport,
} from "../types.js";

const require = createRequire(import.meta.url);

export const GOOGLE_MESSAGES_WEB_URL = "https://messages.google.com/web" as const;
export const GOOGLE_MESSAGES_AUTH_URL = "https://messages.google.com/web/authentication" as const;
export const GOOGLE_MESSAGES_CONVERSATIONS_URL =
  "https://messages.google.com/web/conversations" as const;
export const GOOGLE_MESSAGES_SESSION_PARTITION = "persist:mnevie-google-messages" as const;

const DEFAULT_POLL_INTERVAL_MS = 2_000;
const AUTH_SETTLE_TIMEOUT_MS = 6_000;
const MAX_SEEN_MESSAGE_IDS = 10_000;

const ALLOWED_GOOGLE_ORIGINS = new Set([
  "https://messages.google.com",
  "https://accounts.google.com",
  "https://gds.google.com",
  "https://myaccount.google.com",
  "https://consent.google.com",
]);

export function isAllowedGoogleMessagesUrl(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== "https:") {
      return false;
    }
    return ALLOWED_GOOGLE_ORIGINS.has(parsed.origin) || parsed.hostname.endsWith(".google.com");
  } catch {
    return false;
  }
}

export function sanitizeChromeUserAgent(rawUa: string): string {
  const cleaned = rawUa
    .replace(/\s*Electron\/[^\s]+/gi, "")
    .replace(/\s*MessagingConnector[^\s]*/gi, "")
    .trim();
  if (cleaned.length > 0) {
    return cleaned;
  }
  return "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";
}

export interface ElectronSessionLike {
  clearStorageData?(options?: { storages?: string[] }): Promise<void>;
  getUserAgent?(): string;
  setUserAgent?(ua: string): void;
}

export interface ElectronWebContentsLike {
  getURL(): string;
  getUserAgent(): string;
  setUserAgent(ua: string): void;
  setWindowOpenHandler(handler: (details: { url: string }) => { action: "deny" | "allow" }): void;
  on(event: "will-navigate", listener: (event: { preventDefault(): void }, url: string) => void): void;
  on(event: "did-finish-load", listener: () => void): void;
  executeJavaScript<T = unknown>(code: string, userGesture?: boolean): Promise<T>;
}

export interface ElectronBrowserWindowLike {
  isDestroyed(): boolean;
  isVisible(): boolean;
  isMinimized(): boolean;
  restore(): void;
  show(): void;
  hide(): void;
  focus(): void;
  destroy(): void;
  loadURL(url: string): Promise<void>;
  on(event: "close", listener: (event: { preventDefault(): void }) => void): void;
  on(event: "closed", listener: () => void): void;
  webContents: ElectronWebContentsLike;
}

export interface ElectronWebWindowFactory {
  createWindow(options: {
    width: number;
    height: number;
    show: boolean;
    title: string;
    partition: string;
  }): {
    window: ElectronBrowserWindowLike;
    session: ElectronSessionLike;
  };
}

function createDefaultElectronFactory(): ElectronWebWindowFactory {
  const electronMod = require("electron") as {
    BrowserWindow?: new (opts: Record<string, unknown>) => ElectronBrowserWindowLike;
    session?: {
      fromPartition(partition: string): ElectronSessionLike;
    };
  };

  if (!electronMod?.BrowserWindow || !electronMod?.session) {
    throw new Error("Electron BrowserWindow/session API is unavailable outside an Electron runtime.");
  }

  const BrowserWindowCtor = electronMod.BrowserWindow;
  const electronSession = electronMod.session;

  return {
    createWindow(options) {
      const ses = electronSession.fromPartition(options.partition);
      const win = new BrowserWindowCtor({
        width: options.width,
        height: options.height,
        show: options.show,
        title: options.title,
        webPreferences: {
          partition: options.partition,
          contextIsolation: true,
          nodeIntegration: false,
          sandbox: true,
          webviewTag: false,
          allowRunningInsecureContent: false,
        },
      });
      return { window: win, session: ses };
    },
  };
}

export interface RawScrapedConversation {
  threadId: string;
  title?: string | null;
  isGroup?: boolean;
  isRcs?: boolean;
  snippet?: string | null;
}

export interface RawScrapedMessage {
  threadId: string;
  messageId?: string | null;
  text?: string | null;
  isFromSelf?: boolean;
  senderDisplayName?: string | null;
  timestampMs?: number | null;
  protocol?: "sms" | "mms" | "rcs";
}

export interface RawScrapedWebSnapshot {
  url: string;
  authenticated: boolean;
  qrImageDataUrl?: string | null;
  conversations: RawScrapedConversation[];
  messages: RawScrapedMessage[];
}

export interface ParsedWebSnapshot {
  authenticated: boolean;
  onAuthPage: boolean;
  qrImageDataUrl: string | null;
  conversations: GoogleMessagesConversation[];
  messages: GoogleMessagesMessage[];
}

export function buildDeterministicWebMessageId(
  threadId: string,
  index: number,
  isFromSelf: boolean,
  text: string,
  timestampMs: number,
): string {
  const hash = createHash("sha256")
    .update(`${threadId}|${isFromSelf ? "1" : "0"}|${timestampMs}|${text}`)
    .digest("hex")
    .slice(0, 16);
  return `web:${threadId}:${index}:${hash}`;
}

export function parseScrapedWebSnapshot(
  raw: RawScrapedWebSnapshot,
  nowMs: number = Date.now(),
): ParsedWebSnapshot {
  let pathname = "";
  try {
    pathname = new URL(raw.url).pathname;
  } catch {
    pathname = raw.url;
  }
  const onAuthPage = pathname.includes("/authentication");
  const authenticated = Boolean(raw.authenticated) && !onAuthPage;

  const convMap = new Map<string, GoogleMessagesConversation>();
  for (const conv of raw.conversations ?? []) {
    const threadId = String(conv.threadId ?? "").trim();
    if (!threadId) continue;
    const isRcs = Boolean(conv.isRcs);
    convMap.set(threadId, {
      threadId,
      title: conv.title?.trim() || null,
      isGroup: Boolean(conv.isGroup),
      isRcs,
      protocol: isRcs ? "rcs" : "sms",
      rcsCapabilities: isRcs,
      lastMessageAtMs: nowMs,
    });
  }

  const messages: GoogleMessagesMessage[] = [];
  let idx = 0;
  for (const msg of raw.messages ?? []) {
    const threadId = String(msg.threadId ?? "").trim();
    const text = msg.text?.trim() ?? "";
    if (!threadId || !text) continue;
    const isFromSelf = Boolean(msg.isFromSelf);
    const timestampMs =
      typeof msg.timestampMs === "number" && Number.isFinite(msg.timestampMs) && msg.timestampMs > 0
        ? msg.timestampMs
        : nowMs;
    const messageId =
      msg.messageId?.trim() ||
      buildDeterministicWebMessageId(threadId, idx, isFromSelf, text, timestampMs);
    const protocol = msg.protocol ?? (convMap.get(threadId)?.isRcs ? "rcs" : "sms");
    messages.push({
      messageId,
      threadId,
      conversationType: convMap.get(threadId)?.isGroup ? "group" : "direct",
      senderDisplayName: msg.senderDisplayName?.trim() || null,
      isFromSelf,
      text,
      timestampMs,
      protocol,
      isRcs: protocol === "rcs",
      rcsCapabilities: protocol === "rcs",
    });
    idx += 1;
  }

  return {
    authenticated,
    onAuthPage,
    qrImageDataUrl:
      typeof raw.qrImageDataUrl === "string" && raw.qrImageDataUrl.startsWith("data:image/")
        ? raw.qrImageDataUrl
        : null,
    conversations: [...convMap.values()],
    messages,
  };
}

const SCRAPE_WEB_SNAPSHOT_SCRIPT = `(() => {
  const url = String(window.location && window.location.href || "");
  const pathname = String(window.location && window.location.pathname || "");
  const convNodes = Array.from(document.querySelectorAll("mws-conversation-list-item, a[href*='/web/conversations/']"));
  const authenticated = pathname.includes("/conversations") || convNodes.length > 0;

  let qrImageDataUrl = null;
  if (!authenticated) {
    const qrImg = document.querySelector("mw-qr-code img, [data-e2e-qr-code] img, img[src^='data:image/']");
    if (qrImg && typeof qrImg.src === "string" && qrImg.src.startsWith("data:image/")) {
      qrImageDataUrl = qrImg.src;
    }
  }

  const conversations = [];
  const seenThreads = new Set();
  for (const node of convNodes) {
    const link = node.tagName === "A" ? node : node.querySelector("a[href*='/web/conversations/']");
    const href = (link && link.getAttribute("href")) || node.getAttribute("data-conversation-id") || "";
    const match = href.match(/\\/conversations\\/([^/?#]+)/);
    const threadId = (match && match[1]) || node.getAttribute("data-conversation-id") || "";
    if (!threadId || seenThreads.has(threadId)) continue;
    seenThreads.add(threadId);
    const titleEl = node.querySelector("[data-e2e-conversation-name], .name, h2, h3, [role='heading']");
    const title = titleEl ? String(titleEl.textContent || "").trim() : null;
    const isGroup = Boolean(node.querySelector("[data-e2e-group-avatar], .group-avatar")) || (title ? title.includes(",") : false);
    const isRcs = /rcs/i.test(String(node.textContent || ""));
    conversations.push({ threadId, title, isGroup, isRcs });
  }

  const activeMatch = pathname.match(/\\/conversations\\/([^/?#]+)/);
  const activeThreadId = activeMatch && activeMatch[1] ? activeMatch[1] : "";
  const messages = [];
  if (activeThreadId) {
    const msgNodes = Array.from(document.querySelectorAll("mws-message-wrapper, [data-e2e-message-wrapper]"));
    for (const msgNode of msgNodes) {
      const textEl = msgNode.querySelector("[data-e2e-message-text], .text-msg, mws-text-message-part");
      const text = textEl ? String(textEl.textContent || "").trim() : String(msgNode.textContent || "").trim();
      if (!text) continue;
      const isFromSelf =
        msgNode.classList.contains("outgoing") ||
        msgNode.getAttribute("is-outgoing") === "true" ||
        Boolean(msgNode.querySelector("[data-e2e-is-outgoing='true']"));
      const messageId = msgNode.getAttribute("data-message-id") || msgNode.getAttribute("id") || null;
      messages.push({
        threadId: activeThreadId,
        messageId,
        text,
        isFromSelf,
        protocol: "sms"
      });
    }
  }

  return { url, authenticated, qrImageDataUrl, conversations, messages };
})()`;

export interface CreateElectronWebSessionTransportOptions {
  partition?: string;
  webUrl?: string;
  pollIntervalMs?: number;
  authSettleTimeoutMs?: number;
  windowFactory?: ElectronWebWindowFactory;
  now?: () => number;
}

export function createElectronWebSessionTransport(
  options: CreateElectronWebSessionTransportOptions = {},
): WorkerTransport {
  const partition = options.partition ?? GOOGLE_MESSAGES_SESSION_PARTITION;
  const pollIntervalMs = Math.max(250, options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS);
  const authSettleTimeoutMs = Math.max(
    1_000,
    options.authSettleTimeoutMs ?? AUTH_SETTLE_TIMEOUT_MS,
  );
  const now = options.now ?? (() => Date.now());
  const factory = options.windowFactory ?? createDefaultElectronFactory();

  let webBaseUrl = (options.webUrl ?? GOOGLE_MESSAGES_WEB_URL).replace(/\/+$/, "");
  let win: ElectronBrowserWindowLike | null = null;
  let ses: ElectronSessionLike | null = null;
  let pollTimer: ReturnType<typeof setInterval> | null = null;
  let disposed = false;
  let mode: "idle" | "pairing" | "connecting" | "connected" = "idle";
  let connectStartedAtMs = 0;
  let lastQrDataUrl: string | null = null;

  const messageListeners = new Set<(message: unknown) => void>();
  const exitListeners = new Set<(code: number) => void>();
  const seenMessageIds = new Set<string>();
  const seenConversationFingerprints = new Map<string, string>();

  const emit = (msg: WorkerToMainMessage): void => {
    if (disposed) return;
    for (const listener of [...messageListeners]) {
      listener(msg);
    }
  };

  const stopPolling = (): void => {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  };

  const destroyWindow = (): void => {
    stopPolling();
    if (win && !win.isDestroyed()) {
      win.destroy();
    }
    win = null;
  };

  const ensureWindow = (show: boolean): ElectronBrowserWindowLike => {
    if (win && !win.isDestroyed()) {
      if (show) {
        if (win.isMinimized()) win.restore();
        win.show();
        win.focus();
      }
      return win;
    }

    const created = factory.createWindow({
      width: 980,
      height: 740,
      show,
      title: "Google Messages — Device Pairing",
      partition,
    });
    win = created.window;
    ses = created.session;

    const cleanUa = sanitizeChromeUserAgent(win.webContents.getUserAgent());
    win.webContents.setUserAgent(cleanUa);

    win.webContents.setWindowOpenHandler(({ url }) => {
      if (isAllowedGoogleMessagesUrl(url)) {
        void win?.loadURL(url);
      }
      return { action: "deny" };
    });

    win.webContents.on("will-navigate", (event, url) => {
      if (!isAllowedGoogleMessagesUrl(url)) {
        event.preventDefault();
      }
    });

    win.webContents.on("did-finish-load", () => {
      void pollOnce();
    });

    win.on("close", (event) => {
      if (!disposed) {
        event.preventDefault();
        win?.hide();
      }
    });

    win.on("closed", () => {
      win = null;
    });

    return win;
  };

  const recordSeenMessage = (id: string): boolean => {
    if (seenMessageIds.has(id)) {
      return false;
    }
    if (seenMessageIds.size >= MAX_SEEN_MESSAGE_IDS) {
      const oldest = seenMessageIds.values().next().value;
      if (oldest !== undefined) {
        seenMessageIds.delete(oldest);
      }
    }
    seenMessageIds.add(id);
    return true;
  };

  const buildSessionRecord = (): GoogleMessagesSessionRecord => {
    const iso = new Date(now()).toISOString();
    return {
      pairKey: "electron-web-session",
      sessionToken: "electron-partition",
      deviceId: "gmessages-web-session",
      mobileId: "android-web-paired",
      pairedAtIso: iso,
      accountDisplayName: "Google Messages for Web",
    };
  };

  const emitScrapedChanges = (parsed: ParsedWebSnapshot, fromHistorySync: boolean): number => {
    const changedConversations: GoogleMessagesConversation[] = [];
    for (const conv of parsed.conversations) {
      const fp = `${conv.title ?? ""}|${conv.isGroup ? "1" : "0"}|${conv.isRcs ? "1" : "0"}`;
      if (seenConversationFingerprints.get(conv.threadId) !== fp) {
        seenConversationFingerprints.set(conv.threadId, fp);
        changedConversations.push(conv);
      }
    }

    const newMessages: GoogleMessagesMessage[] = [];
    for (const msg of parsed.messages) {
      if (recordSeenMessage(msg.messageId)) {
        newMessages.push(msg);
      }
    }

    if (changedConversations.length > 0 || newMessages.length > 0) {
      emit({
        type: "events_received",
        conversations: changedConversations,
        messages: newMessages,
        fromHistorySync,
      });
    }
    return newMessages.length;
  };

  const pollOnce = async (): Promise<ParsedWebSnapshot | null> => {
    if (disposed || !win || win.isDestroyed()) {
      return null;
    }
    try {
      const raw = (await win.webContents.executeJavaScript(
        SCRAPE_WEB_SNAPSHOT_SCRIPT,
      )) as RawScrapedWebSnapshot;
      if (!raw || typeof raw !== "object") {
        return null;
      }
      const parsed = parseScrapedWebSnapshot(raw, now());

      if (parsed.authenticated) {
        if (mode !== "connected") {
          const wasPairing = mode === "pairing";
          mode = "connected";
          lastQrDataUrl = null;
          if (wasPairing && win && !win.isDestroyed() && win.isVisible()) {
            win.hide();
          }
          emit({
            type: "state_changed",
            state: "connected",
            session: buildSessionRecord(),
          });
        }
        emitScrapedChanges(parsed, false);
      } else if (parsed.onAuthPage) {
        if (mode === "connected") {
          mode = "idle";
          emit({
            type: "state_changed",
            state: "requires_reconnect",
            errorCode: "session_revoked",
          });
        } else if (
          mode === "connecting" &&
          now() - connectStartedAtMs >= authSettleTimeoutMs
        ) {
          mode = "idle";
          emit({
            type: "state_changed",
            state: "requires_reconnect",
            errorCode: "session_expired",
          });
        } else if (
          mode === "pairing" &&
          parsed.qrImageDataUrl &&
          parsed.qrImageDataUrl !== lastQrDataUrl
        ) {
          lastQrDataUrl = parsed.qrImageDataUrl;
          emit({
            type: "qr_updated",
            qrPayload: parsed.qrImageDataUrl,
          });
        }
      }
      return parsed;
    } catch {
      return null;
    }
  };

  const startPolling = (): void => {
    if (pollTimer) return;
    pollTimer = setInterval(() => {
      void pollOnce();
    }, pollIntervalMs);
  };

  const handleMessage = async (raw: unknown): Promise<void> => {
    if (disposed || !isMainToWorkerMessage(raw)) {
      return;
    }
    switch (raw.type) {
      case "ping": {
        emit({ type: "pong", requestId: raw.requestId });
        return;
      }
      case "init": {
        if (raw.config?.endpointBaseUrl && isAllowedGoogleMessagesUrl(raw.config.endpointBaseUrl)) {
          webBaseUrl = raw.config.endpointBaseUrl.replace(/\/+$/, "");
        }
        emit({ type: "rpc_result", requestId: raw.requestId, ok: true });
        return;
      }
      case "start_pairing": {
        try {
          mode = "pairing";
          lastQrDataUrl = null;
          const activeWin = ensureWindow(true);
          const authUrl = `${webBaseUrl}/authentication`;
          emit({ type: "state_changed", state: "pairing" });
          await activeWin.loadURL(authUrl);
          startPolling();
          emit({
            type: "rpc_result",
            requestId: raw.requestId,
            ok: true,
            data: { qrPayload: authUrl },
          });
        } catch (err) {
          emit({
            type: "rpc_error",
            requestId: raw.requestId,
            errorCode: "pairing_window_failed",
            message: err instanceof Error ? err.message : "Failed to open Google Messages window.",
          });
        }
        return;
      }
      case "connect_session": {
        try {
          mode = "connecting";
          connectStartedAtMs = now();
          const activeWin = ensureWindow(false);
          await activeWin.loadURL(`${webBaseUrl}/conversations`);
          startPolling();
          emit({ type: "rpc_result", requestId: raw.requestId, ok: true });
        } catch (err) {
          emit({
            type: "rpc_error",
            requestId: raw.requestId,
            errorCode: "connect_failed",
            message: err instanceof Error ? err.message : "Failed to load Google Messages session.",
          });
        }
        return;
      }
      case "show_window": {
        try {
          const activeWin = ensureWindow(true);
          if (!activeWin.webContents.getURL()) {
            await activeWin.loadURL(
              mode === "connected" ? `${webBaseUrl}/conversations` : `${webBaseUrl}/authentication`,
            );
          }
          startPolling();
          emit({ type: "rpc_result", requestId: raw.requestId, ok: true });
        } catch (err) {
          emit({
            type: "rpc_error",
            requestId: raw.requestId,
            errorCode: "show_window_failed",
            message: err instanceof Error ? err.message : "Failed to show Google Messages window.",
          });
        }
        return;
      }
      case "fetch_history": {
        const parsed = await pollOnce();
        emit({
          type: "rpc_result",
          requestId: raw.requestId,
          ok: true,
          data: {
            conversations: parsed?.conversations ?? [],
            messages: parsed?.messages ?? [],
            nextCursor: null,
          },
        });
        return;
      }
      case "download_media": {
        emit({
          type: "rpc_result",
          requestId: raw.requestId,
          ok: true,
          data: { bytes: new Uint8Array(0) },
        });
        return;
      }
      case "disconnect_unlink":
      case "stop": {
        const shouldRevoke = Boolean(raw.revoke);
        mode = "idle";
        stopPolling();
        if (shouldRevoke && ses?.clearStorageData) {
          await ses.clearStorageData().catch(() => {});
        }
        destroyWindow();
        emit({ type: "state_changed", state: "disconnected" });
        emit({ type: "rpc_result", requestId: raw.requestId, ok: true });
        return;
      }
    }
  };

  queueMicrotask(() => {
    emit({ type: "ready", pid: process.pid });
  });

  return {
    postMessage(message: unknown): void {
      void handleMessage(message);
    },
    onMessage(listener: (message: unknown) => void): () => void {
      messageListeners.add(listener);
      return () => {
        messageListeners.delete(listener);
      };
    },
    onExit(listener: (code: number) => void): () => void {
      exitListeners.add(listener);
      return () => {
        exitListeners.delete(listener);
      };
    },
    kill(): boolean {
      if (disposed) return false;
      disposed = true;
      destroyWindow();
      for (const listener of [...exitListeners]) {
        listener(0);
      }
      return true;
    },
  };
}
