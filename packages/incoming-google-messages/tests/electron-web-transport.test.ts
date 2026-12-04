import { describe, expect, it, vi } from "vitest";
import {
  GoogleMessagesWorkerBridge,
  type GoogleMessagesConversation,
  type GoogleMessagesMessage,
} from "../src/index.js";
import {
  createElectronWebSessionTransport,
  isAllowedGoogleMessagesUrl,
  parseScrapedWebSnapshot,
  sanitizeChromeUserAgent,
  type ElectronBrowserWindowLike,
  type ElectronSessionLike,
  type ElectronWebWindowFactory,
  type RawScrapedWebSnapshot,
} from "../src/worker/electron-web-transport.js";

function createMockWindowFactory(initialSnapshot: RawScrapedWebSnapshot) {
  let snapshot = initialSnapshot;
  let visible = false;
  let destroyed = false;
  let currentUrl = "";
  let userAgent = "Mozilla/5.0 Electron/45.6.0 MessagingConnector/0.1.0 Chrome/134.0.0.0 Safari/537.36";
  const didFinishLoadListeners: Array<() => void> = [];
  const clearStorageData = vi.fn(async () => {});

  const ses: ElectronSessionLike = {
    clearStorageData,
  };

  const win: ElectronBrowserWindowLike = {
    isDestroyed: () => destroyed,
    isVisible: () => visible,
    isMinimized: () => false,
    restore: () => {},
    show: () => {
      visible = true;
    },
    hide: () => {
      visible = false;
    },
    focus: () => {},
    destroy: () => {
      destroyed = true;
      visible = false;
    },
    loadURL: vi.fn(async (url: string) => {
      currentUrl = url;
      for (const listener of [...didFinishLoadListeners]) {
        listener();
      }
    }),
    on: () => {},
    webContents: {
      getURL: () => currentUrl,
      getUserAgent: () => userAgent,
      setUserAgent: (ua: string) => {
        userAgent = ua;
      },
      setWindowOpenHandler: () => {},
      on: (event, listener) => {
        if (event === "did-finish-load") {
          didFinishLoadListeners.push(listener as () => void);
        }
      },
      executeJavaScript: async <T = unknown>() => snapshot as unknown as T,
    },
  };

  const factory: ElectronWebWindowFactory = {
    createWindow: vi.fn((opts) => {
      visible = opts.show;
      return { window: win, session: ses };
    }),
  };

  return {
    factory,
    win,
    ses,
    clearStorageData,
    setSnapshot(next: RawScrapedWebSnapshot) {
      snapshot = next;
    },
    triggerLoad() {
      for (const listener of [...didFinishLoadListeners]) {
        listener();
      }
    },
    getUserAgent: () => userAgent,
    isVisible: () => visible,
    isDestroyed: () => destroyed,
  };
}

describe("electron-web-transport helpers", () => {
  it("sanitizes Electron and app tokens from User-Agent", () => {
    const cleaned = sanitizeChromeUserAgent(
      "Mozilla/5.0 (Macintosh) AppleWebKit/537.36 Electron/45.6.0 MessagingConnector/0.1.0 Chrome/134.0.0.0 Safari/537.36",
    );
    expect(cleaned).not.toContain("Electron/");
    expect(cleaned).not.toContain("MessagingConnector");
    expect(cleaned).toContain("Chrome/134.0.0.0");
  });

  it("validates allowed Google HTTPS origins", () => {
    expect(isAllowedGoogleMessagesUrl("https://messages.google.com/web")).toBe(true);
    expect(isAllowedGoogleMessagesUrl("https://accounts.google.com/v3/signin")).toBe(true);
    expect(isAllowedGoogleMessagesUrl("http://messages.google.com/web")).toBe(false);
    expect(isAllowedGoogleMessagesUrl("https://evil.example.com")).toBe(false);
  });

  it("parses conversations and messages from scraped DOM snapshots", () => {
    const parsed = parseScrapedWebSnapshot(
      {
        url: "https://messages.google.com/web/conversations/C123",
        authenticated: true,
        conversations: [
          { threadId: "C123", title: "Alex Rivera", isGroup: false, isRcs: true },
          { threadId: "G456", title: "Alex, Jordan", isGroup: true, isRcs: false },
        ],
        messages: [
          { threadId: "C123", text: "Hey, are we still on for 3pm?", isFromSelf: false },
          { threadId: "C123", text: "Yes, see you then!", isFromSelf: true },
        ],
      },
      1_700_000_000_000,
    );

    expect(parsed.authenticated).toBe(true);
    expect(parsed.onAuthPage).toBe(false);
    expect(parsed.conversations).toHaveLength(2);
    expect(parsed.conversations[0]?.protocol).toBe("rcs");
    expect(parsed.conversations[1]?.isGroup).toBe(true);
    expect(parsed.messages).toHaveLength(2);
    expect(parsed.messages[0]?.isFromSelf).toBe(false);
    expect(parsed.messages[1]?.isFromSelf).toBe(true);
    expect(parsed.messages[0]?.messageId).toMatch(/^web:C123:0:/);
  });
});

describe("createElectronWebSessionTransport", () => {
  it("opens Google Messages web for pairing, transitions to connected, deduplicates, and revokes", async () => {
    const mock = createMockWindowFactory({
      url: "https://messages.google.com/web/authentication",
      authenticated: false,
      qrImageDataUrl: "data:image/png;base64,iVBORw0KGgo=",
      conversations: [],
      messages: [],
    });

    const states: string[] = [];
    const receivedConversations: GoogleMessagesConversation[] = [];
    const receivedMessages: GoogleMessagesMessage[] = [];
    const qrUpdates: string[] = [];

    const transport = createElectronWebSessionTransport({
      windowFactory: mock.factory,
      pollIntervalMs: 5_000,
    });

    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: {
        onStateChanged: (payload) => {
          states.push(payload.state);
        },
        onQrUpdated: (payload) => {
          qrUpdates.push(payload.qrPayload);
        },
        onEventsReceived: (payload) => {
          receivedConversations.push(...(payload.conversations ?? []));
          receivedMessages.push(...(payload.messages ?? []));
        },
      },
    });

    await bridge.waitUntilReady(5_000);
    await bridge.init();

    const pairing = await bridge.startPairing();
    expect(pairing.qrPayload).toBe("https://messages.google.com/web/authentication");
    expect(mock.isVisible()).toBe(true);
    expect(mock.getUserAgent()).not.toContain("Electron/");
    expect(states).toContain("pairing");
    expect(qrUpdates).toEqual(["data:image/png;base64,iVBORw0KGgo="]);

    // Simulate user scanning QR / signing in and navigating to conversations.
    mock.setSnapshot({
      url: "https://messages.google.com/web/conversations/C99",
      authenticated: true,
      conversations: [{ threadId: "C99", title: "Sam", isGroup: false, isRcs: true }],
      messages: [{ threadId: "C99", messageId: "m-1", text: "Hello!", isFromSelf: false }],
    });
    mock.triggerLoad();

    await vi.waitFor(() => {
      expect(states).toContain("connected");
    });
    expect(mock.isVisible()).toBe(false);
    expect(receivedConversations).toHaveLength(1);
    expect(receivedMessages).toHaveLength(1);

    // Re-polling the same message should not emit duplicates.
    await bridge.fetchHistory();
    expect(receivedMessages).toHaveLength(1);

    // Navigating back to /authentication while connected triggers requires_reconnect.
    mock.setSnapshot({
      url: "https://messages.google.com/web/authentication",
      authenticated: false,
      conversations: [],
      messages: [],
    });
    mock.triggerLoad();
    await vi.waitFor(() => {
      expect(states).toContain("requires_reconnect");
    });

    await bridge.stop({ revoke: true });
    expect(mock.clearStorageData).toHaveBeenCalledTimes(1);
    expect(mock.isDestroyed()).toBe(true);
    bridge.dispose();
  });
});
