import { describe, expect, it, vi } from "vitest";
import type { AppUiState, DesktopNavView, MessagingConnectorBridge } from "../src/ui/ipc-types.js";

class MockClassList {
  private readonly classes = new Set<string>();
  constructor(private readonly el: MockElement) {}
  add(...tokens: string[]) {
    for (const t of tokens) this.classes.add(t);
    this.el.className = [...this.classes].join(" ");
  }
  remove(...tokens: string[]) {
    for (const t of tokens) this.classes.delete(t);
    this.el.className = [...this.classes].join(" ");
  }
  toggle(token: string, force?: boolean) {
    if (force === undefined) {
      if (this.classes.has(token)) this.classes.delete(token);
      else this.classes.add(token);
    } else if (force) {
      this.classes.add(token);
    } else {
      this.classes.delete(token);
    }
    this.el.className = [...this.classes].join(" ");
  }
  contains(token: string) {
    return this.classes.has(token);
  }
  syncFromClassName(val: string) {
    this.classes.clear();
    for (const part of val.split(/\s+/).filter(Boolean)) {
      this.classes.add(part);
    }
  }
}

class MockElement {
  id = "";
  private _className = "";
  get className() {
    return this._className;
  }
  set className(val: string) {
    this._className = val;
    this.classList.syncFromClassName(val);
  }
  classList = new MockClassList(this);
  children: MockElement[] = [];
  dataset: Record<string, string> = {};
  textContent = "";
  scrollTop = 0;
  scrollLeft = 0;
  style: Record<string, string> = {};
  focusCalls: Array<{ preventScroll?: boolean } | undefined> = [];
  private listeners = new Map<string, Array<(ev?: unknown) => void>>();

  constructor(public readonly tagName: string) {}

  appendChild<T extends MockElement>(child: T): T {
    if (child.tagName === "FRAGMENT") {
      this.children.push(...child.children);
    } else {
      this.children.push(child);
    }
    return child;
  }

  append(...nodes: Array<MockElement | string>) {
    for (const node of nodes) {
      if (typeof node === "string") {
        this.textContent += node;
      } else {
        this.appendChild(node);
      }
    }
  }

  replaceChildren(...nodes: MockElement[]) {
    this.children = [];
    for (const node of nodes) {
      this.appendChild(node);
    }
  }

  setAttribute(name: string, value: string) {
    if (name === "id") this.id = value;
    if (name === "class") this.className = value;
    if (name.startsWith("data-")) {
      const camel = name
        .slice(5)
        .replace(/-([a-z])/g, (_, ch: string) => ch.toUpperCase());
      this.dataset[camel] = value;
    }
  }

  addEventListener(event: string, listener: (ev?: unknown) => void) {
    const list = this.listeners.get(event) ?? [];
    list.push(listener);
    this.listeners.set(event, list);
  }

  focus(options?: { preventScroll?: boolean }) {
    this.focusCalls.push(options);
  }

  querySelectorAll<T = MockElement>(selector: string): T[] {
    const out: MockElement[] = [];
    const walk = (node: MockElement) => {
      for (const child of node.children) {
        if (
          (selector === ".chat-list" && child.classList.contains("chat-list")) ||
          (selector === "pre" && child.tagName === "PRE") ||
          (selector === "[data-focus-key]" && typeof child.dataset["focusKey"] === "string")
        ) {
          out.push(child);
        }
        walk(child);
      }
    };
    walk(this);
    return out as unknown as T[];
  }
}

class MockInputElement extends MockElement {
  type = "text";
  value = "";
  checked = false;
  selectionStart: number | null = 0;
  selectionEnd: number | null = 0;
  setSelectionRange(start: number, end: number) {
    this.selectionStart = start;
    this.selectionEnd = end;
  }
}

function collectAll(root: MockElement): MockElement[] {
  const out: MockElement[] = [];
  for (const child of root.children) {
    out.push(child);
    out.push(...collectAll(child));
  }
  return out;
}

describe("renderer scroll preservation", () => {
  it("preserves window and chat-list scroll on live onStateChanged ticks and resets on view navigation", async () => {
    const viewHost = new MockElement("DIV");
    viewHost.id = "view-host";
    const navList = new MockElement("DIV");
    navList.id = "nav-list";
    const globalErr = new MockElement("DIV");
    globalErr.id = "global-error-banner";

    const byId = new Map<string, MockElement>([
      ["view-host", viewHost],
      ["nav-list", navList],
      ["global-error-banner", globalErr],
    ]);

    let activeEl: MockElement | null = null;
    const mockDocument = {
      getElementById: (id: string) => byId.get(id) ?? null,
      createElement: (tag: string) => {
        const upper = tag.toUpperCase();
        if (upper === "INPUT") return new MockInputElement(upper);
        return new MockElement(upper);
      },
      createDocumentFragment: () => new MockElement("FRAGMENT"),
      createTextNode: (text: string) => {
        const node = new MockElement("#text");
        node.textContent = text;
        return node;
      },
      querySelectorAll: (selector: string) => viewHost.querySelectorAll(selector),
      get activeElement() {
        return activeEl;
      },
    };

    const sampleState: AppUiState = {
      appName: "Messaging Connector",
      appVersion: "0.1.0",
      platform: "macos",
      updaterStatus: { state: "idle" },
      incoming: [
        {
          manifest: {
            apiVersion: "1.0",
            id: "apple-messages",
            direction: "incoming",
            displayName: "Apple Messages",
            subtitle: "iMessage, SMS & RCS",
            platforms: ["macos"],
            capabilities: { chatFilters: true, attachments: true },
            configSchema: { type: "object" },
          },
          enabled: true,
          available: true,
          unavailableReason: null,
          snapshot: {
            status: "connected",
            statusLabel: "Connected",
            uiView: {
              overviewCard: { metrics: [] },
              sections: [
                {
                  id: "sec1",
                  title: "Sync Window",
                  blocks: [
                    {
                      type: "form",
                      actionId: "save_cfg",
                      submitLabel: "Save",
                      fields: [
                        { name: "backfillDays", label: "Days", type: "number", value: 7 },
                      ],
                    },
                  ],
                },
              ],
            },
          },
          filterState: {
            filterMode: "opt_out",
            includedCount: 2,
            excludedCount: 0,
            chats: [
              {
                externalId: "c-1",
                displayName: "Chat One",
                isGroup: false,
                excluded: false,
                attachmentsEnabled: true,
              },
            ],
          },
        },
      ],
      outgoing: [],
      routes: [],
      lastError: null,
    };

    let stateListener: ((state: AppUiState) => void) | null = null;
    let navListener: ((view: DesktopNavView) => void) | null = null;

    const mockBridge: MessagingConnectorBridge = {
      getState: async () => sampleState,
      onStateChanged: (listener) => {
        stateListener = listener;
        return () => {
          stateListener = null;
        };
      },
      onNavigateView: (listener) => {
        navListener = listener;
        return () => {
          navListener = null;
        };
      },
      invokeAction: async () => ({ ok: true }),
      filters: {
        setMode: async () => sampleState,
        toggleExcluded: async () => sampleState,
        toggleAttachments: async () => sampleState,
        refreshChats: async () => sampleState,
      },
      routes: { setEnabled: async () => sampleState },
      checkForUpdates: async () => sampleState,
      downloadAndInstallUpdate: async () => sampleState,
      quitAndInstallUpdate: async () => {},
      exportDiagnostics: async () => {
        throw new Error("unused");
      },
    };

    let scrollX = 0;
    let scrollY = 0;
    const scrollToCalls: Array<[number, number]> = [];
    const mockWindow = {
      messagingConnector: mockBridge,
      get scrollX() {
        return scrollX;
      },
      get scrollY() {
        return scrollY;
      },
      scrollTo: (x: number, y: number) => {
        scrollX = x;
        scrollY = y;
        scrollToCalls.push([x, y]);
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevWindow = g["window"];
    const prevDocument = g["document"];
    const prevHtmlElement = g["HTMLElement"];
    const prevHtmlInputElement = g["HTMLInputElement"];

    try {
      vi.resetModules();
      g["HTMLElement"] = MockElement;
      g["HTMLInputElement"] = MockInputElement;
      g["document"] = mockDocument;
      g["window"] = mockWindow;

      const rendererPath = "../src/ui/renderer.js";
      await import(rendererPath);
      await new Promise((r) => setTimeout(r, 10));

      // Navigate to Apple Messages detail view -> resets scroll to (0, 0).
      navListener!({ kind: "connector", direction: "incoming", id: "apple-messages" });
      expect(scrollToCalls.at(-1)).toEqual([0, 0]);

      // Simulate user scrolling down on Apple Messages page and focusing an input.
      scrollY = 420;
      const inputEl = collectAll(viewHost).find(
        (el): el is MockInputElement => el instanceof MockInputElement,
      )!;
      activeEl = inputEl;

      // Live state update arrives -> scrollY must be preserved at 420 and focus uses preventScroll.
      stateListener!({ ...sampleState });
      expect(scrollToCalls.at(-1)).toEqual([0, 420]);
      const newInputEl = collectAll(viewHost).find(
        (el): el is MockInputElement => el instanceof MockInputElement,
      )!;
      expect(newInputEl.focusCalls[0]).toEqual({ preventScroll: true });

      // Navigate to Filters view -> resets window scroll to (0, 0).
      activeEl = null;
      navListener!({ kind: "filters", id: "apple-messages" });
      expect(scrollToCalls.at(-1)).toEqual([0, 0]);

      // Scroll inside .chat-list and window, then fire onStateChanged -> both preserved.
      const chatList = viewHost.querySelectorAll(".chat-list")[0]!;
      chatList.scrollTop = 180;
      scrollY = 95;
      stateListener!({ ...sampleState });
      const newChatList = viewHost.querySelectorAll(".chat-list")[0]!;
      expect(newChatList.scrollTop).toBe(180);
      expect(scrollToCalls.at(-1)).toEqual([0, 95]);
    } finally {
      g["window"] = prevWindow;
      g["document"] = prevDocument;
      g["HTMLElement"] = prevHtmlElement;
      g["HTMLInputElement"] = prevHtmlInputElement;
    }
  });
});
