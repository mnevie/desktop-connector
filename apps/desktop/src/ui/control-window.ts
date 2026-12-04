import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { BrowserWindow, ipcMain } from "electron";
import type { DesktopHostServiceHandle } from "../runtime/desktop-host-service.js";
import type { DesktopDiagnosticsScope, DesktopNavView } from "./ipc-types.js";

export const CONTROL_WINDOW_WEB_PREFERENCES = {
  contextIsolation: true,
  nodeIntegration: false,
  sandbox: true,
  webviewTag: false,
  allowRunningInsecureContent: false,
} as const;

export function isAllowedControlWindowNavigation(
  targetUrl: string,
  appFileUrl: string,
): boolean {
  if (targetUrl === appFileUrl) {
    return true;
  }
  return targetUrl.startsWith(`${appFileUrl}#`);
}

export function resolveControlWindowAssetPaths(): {
  appHtmlPath: string;
  preloadPath: string;
} {
  const candidates = [
    {
      appHtmlPath: fileURLToPath(new URL("./app.html", import.meta.url)),
      preloadPath: fileURLToPath(new URL("./preload.cjs", import.meta.url)),
    },
    {
      appHtmlPath: fileURLToPath(new URL("../../dist/ui/app.html", import.meta.url)),
      preloadPath: fileURLToPath(new URL("../../dist/ui/preload.cjs", import.meta.url)),
    },
  ];
  const found = candidates.find(
    (item) => fs.existsSync(item.appHtmlPath) && fs.existsSync(item.preloadPath),
  );
  return found ?? candidates[0]!;
}

export interface BrowserWindowLike {
  isDestroyed(): boolean;
  isMinimized(): boolean;
  restore(): void;
  show(): void;
  focus(): void;
  hide(): void;
  close(): void;
  loadFile(filePath: string): Promise<void>;
  on(event: "close", listener: (event: { preventDefault(): void }) => void): void;
  on(event: "closed", listener: () => void): void;
  webContents: {
    setWindowOpenHandler(handler: () => { action: "deny" }): void;
    on(
      event: "will-navigate",
      listener: (event: { preventDefault(): void }, url: string) => void,
    ): void;
    send(channel: string, ...args: unknown[]): void;
  };
}

export interface ControlWindowController {
  open(view?: DesktopNavView): Promise<void>;
  closeForQuit(): void;
  dispose(): void;
}

export function createControlWindowController(
  service: DesktopHostServiceHandle,
): ControlWindowController {
  const { appHtmlPath, preloadPath } = resolveControlWindowAssetPaths();
  const appFileUrl = pathToFileURL(path.resolve(appHtmlPath)).toString();
  let win: BrowserWindowLike | null = null;
  let quitting = false;

  const requireTexting = () => {
    if (!service.texting) {
      throw new Error("Apple Messages driver is unavailable on this platform.");
    }
    return service.texting;
  };

  const requireWhatsApp = () => {
    if (!service.whatsapp) {
      throw new Error("WhatsApp driver is unavailable.");
    }
    return service.whatsapp;
  };

  const registeredChannels: string[] = [];
  const handle = <TArgs extends unknown[]>(channel: string, fn: (...args: TArgs) => unknown) => {
    registeredChannels.push(channel);
    ipcMain.handle(channel, async (_event, ...args) => fn(...(args as TArgs)));
  };

  handle("desktop:get-state", () => service.getUiState());
  handle("desktop:app:check-updates", () => service.checkForUpdates());
  handle("desktop:app:download-update", () => service.downloadAndInstallUpdate());
  handle("desktop:app:quit-install-update", () => service.quitAndInstallUpdate());
  handle("desktop:app:export-diagnostics", (scope: DesktopDiagnosticsScope) =>
    service.exportDiagnostics(scope),
  );
  handle("desktop:app:open-web-settings", () => service.openWebChannelSettings());

  // Apple Messages
  handle("desktop:texting:probe-fda", async () => {
    await requireTexting().probeFullDiskAccess();
    return service.getUiState();
  });
  handle("desktop:texting:open-fda-settings", () => requireTexting().openFullDiskAccessSettings());
  handle("desktop:texting:request-contacts", async () => {
    await requireTexting().requestContactsAccess();
    return service.getUiState();
  });
  handle("desktop:texting:open-contacts-settings", () => requireTexting().openContactsSettings());
  handle("desktop:texting:skip-contacts", async () => {
    await requireTexting().skipContacts();
    return service.getUiState();
  });
  handle("desktop:texting:sign-in", async () => {
    await requireTexting().signInMnevie();
    return service.getUiState();
  });
  handle("desktop:texting:takeover-here", async () => {
    await requireTexting().takeOverHere();
    return service.getUiState();
  });
  handle(
    "desktop:texting:set-sync-settings",
    async (input: { mode: "live" | "backfill"; backfillDays?: number }) => {
      await requireTexting().setSyncSettings(input);
      return service.getUiState();
    },
  );
  handle("desktop:texting:set-local-filter-mode", async (mode: "opt_out" | "opt_in") => {
    await requireTexting().setLocalFilterMode(mode);
    return service.getUiState();
  });
  handle(
    "desktop:texting:toggle-chat-excluded",
    async (externalId: string, excluded: boolean) => {
      await requireTexting().toggleChatExcluded(externalId, excluded);
      return service.getUiState();
    },
  );
  handle(
    "desktop:texting:toggle-chat-attachments",
    async (externalId: string, enabled: boolean) => {
      await requireTexting().toggleChatAttachments(externalId, enabled);
      return service.getUiState();
    },
  );
  handle("desktop:texting:refresh-chats", async () => {
    await requireTexting().refreshChats();
    return service.getUiState();
  });
  handle("desktop:texting:refresh-policy", async () => {
    await requireTexting().refreshPolicy();
    return service.getUiState();
  });
  handle("desktop:texting:pause-capture", async () => {
    await requireTexting().pauseCapture();
    return service.getUiState();
  });
  handle("desktop:texting:resume-capture", async () => {
    await requireTexting().resumeCapture();
    return service.getUiState();
  });
  handle("desktop:texting:disconnect-unlink", async () => {
    await requireTexting().disconnectAndUnlink();
    return service.getUiState();
  });

  // WhatsApp
  handle("desktop:whatsapp:accept-risk", async () => {
    await requireWhatsApp().acceptRiskDisclosure();
    return service.getUiState();
  });
  handle("desktop:whatsapp:sign-in", async () => {
    await requireWhatsApp().signInMnevie();
    return service.getUiState();
  });
  handle(
    "desktop:whatsapp:start-pairing",
    async (options?: { pairingCodeMode?: boolean }) => {
      await requireWhatsApp().startBaileys(options);
      return service.getUiState();
    },
  );
  handle("desktop:whatsapp:request-pairing-code", async (phoneNumber: string) => {
    const code = await requireWhatsApp().requestPairingCode(phoneNumber);
    return { code, state: service.getUiState() };
  });
  handle("desktop:whatsapp:relink", async () => {
    await requireWhatsApp().relinkWhatsApp();
    return service.getUiState();
  });
  handle(
    "desktop:whatsapp:set-sync-settings",
    async (input: { mode: "live" | "backfill"; backfillDays?: number }) => {
      await requireWhatsApp().setSyncSettings(input);
      return service.getUiState();
    },
  );
  handle("desktop:whatsapp:set-local-filter-mode", async (mode: "opt_out" | "opt_in") => {
    await requireWhatsApp().setLocalFilterMode(mode);
    return service.getUiState();
  });
  handle(
    "desktop:whatsapp:toggle-chat-excluded",
    async (externalId: string, excluded: boolean) => {
      await requireWhatsApp().toggleChatExcluded(externalId, excluded);
      return service.getUiState();
    },
  );
  handle(
    "desktop:whatsapp:toggle-chat-attachments",
    async (externalId: string, enabled: boolean) => {
      await requireWhatsApp().toggleChatAttachments(externalId, enabled);
      return service.getUiState();
    },
  );
  handle("desktop:whatsapp:refresh-policy", async () => {
    await requireWhatsApp().refreshPolicy();
    return service.getUiState();
  });
  handle("desktop:whatsapp:pause-capture", async () => {
    await requireWhatsApp().pauseCapture();
    return service.getUiState();
  });
  handle("desktop:whatsapp:resume-capture", async () => {
    await requireWhatsApp().resumeCapture();
    return service.getUiState();
  });
  handle("desktop:whatsapp:disconnect-unlink", async () => {
    await requireWhatsApp().disconnectAndUnlink();
    return service.getUiState();
  });
  handle("desktop:whatsapp:takeover-here", async () => {
    await requireWhatsApp().takeOverHere();
    return service.getUiState();
  });

  const unsubState = service.onStateChanged((state) => {
    if (win && !win.isDestroyed()) {
      win.webContents.send("desktop:state", state);
    }
  });

  const open = async (view?: DesktopNavView): Promise<void> => {
    if (!win || win.isDestroyed()) {
      win = new BrowserWindow({
        width: 980,
        height: 720,
        minWidth: 740,
        minHeight: 540,
        title: "Messaging Connector",
        webPreferences: {
          ...CONTROL_WINDOW_WEB_PREFERENCES,
          preload: preloadPath,
        },
      }) as unknown as BrowserWindowLike;

      win.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
      win.webContents.on("will-navigate", (event, url) => {
        if (!isAllowedControlWindowNavigation(url, appFileUrl)) {
          event.preventDefault();
        }
      });
      win.on("close", (event) => {
        if (!quitting) {
          event.preventDefault();
          win?.hide();
        }
      });
      win.on("closed", () => {
        win = null;
      });
      await win.loadFile(appHtmlPath);
    }

    if (win.isMinimized()) {
      win.restore();
    }
    win.show();
    win.focus();
    win.webContents.send("desktop:state", service.getUiState());
    if (view) {
      win.webContents.send("desktop:navigate-view", view);
    }
  };

  return {
    open,
    closeForQuit: () => {
      quitting = true;
      if (win && !win.isDestroyed()) {
        win.close();
      }
    },
    dispose: () => {
      unsubState();
      for (const ch of registeredChannels) {
        ipcMain.removeHandler(ch);
      }
      quitting = true;
      if (win && !win.isDestroyed()) {
        win.close();
      }
      win = null;
    },
  };
}
