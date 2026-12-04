import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { ConnectorDirection } from "@mnevie/connector-core/ui";
import { BrowserWindow, ipcMain } from "electron";
import type { DesktopHostServiceHandle } from "../runtime/desktop-host-service.js";
import type { DesktopNavView } from "./ipc-types.js";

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

export interface IpcMainLike {
  handle(channel: string, listener: (event: unknown, ...args: unknown[]) => unknown): void;
  removeHandler(channel: string): void;
}

export interface ControlWindowController {
  open(view?: DesktopNavView): Promise<void>;
  closeForQuit(): void;
  dispose(): void;
}

function assertNonEmptyString(value: unknown, fieldName: string): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new TypeError(`Invalid IPC argument "${fieldName}": expected non-empty string.`);
  }
  return value;
}

function assertDirection(value: unknown): ConnectorDirection {
  if (value !== "incoming" && value !== "outgoing") {
    throw new TypeError(`Invalid IPC argument "direction": expected "incoming" or "outgoing".`);
  }
  return value;
}

function assertBoolean(value: unknown, fieldName: string): boolean {
  if (typeof value !== "boolean") {
    throw new TypeError(`Invalid IPC argument "${fieldName}": expected boolean.`);
  }
  return value;
}

function assertFilterMode(value: unknown): "opt_out" | "opt_in" {
  if (value !== "opt_out" && value !== "opt_in") {
    throw new TypeError(`Invalid IPC argument "mode": expected "opt_out" or "opt_in".`);
  }
  return value;
}

function assertPlainRecord(
  value: unknown,
  fieldName: string,
): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new TypeError(`Invalid IPC argument "${fieldName}": expected plain object.`);
  }
  return value as Record<string, unknown>;
}

function assertOptionalPlainRecord(
  value: unknown,
  fieldName: string,
): Record<string, unknown> | undefined {
  if (value === undefined) {
    return undefined;
  }
  return assertPlainRecord(value, fieldName);
}

export function registerControlWindowIpcHandlers(
  service: DesktopHostServiceHandle,
  ipc: IpcMainLike = ipcMain,
): () => void {
  const registeredChannels: string[] = [];
  const handle = (channel: string, fn: (...args: unknown[]) => unknown) => {
    registeredChannels.push(channel);
    ipc.handle(channel, async (_event, ...args) => fn(...args));
  };

  handle("mc:get-state", () => service.getUiState());
  handle("mc:app:check-updates", () => service.checkForUpdates());
  handle("mc:app:download-update", () => service.downloadAndInstallUpdate());
  handle("mc:app:quit-install-update", () => service.quitAndInstallUpdate());
  handle("mc:app:export-diagnostics", (scope) => {
    const validScope = scope === undefined ? "all" : assertNonEmptyString(scope, "scope");
    return service.exportDiagnostics(validScope);
  });

  handle("mc:invoke-action", (direction, connectorId, actionId, payload) => {
    const validDirection = assertDirection(direction);
    const validId = assertNonEmptyString(connectorId, "connectorId");
    const validAction = assertNonEmptyString(actionId, "actionId");
    const validPayload = assertOptionalPlainRecord(payload, "payload");
    return service.invokeAction(validDirection, validId, validAction, validPayload);
  });

  handle("mc:filters:set-mode", (connectorId, mode) => {
    const validId = assertNonEmptyString(connectorId, "connectorId");
    const validMode = assertFilterMode(mode);
    return service.filters.setMode(validId, validMode);
  });

  handle("mc:filters:toggle-excluded", (connectorId, externalId, excluded) => {
    const validId = assertNonEmptyString(connectorId, "connectorId");
    const validExternalId = assertNonEmptyString(externalId, "externalId");
    const validExcluded = assertBoolean(excluded, "excluded");
    return service.filters.toggleExcluded(validId, validExternalId, validExcluded);
  });

  handle("mc:filters:toggle-attachments", (connectorId, externalId, enabled) => {
    const validId = assertNonEmptyString(connectorId, "connectorId");
    const validExternalId = assertNonEmptyString(externalId, "externalId");
    const validEnabled = assertBoolean(enabled, "enabled");
    return service.filters.toggleAttachments(validId, validExternalId, validEnabled);
  });

  handle("mc:filters:refresh-chats", (connectorId) => {
    const validId = assertNonEmptyString(connectorId, "connectorId");
    return service.filters.refreshChats(validId);
  });

  handle("mc:routes:set-enabled", (incomingId, outgoingId, enabled) => {
    const validIncomingId = assertNonEmptyString(incomingId, "incomingId");
    const validOutgoingId = assertNonEmptyString(outgoingId, "outgoingId");
    const validEnabled = assertBoolean(enabled, "enabled");
    return service.routes.setEnabled(validIncomingId, validOutgoingId, validEnabled);
  });

  handle("mc:destinations:list-catalog", () => service.destinations.listCatalog());

  handle("mc:destinations:add", (rawInput) => {
    const validInput = assertPlainRecord(rawInput, "input");
    const validId = assertNonEmptyString(validInput["id"], "id");
    const validConfig = assertOptionalPlainRecord(validInput["config"], "config");
    return service.destinations.addDestination({
      id: validId,
      ...(validConfig !== undefined ? { config: validConfig } : {}),
    });
  });

  return () => {
    for (const ch of registeredChannels) {
      ipc.removeHandler(ch);
    }
  };
}

export function createControlWindowController(
  service: DesktopHostServiceHandle,
): ControlWindowController {
  const { appHtmlPath, preloadPath } = resolveControlWindowAssetPaths();
  const appFileUrl = pathToFileURL(path.resolve(appHtmlPath)).toString();
  let win: BrowserWindowLike | null = null;
  let quitting = false;

  const disposeIpc = registerControlWindowIpcHandlers(service);

  const unsubState = service.onStateChanged((state) => {
    if (win && !win.isDestroyed()) {
      win.webContents.send("mc:state", state);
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
    win.webContents.send("mc:state", service.getUiState());
    if (view) {
      win.webContents.send("mc:navigate-view", view);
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
      disposeIpc();
      quitting = true;
      if (win && !win.isDestroyed()) {
        win.close();
      }
      win = null;
    },
  };
}
