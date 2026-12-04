import { execFile } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod";
import { getPermissionSettingsUrl, getPlatformKind } from "@mnevie/connector-kit/platform";
import type { TextingContactRecord } from "../mapper/texting-to-ingest.js";
import type { ContactsPermissionStatus } from "../types.js";

export type { ContactsPermissionStatus };

export interface ContactsLoadResult {
  status: ContactsPermissionStatus;
  contacts: TextingContactRecord[];
}

export interface ContactsLookupPort {
  getAuthorizationStatus(): Promise<ContactsPermissionStatus>;
  requestAccess(): Promise<ContactsPermissionStatus>;
  loadContacts(): Promise<ContactsLoadResult>;
  getSettingsUrl(): string | null;
}

export type ContactsHelperFlag = "--status" | "--request" | "--fetch";

export type ContactsCommandRunner = (
  binaryPath: string,
  args: readonly ContactsHelperFlag[],
  timeoutMs: number,
) => Promise<{ stdout: string; stderr: string }>;

const E164_MIN_7_DIGITS_REGEX = /^\+[1-9]\d{6,14}$/;
const DEFAULT_STATUS_TIMEOUT_MS = 10_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 60_000;
const DEFAULT_FETCH_TIMEOUT_MS = 15_000;

const HelperContactSchema = z
  .object({
    externalId: z.string().min(1),
    displayName: z.string().nullable().optional(),
    phones: z.array(z.string()).default([]),
    emails: z.array(z.string()).default([]),
  })
  .strict();

const HelperOutputSchema = z
  .object({
    status: z.enum(["authorized", "denied", "restricted", "not_determined"]),
    contacts: z.array(HelperContactSchema).optional(),
  })
  .strict();

export function normalizeContactPhone(
  rawPhone: string,
  defaultCountryCode: string | null = "1",
): string | null {
  let cleaned = rawPhone.trim();
  if (!cleaned) return null;
  if (cleaned.toLowerCase().startsWith("tel:")) {
    cleaned = cleaned.slice(4).trim();
  }
  // Strip visual formatting characters while preserving leading '+' if present.
  const hasPlus = cleaned.startsWith("+");
  let digits = cleaned.replace(/\D/g, "");
  if (!digits) return null;

  if (!hasPlus && cleaned.startsWith("00") && digits.length > 2) {
    digits = digits.slice(2);
    const candidate = `+${digits}`;
    return E164_MIN_7_DIGITS_REGEX.test(candidate) ? candidate : null;
  }

  if (hasPlus) {
    const candidate = `+${digits}`;
    return E164_MIN_7_DIGITS_REGEX.test(candidate) ? candidate : null;
  }

  if (defaultCountryCode === "1") {
    if (digits.length === 10 && /^[2-9]\d{9}$/.test(digits)) {
      const candidate = `+1${digits}`;
      return E164_MIN_7_DIGITS_REGEX.test(candidate) ? candidate : null;
    }
    if (digits.length === 11 && /^1[2-9]\d{9}$/.test(digits)) {
      const candidate = `+${digits}`;
      return E164_MIN_7_DIGITS_REGEX.test(candidate) ? candidate : null;
    }
  } else if (defaultCountryCode && /^[1-9]\d{0,2}$/.test(defaultCountryCode)) {
    const candidate = `+${defaultCountryCode}${digits}`;
    return E164_MIN_7_DIGITS_REGEX.test(candidate) ? candidate : null;
  }

  return null;
}

function normalizeContactEmail(rawEmail: string): string | null {
  const trimmed = rawEmail.trim().toLowerCase();
  if (!trimmed || !trimmed.includes("@") || /\s/.test(trimmed)) {
    return null;
  }
  return trimmed;
}

function normalizeHelperContacts(
  rawContacts: ReadonlyArray<z.infer<typeof HelperContactSchema>>,
  defaultCountryCode: string | null,
): TextingContactRecord[] {
  const out: TextingContactRecord[] = [];
  for (const item of rawContacts) {
    const phonesSet = new Set<string>();
    for (const phone of item.phones) {
      const normalized = normalizeContactPhone(phone, defaultCountryCode);
      if (normalized) {
        phonesSet.add(normalized);
      }
    }
    const emailsSet = new Set<string>();
    for (const email of item.emails) {
      const normalized = normalizeContactEmail(email);
      if (normalized) {
        emailsSet.add(normalized);
      }
    }
    if (phonesSet.size === 0 && emailsSet.size === 0) {
      continue;
    }
    const cleanName = item.displayName?.trim();
    out.push({
      externalId: item.externalId.trim(),
      ...(cleanName ? { displayName: cleanName } : {}),
      phones: [...phonesSet],
      emails: [...emailsSet],
    });
  }
  return out;
}

export function resolveContactsHelperPath(options: {
  explicitPath?: string;
  resourcesPath?: string | null;
} = {}): string | null {
  if (options.explicitPath) {
    return fs.existsSync(options.explicitPath) ? options.explicitPath : null;
  }

  const resourcesPath =
    options.resourcesPath !== undefined
      ? options.resourcesPath
      : (process as { resourcesPath?: string }).resourcesPath;

  const candidates: string[] = [];
  if (typeof resourcesPath === "string" && resourcesPath.trim().length > 0) {
    candidates.push(path.join(resourcesPath, "native", "mnevie-contacts-helper"));
  }
  candidates.push(
    fileURLToPath(new URL("../../dist/native/mnevie-contacts-helper", import.meta.url)),
    fileURLToPath(new URL("../native/mnevie-contacts-helper", import.meta.url)),
    path.resolve("dist", "native", "mnevie-contacts-helper"),
  );

  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }
  return null;
}

function defaultContactsCommandRunner(
  binaryPath: string,
  args: readonly ContactsHelperFlag[],
  timeoutMs: number,
): Promise<{ stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    execFile(
      binaryPath,
      [...args],
      {
        shell: false,
        timeout: timeoutMs,
        maxBuffer: 16 * 1024 * 1024,
        encoding: "utf8",
      },
      (err, stdout, stderr) => {
        if (err) {
          reject(err);
          return;
        }
        resolve({ stdout: stdout ?? "", stderr: stderr ?? "" });
      },
    );
  });
}

export interface MacOsContactsAdapterOptions {
  helperPath?: string;
  resourcesPath?: string | null;
  platformKind?: string;
  defaultCountryCode?: string | null;
  runHelper?: ContactsCommandRunner;
  statusTimeoutMs?: number;
  requestTimeoutMs?: number;
  fetchTimeoutMs?: number;
}

export class MacOsContactsAdapter implements ContactsLookupPort {
  private readonly explicitHelperPath?: string;
  private readonly resourcesPath?: string | null;
  private readonly platformKind?: string;
  private readonly defaultCountryCode: string | null;
  private readonly runHelper: ContactsCommandRunner;
  private readonly hasCustomRunner: boolean;
  private readonly statusTimeoutMs: number;
  private readonly requestTimeoutMs: number;
  private readonly fetchTimeoutMs: number;

  constructor(options: MacOsContactsAdapterOptions = {}) {
    this.explicitHelperPath = options.helperPath;
    this.resourcesPath = options.resourcesPath;
    this.platformKind = options.platformKind;
    this.defaultCountryCode =
      options.defaultCountryCode === undefined ? "1" : options.defaultCountryCode;
    this.hasCustomRunner = Boolean(options.runHelper);
    this.runHelper = options.runHelper ?? defaultContactsCommandRunner;
    this.statusTimeoutMs = options.statusTimeoutMs ?? DEFAULT_STATUS_TIMEOUT_MS;
    this.requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    this.fetchTimeoutMs = options.fetchTimeoutMs ?? DEFAULT_FETCH_TIMEOUT_MS;
  }

  private getEffectivePlatform(): string {
    return this.platformKind ?? getPlatformKind();
  }

  getSettingsUrl(): string | null {
    return getPermissionSettingsUrl("contacts", "macos");
  }

  private resolveBinary(): string | null {
    if (this.getEffectivePlatform() !== "macos") {
      return null;
    }
    if (this.explicitHelperPath) {
      if (this.hasCustomRunner) {
        return this.explicitHelperPath;
      }
      return fs.existsSync(this.explicitHelperPath) ? this.explicitHelperPath : null;
    }
    return resolveContactsHelperPath({
      resourcesPath: this.resourcesPath,
    });
  }

  private async invokeHelper(
    flag: ContactsHelperFlag,
    timeoutMs: number,
  ): Promise<z.infer<typeof HelperOutputSchema> | null> {
    const binaryPath = this.resolveBinary();
    if (!binaryPath) {
      return null;
    }
    try {
      const { stdout } = await this.runHelper(binaryPath, [flag], timeoutMs);
      const parsedJson = JSON.parse(stdout) as unknown;
      const validated = HelperOutputSchema.safeParse(parsedJson);
      if (!validated.success) {
        return null;
      }
      return validated.data;
    } catch {
      return null;
    }
  }

  async getAuthorizationStatus(): Promise<ContactsPermissionStatus> {
    const output = await this.invokeHelper("--status", this.statusTimeoutMs);
    return output ? output.status : "unavailable";
  }

  async requestAccess(): Promise<ContactsPermissionStatus> {
    const output = await this.invokeHelper("--request", this.requestTimeoutMs);
    return output ? output.status : "unavailable";
  }

  async loadContacts(): Promise<ContactsLoadResult> {
    const status = await this.getAuthorizationStatus();
    if (status !== "authorized") {
      return { status, contacts: [] };
    }
    const output = await this.invokeHelper("--fetch", this.fetchTimeoutMs);
    if (!output) {
      return { status: "unavailable", contacts: [] };
    }
    if (output.status !== "authorized") {
      return { status: output.status, contacts: [] };
    }
    const normalized = normalizeHelperContacts(
      output.contacts ?? [],
      this.defaultCountryCode,
    );
    return {
      status: "authorized",
      contacts: normalized,
    };
  }
}
