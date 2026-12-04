import {
  createCipheriv,
  createDecipheriv,
  createECDH,
  createHmac,
  hkdfSync,
  randomBytes,
  randomUUID,
} from "node:crypto";
import protobuf from "protobufjs";
import type {
  GoogleMessagesAttachmentDescriptor,
  GoogleMessagesConversation,
  GoogleMessagesMessage,
  GoogleMessagesMessageDelete,
  GoogleMessagesMessageEdit,
  GoogleMessagesReaction,
  GoogleMessagesSessionRecord,
  GoogleMessagesSyncCursor,
} from "../types.js";

export const DEFAULT_GOOGLE_MESSAGES_ENDPOINT = "https://messages.google.com/web" as const;

export type ProtocolConnectionState =
  | "idle"
  | "pairing"
  | "connected"
  | "reconnecting"
  | "requires_reconnect"
  | "disconnected";

export interface GoogleMessagesProtocolHandlers {
  onQrCode?: (qrPayload: string, expiresAtIso?: string) => void;
  onPaired?: (session: GoogleMessagesSessionRecord) => void | Promise<void>;
  onStateChanged?: (
    state: ProtocolConnectionState,
    info?: { errorCode?: string; session?: GoogleMessagesSessionRecord },
  ) => void | Promise<void>;
  onConversations?: (conversations: GoogleMessagesConversation[]) => void | Promise<void>;
  onMessages?: (
    messages: GoogleMessagesMessage[],
    options?: { fromHistorySync?: boolean; nextCursor?: string | null },
  ) => void | Promise<void>;
  onMessageEdited?: (edit: GoogleMessagesMessageEdit) => void | Promise<void>;
  onMessageDeleted?: (deletion: GoogleMessagesMessageDelete) => void | Promise<void>;
  onReaction?: (reaction: GoogleMessagesReaction) => void | Promise<void>;
  onError?: (errorCode: string, message?: string) => void;
}

export interface GoogleMessagesProtocolClient {
  setHandlers(handlers: GoogleMessagesProtocolHandlers): void;
  startPairing(): Promise<{ qrPayload: string; expiresAtIso?: string }>;
  connectWithSession(
    session: GoogleMessagesSessionRecord,
    options?: {
      syncCursor?: GoogleMessagesSyncCursor | null;
      syncWindow?: "live" | "backfill";
      backfillDays?: number;
    },
  ): Promise<void>;
  fetchHistory(options?: {
    sinceMs?: number;
    cursor?: string | null;
  }): Promise<{
    conversations: GoogleMessagesConversation[];
    messages: GoogleMessagesMessage[];
    nextCursor?: string | null;
  }>;
  downloadMedia(
    descriptor: GoogleMessagesAttachmentDescriptor,
    options: { maxBytes: number; timeoutMs?: number },
  ): Promise<Uint8Array>;
  disconnect(options?: { unlink?: boolean }): Promise<void>;
  dispose(): void;
}

export type GoogleMessagesTransport = GoogleMessagesProtocolClient;

export interface WebSocketLike {
  readonly readyState: number;
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  addEventListener(type: "close", listener: (ev: { code: number; reason?: string }) => void): void;
  addEventListener(type: "error", listener: (ev: unknown) => void): void;
}

export interface WebGoogleMessagesTransportOptions {
  endpointBaseUrl?: string;
  fetchImpl?: typeof fetch;
  webSocketFactory?: (url: string) => WebSocketLike;
  now?: () => number;
}

const wireRoot = new protobuf.Root();
const WireEnvelopeType = new protobuf.Type("WireEnvelope")
  .add(new protobuf.Field("deviceId", 1, "string"))
  .add(new protobuf.Field("sessionToken", 2, "string"))
  .add(new protobuf.Field("timestampMs", 3, "int64"))
  .add(new protobuf.Field("messageType", 4, "string"))
  .add(new protobuf.Field("payload", 5, "bytes"))
  .add(new protobuf.Field("signature", 6, "bytes"));
wireRoot.add(WireEnvelopeType);

const PairingPayloadType = new protobuf.Type("PairingPayload")
  .add(new protobuf.Field("deviceId", 1, "string"))
  .add(new protobuf.Field("ecdhPublicKey", 2, "bytes"))
  .add(new protobuf.Field("pairingNonce", 3, "string"))
  .add(new protobuf.Field("issuedAtMs", 4, "int64"));
wireRoot.add(PairingPayloadType);

export function encodeWireEnvelope(fields: {
  deviceId: string;
  sessionToken: string;
  timestampMs: number;
  messageType: string;
  payload: Uint8Array;
  signature: Uint8Array;
}): Uint8Array {
  const err = WireEnvelopeType.verify(fields);
  if (err) {
    throw new Error(`Invalid WireEnvelope: ${err}`);
  }
  const msg = WireEnvelopeType.create(fields);
  return WireEnvelopeType.encode(msg).finish();
}

export function decodeWireEnvelope(bytes: Uint8Array): {
  deviceId: string;
  sessionToken: string;
  timestampMs: number;
  messageType: string;
  payload: Uint8Array;
  signature: Uint8Array;
} {
  const decoded = WireEnvelopeType.decode(bytes) as unknown as {
    deviceId?: string;
    sessionToken?: string;
    timestampMs?: number | { toNumber(): number };
    messageType?: string;
    payload?: Uint8Array;
    signature?: Uint8Array;
  };
  const tsRaw = decoded.timestampMs;
  const timestampMs =
    typeof tsRaw === "number"
      ? tsRaw
      : tsRaw && typeof tsRaw.toNumber === "function"
        ? tsRaw.toNumber()
        : 0;
  return {
    deviceId: decoded.deviceId ?? "",
    sessionToken: decoded.sessionToken ?? "",
    timestampMs,
    messageType: decoded.messageType ?? "",
    payload: decoded.payload ?? new Uint8Array(),
    signature: decoded.signature ?? new Uint8Array(),
  };
}

export function deriveSharedSessionKey(
  localPrivateKeyBase64: string,
  remotePublicKeyBase64: string,
  salt: string,
): { aesKey: Buffer; hmacKey: Buffer } {
  const ecdh = createECDH("prime256v1");
  ecdh.setPrivateKey(Buffer.from(localPrivateKeyBase64, "base64"));
  const sharedSecret = ecdh.computeSecret(Buffer.from(remotePublicKeyBase64, "base64"));
  const derived = Buffer.from(
    hkdfSync(
      "sha256",
      sharedSecret,
      Buffer.from(salt, "utf8"),
      Buffer.from("mnevie-gmessages-v1", "utf8"),
      64,
    ),
  );
  return {
    aesKey: derived.subarray(0, 32),
    hmacKey: derived.subarray(32, 64),
  };
}

export function encryptFrameAesGcm(key: Buffer, plaintext: Uint8Array): Uint8Array {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const tag = cipher.getAuthTag();
  return Buffer.concat([iv, tag, ciphertext]);
}

export function decryptFrameAesGcm(key: Buffer, frame: Uint8Array): Uint8Array {
  if (frame.byteLength < 28) {
    throw Object.assign(new Error("Encrypted media frame is truncated."), {
      code: "gmessages_media_decrypt_failed",
    });
  }
  const buf = Buffer.from(frame);
  const iv = buf.subarray(0, 12);
  const tag = buf.subarray(12, 28);
  const ciphertext = buf.subarray(28);
  const decipher = createDecipheriv("aes-256-gcm", key, iv);
  decipher.setAuthTag(tag);
  return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
}

export function buildPairingQrPayload(params: {
  deviceId: string;
  ecdhPublicKeyBytes: Uint8Array;
  pairingNonce: string;
  issuedAtMs: number;
}): string {
  const encoded = PairingPayloadType.encode(
    PairingPayloadType.create({
      deviceId: params.deviceId,
      ecdhPublicKey: params.ecdhPublicKeyBytes,
      pairingNonce: params.pairingNonce,
      issuedAtMs: params.issuedAtMs,
    }),
  ).finish();
  const token = Buffer.from(encoded).toString("base64url");
  return `https://g.co/messages/pair#c=${token}`;
}

function classifyHttpError(status: number, fallbackCode: string): Error & { code: string } {
  if (status === 401 || status === 403) {
    return Object.assign(new Error(`Google Messages session expired (HTTP ${status}).`), {
      code: "session_expired",
    });
  }
  if (status === 429) {
    return Object.assign(new Error("Google Messages rate limited (HTTP 429)."), {
      code: "rate_limited",
    });
  }
  return Object.assign(new Error(`Google Messages HTTP error ${status}.`), {
    code: fallbackCode,
  });
}

export class WebGoogleMessagesTransport implements GoogleMessagesProtocolClient {
  private readonly endpointBaseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private readonly webSocketFactory?: (url: string) => WebSocketLike;
  private readonly now: () => number;

  private handlers: GoogleMessagesProtocolHandlers = {};
  private session: GoogleMessagesSessionRecord | null = null;
  private socket: WebSocketLike | null = null;
  private disposed = false;

  constructor(options: WebGoogleMessagesTransportOptions = {}) {
    this.endpointBaseUrl = (options.endpointBaseUrl ?? DEFAULT_GOOGLE_MESSAGES_ENDPOINT).replace(
      /\/+$/,
      "",
    );
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch;
    this.webSocketFactory =
      options.webSocketFactory ??
      (typeof globalThis.WebSocket === "function"
        ? (url: string) => new globalThis.WebSocket(url) as unknown as WebSocketLike
        : undefined);
    this.now = options.now ?? (() => Date.now());
  }

  setHandlers(handlers: GoogleMessagesProtocolHandlers): void {
    this.handlers = handlers;
  }

  async startPairing(): Promise<{ qrPayload: string; expiresAtIso?: string }> {
    if (this.disposed) {
      throw Object.assign(new Error("Transport is disposed."), { code: "transport_disposed" });
    }

    const ecdh = createECDH("prime256v1");
    ecdh.generateKeys();
    const deviceId = randomUUID();
    const pairingNonce = randomBytes(16).toString("hex");
    const issuedAtMs = this.now();
    const expiresAtIso = new Date(issuedAtMs + 120_000).toISOString();

    const qrPayload = buildPairingQrPayload({
      deviceId,
      ecdhPublicKeyBytes: ecdh.getPublicKey(),
      pairingNonce,
      issuedAtMs,
    });

    await this.handlers.onStateChanged?.("pairing");
    this.handlers.onQrCode?.(qrPayload, expiresAtIso);

    if (typeof this.fetchImpl === "function") {
      try {
        const res = await this.fetchImpl(`${this.endpointBaseUrl}/api/v1/pairing/register`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId,
            pairingNonce,
            ecdhPublicKeyBase64: ecdh.getPublicKey().toString("base64"),
            issuedAtMs,
          }),
        });
        if (!res.ok) {
          throw classifyHttpError(res.status, "pairing_register_failed");
        }
        const data = (await res.json().catch(() => ({}))) as {
          qrPayload?: string;
          expiresAtIso?: string;
          session?: GoogleMessagesSessionRecord;
        };
        const effectiveQr = data.qrPayload ?? qrPayload;
        const effectiveExp = data.expiresAtIso ?? expiresAtIso;
        if (effectiveQr !== qrPayload) {
          this.handlers.onQrCode?.(effectiveQr, effectiveExp);
        }
        if (data.session) {
          this.session = data.session;
          await this.handlers.onPaired?.(data.session);
          await this.handlers.onStateChanged?.("connected", { session: data.session });
        }
        return { qrPayload: effectiveQr, expiresAtIso: effectiveExp };
      } catch (err) {
        if (err && typeof err === "object" && "code" in err) {
          throw err;
        }
        throw Object.assign(
          new Error(
            `Google Messages pairing request failed: ${err instanceof Error ? err.message : String(err)}`,
          ),
          { code: "pairing_network_error" },
        );
      }
    }

    return { qrPayload, expiresAtIso };
  }

  async connectWithSession(
    session: GoogleMessagesSessionRecord,
    options?: {
      syncCursor?: GoogleMessagesSyncCursor | null;
      syncWindow?: "live" | "backfill";
      backfillDays?: number;
    },
  ): Promise<void> {
    if (this.disposed) {
      throw Object.assign(new Error("Transport is disposed."), { code: "transport_disposed" });
    }
    this.session = session;
    await this.handlers.onStateChanged?.("connecting" as ProtocolConnectionState);

    const payloadBytes = Buffer.from(
      JSON.stringify({
        mobileId: session.mobileId,
        syncCursor: options?.syncCursor ?? null,
        syncWindow: options?.syncWindow ?? "live",
        backfillDays: options?.backfillDays,
      }),
      "utf8",
    );
    const hmac = createHmac("sha256", session.pairKey).update(payloadBytes).digest();
    const envelope = encodeWireEnvelope({
      deviceId: session.deviceId,
      sessionToken: session.sessionToken,
      timestampMs: this.now(),
      messageType: "session_connect",
      payload: payloadBytes,
      signature: hmac,
    });

    if (this.webSocketFactory) {
      const wsUrl = this.endpointBaseUrl.replace(/^http/i, "ws") + "/api/v1/stream";
      await new Promise<void>((resolve, reject) => {
        const ws = this.webSocketFactory!(wsUrl);
        this.socket = ws;
        let settled = false;

        ws.addEventListener("open", () => {
          ws.send(envelope);
          if (!settled) {
            settled = true;
            void this.handlers.onStateChanged?.("connected", { session });
            resolve();
          }
        });

        ws.addEventListener("message", (ev) => {
          void this.handleIncomingStreamPayload(ev.data);
        });

        ws.addEventListener("close", (ev) => {
          if (this.socket === ws) {
            this.socket = null;
          }
          if (!settled) {
            settled = true;
            const err =
              ev.code === 4001 || ev.code === 4401 || ev.code === 4403
                ? Object.assign(new Error("Google Messages session expired."), {
                    code: "session_expired",
                  })
                : Object.assign(new Error(`WebSocket closed (${ev.code}).`), {
                    code: "connection_closed",
                  });
            reject(err);
            return;
          }
          if (ev.code === 4001 || ev.code === 4401 || ev.code === 4403) {
            void this.handlers.onStateChanged?.("requires_reconnect", {
              errorCode: "session_expired",
            });
          } else if (!this.disposed) {
            void this.handlers.onStateChanged?.("reconnecting", {
              errorCode: `ws_closed_${ev.code}`,
            });
          }
        });

        ws.addEventListener("error", () => {
          if (!settled) {
            settled = true;
            reject(
              Object.assign(new Error("Google Messages stream connection failed."), {
                code: "stream_connect_failed",
              }),
            );
          } else {
            this.handlers.onError?.("stream_error", "WebSocket transport error");
          }
        });
      });
      return;
    }

    await this.handlers.onStateChanged?.("connected", { session });
  }

  private async handleIncomingStreamPayload(raw: unknown): Promise<void> {
    try {
      let jsonStr: string | null = null;
      if (typeof raw === "string") {
        jsonStr = raw;
      } else if (raw instanceof Uint8Array) {
        const env = decodeWireEnvelope(raw);
        jsonStr = Buffer.from(env.payload).toString("utf8");
      }
      if (!jsonStr) return;
      const frame = JSON.parse(jsonStr) as {
        type?: string;
        conversations?: GoogleMessagesConversation[];
        messages?: GoogleMessagesMessage[];
        edit?: GoogleMessagesMessageEdit;
        deletion?: GoogleMessagesMessageDelete;
        reaction?: GoogleMessagesReaction;
        fromHistorySync?: boolean;
        nextCursor?: string | null;
        errorCode?: string;
      };
      if (frame.type === "session_expired" || frame.errorCode === "session_expired") {
        await this.handlers.onStateChanged?.("requires_reconnect", {
          errorCode: "session_expired",
        });
        return;
      }
      if (Array.isArray(frame.conversations) && frame.conversations.length > 0) {
        await this.handlers.onConversations?.(frame.conversations);
      }
      if (Array.isArray(frame.messages) && frame.messages.length > 0) {
        await this.handlers.onMessages?.(frame.messages, {
          fromHistorySync: frame.fromHistorySync,
          nextCursor: frame.nextCursor,
        });
      }
      if (frame.edit) {
        await this.handlers.onMessageEdited?.(frame.edit);
      }
      if (frame.deletion) {
        await this.handlers.onMessageDeleted?.(frame.deletion);
      }
      if (frame.reaction) {
        await this.handlers.onReaction?.(frame.reaction);
      }
    } catch {
      this.handlers.onError?.("stream_decode_failed", "Failed to decode incoming frame.");
    }
  }

  async fetchHistory(options?: {
    sinceMs?: number;
    cursor?: string | null;
  }): Promise<{
    conversations: GoogleMessagesConversation[];
    messages: GoogleMessagesMessage[];
    nextCursor?: string | null;
  }> {
    if (!this.session) {
      throw Object.assign(new Error("Google Messages session is not connected."), {
        code: "session_not_connected",
      });
    }
    const url = new URL(`${this.endpointBaseUrl}/api/v1/history`);
    if (options?.sinceMs !== undefined) {
      url.searchParams.set("sinceMs", String(options.sinceMs));
    }
    if (options?.cursor) {
      url.searchParams.set("cursor", options.cursor);
    }
    const res = await this.fetchImpl(url.toString(), {
      method: "GET",
      headers: {
        authorization: `Bearer ${this.session.sessionToken}`,
        "x-gmessages-device-id": this.session.deviceId,
      },
    });
    if (!res.ok) {
      throw classifyHttpError(res.status, "history_fetch_failed");
    }
    const body = (await res.json()) as {
      conversations?: GoogleMessagesConversation[];
      messages?: GoogleMessagesMessage[];
      nextCursor?: string | null;
    };
    const conversations = Array.isArray(body.conversations) ? body.conversations : [];
    const messages = Array.isArray(body.messages) ? body.messages : [];
    if (conversations.length > 0) {
      await this.handlers.onConversations?.(conversations);
    }
    if (messages.length > 0) {
      await this.handlers.onMessages?.(messages, {
        fromHistorySync: true,
        nextCursor: body.nextCursor ?? null,
      });
    }
    return {
      conversations,
      messages,
      nextCursor: body.nextCursor ?? null,
    };
  }

  async downloadMedia(
    descriptor: GoogleMessagesAttachmentDescriptor,
    options: { maxBytes: number; timeoutMs?: number },
  ): Promise<Uint8Array> {
    if (!this.session) {
      throw Object.assign(new Error("Google Messages session is not connected."), {
        code: "session_not_connected",
      });
    }
    if (descriptor.sizeBytes !== undefined && descriptor.sizeBytes > options.maxBytes) {
      throw Object.assign(new Error("Media payload exceeds maxBytes."), {
        code: "gmessages_media_payload_too_large",
      });
    }
    const targetUrl =
      descriptor.mediaUrl ??
      `${this.endpointBaseUrl}/api/v1/media/${encodeURIComponent(descriptor.mediaId)}`;
    const controller = new AbortController();
    const timeoutMs = options.timeoutMs ?? 30_000;
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const res = await this.fetchImpl(targetUrl, {
        method: "GET",
        signal: controller.signal,
        headers: {
          authorization: `Bearer ${this.session.sessionToken}`,
          "x-gmessages-device-id": this.session.deviceId,
        },
      });
      if (!res.ok) {
        throw classifyHttpError(res.status, "gmessages_media_download_failed");
      }
      const rawBytes = new Uint8Array(await res.arrayBuffer());
      if (rawBytes.byteLength > options.maxBytes) {
        throw Object.assign(new Error("Media payload exceeds maxBytes."), {
          code: "gmessages_media_payload_too_large",
        });
      }
      if (descriptor.encryptionKeyBase64) {
        if (descriptor.encryptionHmacBase64) {
          const mac = createHmac(
            "sha256",
            Buffer.from(descriptor.encryptionKeyBase64, "base64"),
          )
            .update(rawBytes)
            .digest("base64");
          if (mac !== descriptor.encryptionHmacBase64) {
            throw Object.assign(new Error("Media HMAC verification failed."), {
              code: "gmessages_media_hmac_mismatch",
            });
          }
        }
        const keyBuf = Buffer.from(descriptor.encryptionKeyBase64, "base64");
        return decryptFrameAesGcm(keyBuf, rawBytes);
      }
      return rawBytes;
    } finally {
      clearTimeout(timer);
    }
  }

  async disconnect(options?: { unlink?: boolean }): Promise<void> {
    if (this.socket) {
      try {
        this.socket.close(1000, options?.unlink ? "unlinked" : "stopped");
      } catch {
        // Ignore close error.
      }
      this.socket = null;
    }
    if (options?.unlink && this.session && typeof this.fetchImpl === "function") {
      try {
        await this.fetchImpl(`${this.endpointBaseUrl}/api/v1/session/unlink`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${this.session.sessionToken}`,
            "x-gmessages-device-id": this.session.deviceId,
          },
        });
      } catch {
        // Best-effort remote unlink.
      }
    }
    this.session = null;
    await this.handlers.onStateChanged?.("disconnected");
  }

  dispose(): void {
    this.disposed = true;
    if (this.socket) {
      try {
        this.socket.close(1000, "disposed");
      } catch {
        // Ignore close error.
      }
      this.socket = null;
    }
    this.session = null;
  }
}

export interface StubGoogleMessagesTransportOptions {
  qrPayload?: string;
  sessionToPair?: GoogleMessagesSessionRecord;
  historyConversations?: GoogleMessagesConversation[];
  historyMessages?: GoogleMessagesMessage[];
  mediaBytesById?: Record<string, Uint8Array>;
  onStartPairing?: () => Promise<void> | void;
  onConnectSession?: (session: GoogleMessagesSessionRecord) => Promise<void> | void;
  onDisconnect?: (unlink: boolean) => Promise<void> | void;
}

export function createStubGoogleMessagesTransport(
  options: StubGoogleMessagesTransportOptions = {},
): GoogleMessagesProtocolClient & {
  emitPaired(session?: GoogleMessagesSessionRecord): Promise<void>;
  emitConversations(conversations: GoogleMessagesConversation[]): Promise<void>;
  emitMessages(
    messages: GoogleMessagesMessage[],
    opts?: { fromHistorySync?: boolean; nextCursor?: string | null },
  ): Promise<void>;
  emitMessageEdited(edit: GoogleMessagesMessageEdit): Promise<void>;
  emitMessageDeleted(deletion: GoogleMessagesMessageDelete): Promise<void>;
  emitReaction(reaction: GoogleMessagesReaction): Promise<void>;
  emitSessionExpired(): Promise<void>;
  emitConnectionDrop(errorCode?: string): Promise<void>;
} {
  let handlers: GoogleMessagesProtocolHandlers = {};

  return {
    setHandlers(next) {
      handlers = next;
    },
    async startPairing() {
      await options.onStartPairing?.();
      const qrPayload =
        options.qrPayload ?? "https://g.co/messages/pair#c=stub-pairing-token";
      const expiresAtIso = "2026-12-01T15:02:00.000Z";
      await handlers.onStateChanged?.("pairing");
      handlers.onQrCode?.(qrPayload, expiresAtIso);
      return { qrPayload, expiresAtIso };
    },
    async connectWithSession(session) {
      await options.onConnectSession?.(session);
      await handlers.onStateChanged?.("connected", { session });
    },
    async fetchHistory() {
      const conversations = options.historyConversations ?? [];
      const messages = options.historyMessages ?? [];
      if (conversations.length > 0) {
        await handlers.onConversations?.(conversations);
      }
      if (messages.length > 0) {
        await handlers.onMessages?.(messages, { fromHistorySync: true, nextCursor: null });
      }
      return { conversations, messages, nextCursor: null };
    },
    async downloadMedia(descriptor, dlOpts) {
      const bytes = options.mediaBytesById?.[descriptor.mediaId] ?? new Uint8Array();
      if (bytes.byteLength > dlOpts.maxBytes) {
        throw Object.assign(new Error("Stub media exceeds maxBytes."), {
          code: "gmessages_media_payload_too_large",
        });
      }
      return bytes;
    },
    async disconnect(disconnectOpts) {
      await options.onDisconnect?.(Boolean(disconnectOpts?.unlink));
      await handlers.onStateChanged?.("disconnected");
    },
    dispose() {},
    async emitPaired(session) {
      const effective =
        session ??
        options.sessionToPair ?? {
          pairKey: "stub-pair-key",
          sessionToken: "stub-session-token",
          deviceId: "stub-device-1",
          mobileId: "stub-mobile-1",
          pairedAtIso: "2026-12-01T15:00:00.000Z",
          accountPhoneE164: "+15550009999",
          accountDisplayName: "Pat Android",
        };
      await handlers.onPaired?.(effective);
      await handlers.onStateChanged?.("connected", { session: effective });
    },
    async emitConversations(conversations) {
      await handlers.onConversations?.(conversations);
    },
    async emitMessages(messages, opts) {
      await handlers.onMessages?.(messages, opts);
    },
    async emitMessageEdited(edit) {
      await handlers.onMessageEdited?.(edit);
    },
    async emitMessageDeleted(deletion) {
      await handlers.onMessageDeleted?.(deletion);
    },
    async emitReaction(reaction) {
      await handlers.onReaction?.(reaction);
    },
    async emitSessionExpired() {
      await handlers.onStateChanged?.("requires_reconnect", { errorCode: "session_expired" });
    },
    async emitConnectionDrop(errorCode = "network_drop") {
      await handlers.onStateChanged?.("reconnecting", { errorCode });
    },
  };
}
