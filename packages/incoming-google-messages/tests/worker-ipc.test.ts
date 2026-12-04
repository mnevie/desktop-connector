import { EventEmitter } from "node:events";
import { createECDH, createHmac, randomBytes } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  GoogleMessagesWorkerBridge,
  WebGoogleMessagesTransport,
  createGoogleMessagesWorkerController,
  createStubGoogleMessagesTransport,
  decodeWireEnvelope,
  decryptFrameAesGcm,
  deriveSharedSessionKey,
  encodeWireEnvelope,
  encryptFrameAesGcm,
  type GoogleMessagesSessionRecord,
  type ParentPortLike,
  type WebSocketLike,
  type WorkerTransport,
} from "../src/index.js";

function createInMemoryPortAndTransport(): {
  port: ParentPortLike;
  transport: WorkerTransport;
  emitExit: (code: number) => void;
  killSpy: ReturnType<typeof vi.fn>;
} {
  const toWorker = new EventEmitter();
  const toMain = new EventEmitter();
  const queuedToMain: unknown[] = [];
  let mainSubscribed = false;
  const killSpy = vi.fn(() => true);

  const port: ParentPortLike = {
    postMessage(msg: unknown) {
      queueMicrotask(() => {
        if (!mainSubscribed) {
          queuedToMain.push(msg);
        } else {
          toMain.emit("message", msg);
        }
      });
    },
    on(_event: "message", listener: (ev: { data: unknown }) => void) {
      toWorker.on("message", listener);
    },
    off(_event: "message", listener: (ev: { data: unknown }) => void) {
      toWorker.off("message", listener);
    },
  };

  const transport: WorkerTransport = {
    postMessage(msg: unknown) {
      queueMicrotask(() => toWorker.emit("message", { data: msg }));
    },
    onMessage(listener: (msg: unknown) => void) {
      mainSubscribed = true;
      toMain.on("message", listener);
      while (queuedToMain.length > 0) {
        const buffered = queuedToMain.shift();
        queueMicrotask(() => listener(buffered));
      }
      return () => toMain.off("message", listener);
    },
    onExit(listener: (code: number) => void) {
      toMain.on("exit", listener);
      return () => toMain.off("exit", listener);
    },
    kill: killSpy,
  };

  return {
    port,
    transport,
    emitExit: (code: number) => toMain.emit("exit", code),
    killSpy,
  };
}

const activeCleanups: Array<() => void> = [];

afterEach(() => {
  while (activeCleanups.length > 0) {
    activeCleanups.pop()!();
  }
});

describe("Google Messages worker IPC + clean-room protocol", () => {
  it("supports pairing, session connect, history fetch, media download, and clean unlink without unsolicited network on init", async () => {
    const { port, transport } = createInMemoryPortAndTransport();
    const onDisconnect = vi.fn();
    let createCount = 0;

    const stub = createStubGoogleMessagesTransport({
      qrPayload: "https://g.co/messages/pair#c=test-qr-1",
      historyConversations: [
        {
          threadId: "t-1",
          title: "Alex",
          isGroup: false,
          isRcs: true,
          lastMessageAtMs: 1_764_580_000_000,
        },
      ],
      historyMessages: [
        {
          messageId: "m-1",
          threadId: "t-1",
          senderPhoneE164: "+15550001122",
          isFromSelf: false,
          text: "Hello via RCS",
          timestampMs: 1_764_580_000_000,
          isRcs: true,
        },
      ],
      mediaBytesById: {
        "media-ok": new Uint8Array([1, 2, 3, 4]),
        "media-big": new Uint8Array(64),
      },
      onDisconnect,
    });

    const controller = createGoogleMessagesWorkerController(port, {
      createProtocolClient: () => {
        createCount += 1;
        return stub;
      },
    });
    activeCleanups.push(() => controller.dispose());

    const states: string[] = [];
    const qrCodes: string[] = [];
    const receivedEvents: unknown[] = [];

    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: {
        onStateChanged: (s) => {
          states.push(s.state);
        },
        onQrUpdated: (q) => {
          qrCodes.push(q.qrPayload);
        },
        onEventsReceived: (ev) => {
          receivedEvents.push(ev);
        },
      },
    });
    activeCleanups.push(() => bridge.dispose());

    await bridge.waitUntilReady();
    expect(await bridge.ping()).toBe(true);
    await bridge.init({ endpointBaseUrl: "https://messages.google.com/web" });

    // init/ping MUST NOT instantiate or connect the protocol client.
    expect(createCount).toBe(0);

    // Explicit pairing starts protocol client & emits QR.
    const pairRes = await bridge.startPairing();
    expect(pairRes.qrPayload).toBe("https://g.co/messages/pair#c=test-qr-1");
    expect(createCount).toBe(1);
    await new Promise((r) => setTimeout(r, 15));
    expect(qrCodes).toContain("https://g.co/messages/pair#c=test-qr-1");

    const session: GoogleMessagesSessionRecord = {
      pairKey: "pair-key-1",
      sessionToken: "token-1",
      deviceId: "dev-1",
      mobileId: "mob-1",
      pairedAtIso: "2026-12-01T12:00:00.000Z",
      accountPhoneE164: "+15550009999",
    };
    await stub.emitPaired(session);
    await new Promise((r) => setTimeout(r, 15));
    expect(states).toContain("connected");

    const hist = await bridge.fetchHistory();
    expect(hist.conversations).toHaveLength(1);
    expect(hist.messages).toHaveLength(1);
    await new Promise((r) => setTimeout(r, 15));
    expect(receivedEvents.length).toBeGreaterThanOrEqual(2);

    const media = await bridge.downloadMedia(
      { mediaId: "media-ok", mimeType: "image/png" },
      { maxBytes: 1024 },
    );
    expect(Array.from(media)).toEqual([1, 2, 3, 4]);

    await expect(
      bridge.downloadMedia({ mediaId: "media-big", mimeType: "image/png" }, { maxBytes: 16 }),
    ).rejects.toMatchObject({ code: "gmessages_media_payload_too_large" });

    await bridge.disconnectUnlink(true);
    expect(onDisconnect).toHaveBeenCalledWith(true);
    await bridge.stop({ timeoutMs: 1_000 });
  });

  it("applies exponential reconnect backoff on transient failures and stops on session_expired", async () => {
    const { port, transport } = createInMemoryPortAndTransport();
    let connectAttempts = 0;

    const stub = createStubGoogleMessagesTransport({
      onConnectSession: async () => {
        connectAttempts += 1;
        if (connectAttempts === 1) {
          throw Object.assign(new Error("Transient failure"), { code: "network_timeout" });
        }
      },
    });

    const controller = createGoogleMessagesWorkerController(port, {
      createProtocolClient: () => stub,
      baseReconnectDelayMs: 20,
      maxReconnectDelayMs: 50,
      maxReconnectAttempts: 3,
    });
    activeCleanups.push(() => controller.dispose());

    const observedStates: Array<{ state: string; errorCode?: string }> = [];
    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: {
        onStateChanged: (s) => {
          observedStates.push({ state: s.state, errorCode: s.errorCode });
        },
      },
    });
    activeCleanups.push(() => bridge.dispose());

    await bridge.waitUntilReady();

    const session: GoogleMessagesSessionRecord = {
      pairKey: "pk",
      sessionToken: "st",
      deviceId: "dev",
      mobileId: "mob",
      pairedAtIso: "2026-12-01T12:00:00.000Z",
    };

    await expect(bridge.connectSession(session)).rejects.toMatchObject({
      code: "network_timeout",
    });

    // Wait for backoff retry to succeed.
    await vi.waitFor(
      () => {
        expect(connectAttempts).toBe(2);
        expect(observedStates.some((s) => s.state === "connected")).toBe(true);
      },
      { timeout: 2_000 },
    );

    // Session expiry must transition to requires_reconnect and NOT keep retrying.
    await stub.emitSessionExpired();
    await vi.waitFor(
      () => {
        expect(
          observedStates.some(
            (s) => s.state === "requires_reconnect" && s.errorCode === "session_expired",
          ),
        ).toBe(true);
      },
      { timeout: 2_000 },
    );
    await new Promise((r) => setTimeout(r, 80));
    expect(connectAttempts).toBe(2);
  });

  it("enforces bounded stop timeout and rejects pending RPCs on unexpected worker exit", async () => {
    const { port, transport, emitExit, killSpy } = createInMemoryPortAndTransport();
    void port;

    const onExit = vi.fn();
    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: { onExit },
    });

    const pingPromise = bridge.ping();
    emitExit(1);
    await expect(pingPromise).rejects.toThrow(/exited with code 1/);
    expect(onExit).toHaveBeenCalledWith(1);
    bridge.dispose();

    // Unresponsive stop() must resolve within bounded timeoutMs and kill transport.
    const unresponsive = createInMemoryPortAndTransport();
    const bridge2 = new GoogleMessagesWorkerBridge({
      transport: unresponsive.transport,
    });
    const startedAt = Date.now();
    await bridge2.stop({ timeoutMs: 80 });
    expect(Date.now() - startedAt).toBeLessThan(1_000);
    expect(unresponsive.killSpy).toHaveBeenCalled();
    expect(killSpy).toHaveBeenCalled();
  });

  it("round-trips clean-room protobuf WireEnvelope, ECDH HKDF, and AES-GCM media framing", async () => {
    const alice = createECDH("prime256v1");
    alice.generateKeys();
    const bob = createECDH("prime256v1");
    bob.generateKeys();

    const aliceKeys = deriveSharedSessionKey(
      alice.getPrivateKey("base64"),
      bob.getPublicKey("base64"),
      "salt-1",
    );
    const bobKeys = deriveSharedSessionKey(
      bob.getPrivateKey("base64"),
      alice.getPublicKey("base64"),
      "salt-1",
    );
    expect(aliceKeys.aesKey.equals(bobKeys.aesKey)).toBe(true);

    const plaintext = new TextEncoder().encode("RCS attachment bytes");
    const encrypted = encryptFrameAesGcm(aliceKeys.aesKey, plaintext);
    const decrypted = decryptFrameAesGcm(bobKeys.aesKey, encrypted);
    expect(Buffer.from(decrypted).toString("utf8")).toBe("RCS attachment bytes");

    const encodedEnv = encodeWireEnvelope({
      deviceId: "dev-1",
      sessionToken: "tok-1",
      timestampMs: 1_764_580_000_000,
      messageType: "sync",
      payload: encrypted,
      signature: Buffer.from("sig"),
    });
    const decodedEnv = decodeWireEnvelope(encodedEnv);
    expect(decodedEnv.deviceId).toBe("dev-1");
    expect(decodedEnv.messageType).toBe("sync");
    expect(decodedEnv.timestampMs).toBe(1_764_580_000_000);

    // WebGoogleMessagesTransport must not call fetch on construction.
    const fetchSpy = vi.fn(async () => {
      return new Response(JSON.stringify({ qrPayload: "https://g.co/messages/pair#c=ok" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    });
    const webTransport = new WebGoogleMessagesTransport({
      fetchImpl: fetchSpy as unknown as typeof fetch,
    });
    expect(fetchSpy).not.toHaveBeenCalled();

    const pairResult = await webTransport.startPairing();
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(pairResult.qrPayload).toBe("https://g.co/messages/pair#c=ok");
    webTransport.dispose();
  });

  it("transitions to requires_reconnect after maxReconnectAttempts and handles worker stop RPC errors + transport media crypto/HTTP guards", async () => {
    const { port, transport } = createInMemoryPortAndTransport();
    let connectAttempts = 0;
    const stub = createStubGoogleMessagesTransport({
      onConnectSession: async () => {
        connectAttempts += 1;
        throw Object.assign(new Error("Down"), { code: "network_down" });
      },
      onDisconnect: async () => {
        throw new Error("Disconnect RPC failed");
      },
    });

    const controller = createGoogleMessagesWorkerController(port, {
      createProtocolClient: () => stub,
      baseReconnectDelayMs: 10,
      maxReconnectDelayMs: 15,
      maxReconnectAttempts: 2,
    });
    activeCleanups.push(() => controller.dispose());

    const observed: Array<{ state: string; errorCode?: string; retryDelayMs?: number }> = [];
    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: {
        onStateChanged: (s) => {
          observed.push({ state: s.state, errorCode: s.errorCode, retryDelayMs: s.retryDelayMs });
        },
      },
    });
    activeCleanups.push(() => bridge.dispose());

    await bridge.waitUntilReady();
    await expect(
      bridge.connectSession({
        pairKey: "pk",
        sessionToken: "st",
        deviceId: "dev",
        mobileId: "mob",
        pairedAtIso: "2026-12-01T12:00:00.000Z",
      }),
    ).rejects.toMatchObject({ code: "network_down" });

    await vi.waitFor(
      () => {
        expect(connectAttempts).toBe(3); // 1 initial + 2 retries
        expect(
          observed.some((s) => s.state === "requires_reconnect" && s.errorCode === "network_down"),
        ).toBe(true);
      },
      { timeout: 2_000 },
    );

    const retryDelays = observed.filter((s) => s.state === "reconnecting").map((s) => s.retryDelayMs);
    expect(retryDelays).toEqual([10, 15]);

    // stop() must still resolve cleanly and dispose even when worker disconnect() throws.
    await expect(bridge.stop({ timeoutMs: 200, revoke: true })).resolves.toBeUndefined();

    // WebGoogleMessagesTransport classifies 401/403 as session_expired, 429 as rate_limited,
    // and enforces maxBytes + HMAC + AES-GCM decryption on downloadMedia.
    const aesKey = randomBytes(32);
    const encrypted = encryptFrameAesGcm(aesKey, new TextEncoder().encode("secret-photo"));
    const validMac = createHmac("sha256", aesKey).update(encrypted).digest("base64");

    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(new Response("unauthorized", { status: 401 }))
      .mockResolvedValueOnce(new Response("rate limited", { status: 429 }))
      .mockResolvedValueOnce(new Response(encrypted, { status: 200 }))
      .mockResolvedValueOnce(new Response(encrypted, { status: 200 }))
      .mockResolvedValueOnce(new Response(new Uint8Array(64), { status: 200 }));

    const webTransport = new WebGoogleMessagesTransport({
      endpointBaseUrl: "https://messages.example.test/web",
      fetchImpl: fetchMock as unknown as typeof fetch,
      webSocketFactory: (): WebSocketLike => {
        const ws: WebSocketLike = {
          readyState: 1,
          send: () => {},
          close: () => {},
          addEventListener: (type: string, fn: (ev: never) => void) => {
            if (type === "open") {
              queueMicrotask(() => (fn as () => void)());
            }
          },
        };
        return ws;
      },
    });
    activeCleanups.push(() => webTransport.dispose());

    await expect(webTransport.startPairing()).rejects.toMatchObject({ code: "session_expired" });
    await expect(webTransport.startPairing()).rejects.toMatchObject({ code: "rate_limited" });

    await webTransport.connectWithSession({
      pairKey: "pk",
      sessionToken: "st",
      deviceId: "dev",
      mobileId: "mob",
      pairedAtIso: "2026-12-01T12:00:00.000Z",
    });

    const decrypted = await webTransport.downloadMedia(
      {
        mediaId: "m-enc",
        encryptionKeyBase64: aesKey.toString("base64"),
        encryptionHmacBase64: validMac,
      },
      { maxBytes: 1024 },
    );
    expect(new TextDecoder().decode(decrypted)).toBe("secret-photo");

    await expect(
      webTransport.downloadMedia(
        {
          mediaId: "m-bad-mac",
          encryptionKeyBase64: aesKey.toString("base64"),
          encryptionHmacBase64: "invalid-mac",
        },
        { maxBytes: 1024 },
      ),
    ).rejects.toMatchObject({ code: "gmessages_media_hmac_mismatch" });

    await expect(
      webTransport.downloadMedia({ mediaId: "m-too-big" }, { maxBytes: 16 }),
    ).rejects.toMatchObject({ code: "gmessages_media_payload_too_large" });
  });

  it("treats session_expired requires_reconnect as terminal against late reconnecting drops (Bug 5)", async () => {
    const { port, transport } = createInMemoryPortAndTransport();
    let connectAttempts = 0;

    const stub = createStubGoogleMessagesTransport({
      onConnectSession: async () => {
        connectAttempts += 1;
      },
    });

    const controller = createGoogleMessagesWorkerController(port, {
      createProtocolClient: () => stub,
      baseReconnectDelayMs: 10,
      maxReconnectDelayMs: 20,
      maxReconnectAttempts: 3,
    });
    activeCleanups.push(() => controller.dispose());

    const observedStates: Array<{ state: string; errorCode?: string }> = [];
    const bridge = new GoogleMessagesWorkerBridge({
      transport,
      handlers: {
        onStateChanged: (s) => {
          observedStates.push({ state: s.state, errorCode: s.errorCode });
        },
      },
    });
    activeCleanups.push(() => bridge.dispose());

    await bridge.waitUntilReady();

    const session: GoogleMessagesSessionRecord = {
      pairKey: "pk",
      sessionToken: "st",
      deviceId: "dev",
      mobileId: "mob",
      pairedAtIso: "2026-12-01T12:00:00.000Z",
    };

    await bridge.connectSession(session);
    expect(connectAttempts).toBe(1);

    await stub.emitSessionExpired();
    await vi.waitFor(() => {
      expect(
        observedStates.some(
          (s) => s.state === "requires_reconnect" && s.errorCode === "session_expired",
        ),
      ).toBe(true);
    });

    // Late reconnecting / drop events must NOT resurrect retries or overwrite errorCode.
    await stub.emitConnectionDrop("late_ws_close");
    await stub.emitConnectionDrop("another_late_drop");
    await new Promise((r) => setTimeout(r, 80));

    expect(connectAttempts).toBe(1);
    const reqReconnectEvents = observedStates.filter((s) => s.state === "requires_reconnect");
    expect(reqReconnectEvents).toEqual([{ state: "requires_reconnect", errorCode: "session_expired" }]);
    expect(observedStates.some((s) => s.state === "reconnecting")).toBe(false);

    // Explicit connectSession resets terminalRequiresReconnect cleanly.
    await bridge.connectSession(session);
    expect(connectAttempts).toBe(2);
  });
});
