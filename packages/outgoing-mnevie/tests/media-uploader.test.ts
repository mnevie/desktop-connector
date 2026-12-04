import crypto from "node:crypto";
import type { LocalAttachmentHandle, NormalizedIncomingEvent } from "@mnevie/connector-core";
import { IngestionApiClientError } from "@mnevie/ingestion-client";
import type { InstallationPolicyResponse } from "@mnevie/ingestion-protocol";
import { describe, expect, it, vi } from "vitest";
import {
  detectSupportedMimeTypeFromBytes,
  resolveIncomingEventAttachments,
} from "../src/media-uploader.js";

function makePngBytes(label: string): Buffer {
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    Buffer.from(label, "utf8"),
  ]);
}

function makePolicy(overrides?: Partial<InstallationPolicyResponse>): InstallationPolicyResponse {
  return {
    installationId: "inst_media_test",
    provider: "sms",
    captureEnabled: true,
    generation: 1,
    minClientVersion: "0.1.0",
    syncFrom: null,
    lateArrivalThresholdSec: 3600,
    filterMode: "opt_out",
    excludedConversationIds: [],
    attachmentsEnabledConversationIds: [],
    limits: {
      maxEventsPerBatch: 100,
      maxBatchBytes: 512 * 1024,
      maxRequestsPerMinute: 60,
      maxAttachmentBytes: 25 * 1024 * 1024,
    },
    ...overrides,
  };
}

function makeNormalizedImageEvent(params: {
  sourceEventId: string;
  convId: string;
  occurredAt?: string;
  mimeType?: string;
  sizeBytes?: number;
  fileName?: string;
  readBytes: () => Promise<Uint8Array>;
}): NormalizedIncomingEvent {
  const handle: LocalAttachmentHandle = {
    attachmentId: `att-${params.sourceEventId}`,
    ...(params.fileName ? { fileName: params.fileName } : {}),
    ...(params.mimeType ? { mimeType: params.mimeType } : {}),
    ...(params.sizeBytes !== undefined ? { sizeBytes: params.sizeBytes } : {}),
    readBytes: params.readBytes,
  };

  return {
    sourceId: "test-source",
    receivedAtIso: "2026-12-01T12:00:00.000Z",
    event: {
      sourceEventId: params.sourceEventId,
      kind: "message.created",
      occurredAt: params.occurredAt ?? "2026-12-01T12:00:00.000Z",
      mode: "live",
      conversation: {
        externalId: params.convId,
        type: "direct",
      },
      direction: "inbound",
      sender: {
        externalId: "+15550000100",
        identifiers: [{ type: "phone_e164", value: "+15550000100" }],
      },
      message: {
        transport: "sms",
        contentType: "image",
        attachments: [
          {
            kind: "image",
            uploaded: false,
            ...(params.mimeType ? { mimeType: params.mimeType } : {}),
            ...(params.fileName ? { fileName: params.fileName } : {}),
            ...(params.sizeBytes !== undefined ? { sizeBytes: params.sizeBytes } : {}),
          },
        ],
      },
    },
    attachments: [handle],
  };
}

describe("Mnevie Media Uploader (D15)", () => {
  it("never calls readBytes() or createMediaUpload() for unopted, excluded, disabled, or signed-out chats", async () => {
    const readBytesSpy = vi.fn(async () => makePngBytes("should-not-read"));
    const createMediaUploadSpy = vi.fn();

    const policy = makePolicy({
      excludedConversationIds: ["chat-excluded"],
      attachmentsEnabledConversationIds: ["chat-opted"],
      syncFrom: "2026-12-01T10:00:00.000Z",
    });

    const items: NormalizedIncomingEvent[] = [
      makeNormalizedImageEvent({
        sourceEventId: "evt-nonopt",
        convId: "chat-nonopt",
        mimeType: "image/png",
        sizeBytes: 16,
        readBytes: readBytesSpy,
      }),
      makeNormalizedImageEvent({
        sourceEventId: "evt-excl",
        convId: "chat-excluded",
        mimeType: "image/png",
        sizeBytes: 16,
        readBytes: readBytesSpy,
      }),
      makeNormalizedImageEvent({
        sourceEventId: "evt-before-sync",
        convId: "chat-opted",
        occurredAt: "2026-12-01T09:00:00.000Z",
        mimeType: "image/png",
        sizeBytes: 16,
        readBytes: readBytesSpy,
      }),
    ];

    const res = await resolveIncomingEventAttachments(items, {
      getCachedPolicy: () => policy,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: { createMediaUpload: createMediaUploadSpy },
      handleApiError: async () => ({ handled: false }),
    });

    expect(readBytesSpy).not.toHaveBeenCalled();
    expect(createMediaUploadSpy).not.toHaveBeenCalled();
    expect(res.aborted).toBe(false);
    expect(res.events).toHaveLength(3);
    for (const evt of res.events) {
      if (evt.kind === "message.created") {
        expect(evt.message.attachments?.[0]?.uploaded).toBe(false);
      }
    }

    // Signed out / uploads disallowed also skips readBytes().
    const signedOutRes = await resolveIncomingEventAttachments(
      [
        makeNormalizedImageEvent({
          sourceEventId: "evt-signedout",
          convId: "chat-opted",
          mimeType: "image/png",
          sizeBytes: 16,
          readBytes: readBytesSpy,
        }),
      ],
      {
        getCachedPolicy: () => policy,
        shouldAllowUploads: () => false,
        isRuntimeHalted: () => false,
        client: { createMediaUpload: createMediaUploadSpy },
        handleApiError: async () => ({ handled: false }),
      },
    );
    expect(readBytesSpy).not.toHaveBeenCalled();
    expect(signedOutRes.events[0]?.kind === "message.created" && signedOutRes.events[0].message.attachments?.[0]?.uploaded).toBe(false);
  });

  it("enforces size-before-MIME before readBytes() and degrades unsupported/failing reads cleanly", async () => {
    const readBytesSpy = vi.fn(async () => makePngBytes("nope"));
    const errors: string[] = [];
    const policy = makePolicy({
      attachmentsEnabledConversationIds: ["chat-opted"],
      limits: {
        maxEventsPerBatch: 100,
        maxBatchBytes: 512 * 1024,
        maxRequestsPerMinute: 60,
        maxAttachmentBytes: 1024,
      },
    });

    const oversizedUnsupported = makeNormalizedImageEvent({
      sourceEventId: "evt-oversized-vid",
      convId: "chat-opted",
      mimeType: "video/mp4",
      sizeBytes: 5000,
      readBytes: readBytesSpy,
    });

    const unsupportedMime = makeNormalizedImageEvent({
      sourceEventId: "evt-unsupported-mime",
      convId: "chat-opted",
      mimeType: "video/mp4",
      sizeBytes: 500,
      readBytes: readBytesSpy,
    });

    const failingRead = makeNormalizedImageEvent({
      sourceEventId: "evt-failing-read",
      convId: "chat-opted",
      mimeType: "image/png",
      sizeBytes: 100,
      readBytes: async () => {
        throw new Error("worker_stopped");
      },
    });

    const res = await resolveIncomingEventAttachments(
      [oversizedUnsupported, unsupportedMime, failingRead],
      {
        getCachedPolicy: () => policy,
        shouldAllowUploads: () => true,
        isRuntimeHalted: () => false,
        client: { createMediaUpload: vi.fn() },
        handleApiError: async () => ({ handled: false }),
        onAttachmentError: (code) => errors.push(code),
      },
    );

    expect(readBytesSpy).not.toHaveBeenCalled();
    expect(errors[0]).toBe("payload_too_large");
    expect(errors[1]).toBe("unsupported_mime_type");
    expect(errors).toHaveLength(3);
    expect(res.aborted).toBe(false);
    expect(res.events).toHaveLength(3);
  });

  it("uploads opted-in media via GCS signed PUT without Authorization header and retries once on 401", async () => {
    const pngBytes = makePngBytes("retry-image");
    const expectedSha = crypto.createHash("sha256").update(pngBytes).digest("hex");
    const policy = makePolicy({
      attachmentsEnabledConversationIds: ["chat-opted"],
    });

    const putHeaders: Array<Record<string, string>> = [];
    let attempt = 0;

    const item = makeNormalizedImageEvent({
      sourceEventId: "evt-retry-1",
      convId: "chat-opted",
      mimeType: "image/heif; charset=utf-8",
      sizeBytes: pngBytes.byteLength,
      readBytes: async () => new Uint8Array(pngBytes),
    });

    const res = await resolveIncomingEventAttachments([item], {
      getCachedPolicy: () => policy,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: {
        createMediaUpload: async () => {
          attempt += 1;
          if (attempt === 1) {
            throw new IngestionApiClientError({
              status: 401,
              code: "unauthenticated",
              message: "Token expired",
            });
          }
          return {
            mediaRef: "med_out_1",
            uploadUrl: "https://storage.googleapis.test/upload/med_out_1",
            expiresAt: new Date(Date.now() + 60_000).toISOString(),
            headers: {
              "Content-Type": "image/heic",
              "x-goog-content-length-range": `0,${pngBytes.byteLength}`,
            },
            maxBytes: 25 * 1024 * 1024,
          };
        },
      },
      handleApiError: async () => ({ handled: true, action: "retry_once" }),
      fetchImpl: async (_url, init) => {
        const hdrs: Record<string, string> = {};
        new Headers(init?.headers).forEach((v, k) => {
          hdrs[k.toLowerCase()] = v;
        });
        putHeaders.push(hdrs);
        return new Response("", { status: 200 });
      },
    });

    expect(attempt).toBe(2);
    expect(res.aborted).toBe(false);
    expect(putHeaders).toHaveLength(1);
    expect(putHeaders[0]!["authorization"]).toBeUndefined();
    expect(putHeaders[0]!["x-goog-content-length-range"]).toBe(`0,${pngBytes.byteLength}`);

    const uploadedEvt = res.events[0]!;
    expect(uploadedEvt.kind).toBe("message.created");
    if (uploadedEvt.kind === "message.created") {
      expect(uploadedEvt.message.attachments?.[0]).toEqual({
        kind: "image",
        uploaded: true,
        mediaRef: "med_out_1",
        mimeType: "image/heic",
        fileName: "image-evt-retry-1.heic",
        sizeBytes: pngBytes.byteLength,
        sha256: expectedSha,
      });
    }
  });

  it("detects supported MIME types from magic bytes cleanly", () => {
    expect(detectSupportedMimeTypeFromBytes(makePngBytes("a"))).toBe("image/png");
    expect(detectSupportedMimeTypeFromBytes(Buffer.from("%PDF-1.7\n", "utf8"))).toBe("application/pdf");
    expect(
      detectSupportedMimeTypeFromBytes(Buffer.from([0xff, 0xd8, 0xff, 0xe0])),
    ).toBe("image/jpeg");
    expect(
      detectSupportedMimeTypeFromBytes(
        Buffer.from("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nEND:VCALENDAR\r\n", "utf8"),
      ),
    ).toBe("text/calendar");
  });

  it("never calls readBytes() when captureEnabled === false", async () => {
    const readBytesSpy = vi.fn(async () => makePngBytes("disabled-capture"));
    const createMediaUploadSpy = vi.fn();
    const policy = makePolicy({
      captureEnabled: false,
      attachmentsEnabledConversationIds: ["chat-opted"],
    });

    const item = makeNormalizedImageEvent({
      sourceEventId: "evt-cap-disabled",
      convId: "chat-opted",
      mimeType: "image/png",
      sizeBytes: 16,
      readBytes: readBytesSpy,
    });

    const res = await resolveIncomingEventAttachments([item], {
      getCachedPolicy: () => policy,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: { createMediaUpload: createMediaUploadSpy },
      handleApiError: async () => ({ handled: false }),
    });

    expect(readBytesSpy).not.toHaveBeenCalled();
    expect(createMediaUploadSpy).not.toHaveBeenCalled();
    expect(res.aborted).toBe(false);
    expect(
      res.events[0]?.kind === "message.created" && res.events[0].message.attachments?.[0]?.uploaded,
    ).toBe(false);
  });

  it("falls back per-attachment when readBytes() throws or returns invalid bytes while uploading valid siblings", async () => {
    const pngBytes = makePngBytes("sibling-ok");
    const policy = makePolicy({
      attachmentsEnabledConversationIds: ["chat-opted"],
      limits: {
        maxEventsPerBatch: 100,
        maxBatchBytes: 512 * 1024,
        maxRequestsPerMinute: 60,
        maxAttachmentBytes: 64,
      },
    });
    const errors: string[] = [];

    const item: NormalizedIncomingEvent = {
      sourceId: "test-source",
      receivedAtIso: "2026-12-01T12:00:00.000Z",
      event: {
        sourceEventId: "evt-multi-att",
        kind: "message.created",
        occurredAt: "2026-12-01T12:00:00.000Z",
        mode: "live",
        conversation: { externalId: "chat-opted", type: "direct" },
        direction: "inbound",
        sender: {
          externalId: "+15550000100",
          identifiers: [{ type: "phone_e164", value: "+15550000100" }],
        },
        message: {
          transport: "sms",
          contentType: "image",
          attachments: [
            { kind: "image", uploaded: false, mimeType: "image/png", sizeBytes: 16 },
            { kind: "image", uploaded: false },
            { kind: "image", uploaded: false },
            { kind: "image", uploaded: false, mimeType: "image/png", sizeBytes: pngBytes.byteLength },
          ],
        },
      },
      attachments: [
        {
          attachmentId: "att-throw",
          mimeType: "image/png",
          sizeBytes: 16,
          readBytes: async () => {
            throw new Error("disk_read_failed");
          },
        },
        {
          attachmentId: "att-empty",
          readBytes: async () => new Uint8Array(0),
        },
        {
          attachmentId: "att-oversized-actual",
          readBytes: async () => new Uint8Array(128),
        },
        {
          attachmentId: "att-ok",
          mimeType: "image/png",
          sizeBytes: pngBytes.byteLength,
          readBytes: async () => new Uint8Array(pngBytes),
        },
      ],
    };

    const res = await resolveIncomingEventAttachments([item], {
      getCachedPolicy: () => policy,
      shouldAllowUploads: () => true,
      isRuntimeHalted: () => false,
      client: {
        createMediaUpload: async () => ({
          mediaRef: "med_sibling_ok",
          uploadUrl: "https://storage.googleapis.test/upload/med_sibling_ok",
          expiresAt: new Date(Date.now() + 60_000).toISOString(),
          headers: { "Content-Type": "image/png" },
          maxBytes: 64,
        }),
      },
      handleApiError: async () => ({ handled: false }),
      onAttachmentError: (code) => errors.push(code),
      fetchImpl: async () => new Response("", { status: 200 }),
    });

    expect(res.aborted).toBe(false);
    expect(errors).toEqual(["error", "empty_file", "payload_too_large"]);
    const evt = res.events[0]!;
    expect(evt.kind).toBe("message.created");
    if (evt.kind === "message.created") {
      expect(evt.message.attachments).toHaveLength(4);
      expect(evt.message.attachments?.[0]?.uploaded).toBe(false);
      expect(evt.message.attachments?.[1]?.uploaded).toBe(false);
      expect(evt.message.attachments?.[2]?.uploaded).toBe(false);
      expect(evt.message.attachments?.[3]).toMatchObject({
        uploaded: true,
        mediaRef: "med_sibling_ok",
      });
    }
  });
});
