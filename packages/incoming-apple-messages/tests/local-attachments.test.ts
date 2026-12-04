import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { IngestEvent } from "@mnevie/ingestion-protocol";
import {
  LocalAttachmentError,
  buildLocalAttachmentHandlesByEvent,
  createLazyLocalAttachmentHandle,
  detectSupportedMimeTypeFromBytes,
  resolveLocalAttachmentPath,
  validateAttachmentExtensionAndMime,
} from "../src/media/local-attachments.js";
import type { TextingAttachmentDescriptor } from "../src/mapper/texting-to-ingest.js";

const tempDirs: string[] = [];

function makeTempDir(prefix = "mnevie-local-att-"): string {
  const dir = fs.mkdtempSync(path.join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

function makePngBytes(label = "ok"): Buffer {
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    Buffer.from(label, "utf8"),
  ]);
}

function makePdfBytes(label = "ok"): Buffer {
  return Buffer.from(`%PDF-1.7\n%${label}\n`, "utf8");
}

function makeJpegBytes(label = "ok"): Buffer {
  return Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe0]), Buffer.from(label, "utf8")]);
}

function makeWebpBytes(): Buffer {
  return Buffer.from([
    0x52, 0x49, 0x46, 0x46, 0x10, 0x00, 0x00, 0x00,
    0x57, 0x45, 0x42, 0x50, 0x56, 0x50, 0x38, 0x20,
  ]);
}

function makeHeicBytes(brand = "heic"): Buffer {
  return Buffer.concat([
    Buffer.from([0x00, 0x00, 0x00, 0x18]),
    Buffer.from("ftyp", "ascii"),
    Buffer.from(brand, "ascii"),
    Buffer.from("payload", "utf8"),
  ]);
}

function makeIcsBytes(): Buffer {
  return Buffer.from(
    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nSUMMARY:Sync\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
    "utf8",
  );
}

afterEach(() => {
  vi.restoreAllMocks();
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("LocalAttachmentHandle builder & path/extension/MIME validation", () => {
  it("detects supported MIME types from magic bytes and rejects unknown payloads", () => {
    expect(detectSupportedMimeTypeFromBytes(makePngBytes())).toBe("image/png");
    expect(detectSupportedMimeTypeFromBytes(makePdfBytes())).toBe("application/pdf");
    expect(detectSupportedMimeTypeFromBytes(makeJpegBytes())).toBe("image/jpeg");
    expect(detectSupportedMimeTypeFromBytes(makeWebpBytes())).toBe("image/webp");
    expect(detectSupportedMimeTypeFromBytes(makeHeicBytes("heic"))).toBe("image/heic");
    expect(detectSupportedMimeTypeFromBytes(makeHeicBytes("mif1"))).toBe("image/heic");
    expect(detectSupportedMimeTypeFromBytes(makeIcsBytes())).toBe("text/calendar");
    expect(detectSupportedMimeTypeFromBytes(Buffer.from("not-a-media-file"))).toBeUndefined();
  });

  it("enforces path containment, blocks NUL bytes, traversal, and symlink escapes", () => {
    const root = makeTempDir("mnevie-att-root-");
    const outside = makeTempDir("mnevie-att-outside-");
    const sub = path.join(root, "00", "01");
    fs.mkdirSync(sub, { recursive: true });
    const validFile = path.join(sub, "photo.png");
    fs.writeFileSync(validFile, makePngBytes());

    const resolved = resolveLocalAttachmentPath("~/Library/Messages/Attachments/00/01/photo.png", root);
    expect(resolved.realTarget).toBe(fs.realpathSync(validFile));

    expect(() => resolveLocalAttachmentPath(null, root)).toThrow(LocalAttachmentError);
    expect(() => resolveLocalAttachmentPath("00/01/photo.png\0.png", root)).toThrow(
      /invalid NUL byte/i,
    );
    expect(() => resolveLocalAttachmentPath("../../etc/passwd", root)).toThrow(
      /outside attachments root/i,
    );
    expect(() => resolveLocalAttachmentPath("~/Library/Messages/Attachments", root)).toThrow(
      /cannot point to root directory/i,
    );
    expect(() => resolveLocalAttachmentPath("~/Library/Messages/Other/photo.jpg", root)).toThrow(
      /outside attachments root/i,
    );
    expect(() => resolveLocalAttachmentPath(path.join(outside, "secret.png"), root)).toThrow(
      /outside attachments root/i,
    );

    const outsideFile = path.join(outside, "leak.png");
    fs.writeFileSync(outsideFile, makePngBytes("leak"));
    const symlinkPath = path.join(sub, "escape.png");
    try {
      fs.symlinkSync(outsideFile, symlinkPath);
      expect(() => resolveLocalAttachmentPath("00/01/escape.png", root)).toThrow(
        /symlink escapes/i,
      );
    } catch {
      // Symlink creation may require elevated privileges on Windows CI.
    }
  });

  it("validates extensions and MIME types cleanly", () => {
    expect(
      validateAttachmentExtensionAndMime({
        fileName: "photo.heif",
        mimeType: "Image/HEIF; charset=utf-8",
      }),
    ).toBe("image/heic");

    expect(() =>
      validateAttachmentExtensionAndMime({
        fileName: "payload.exe",
        mimeType: "image/png",
      }),
    ).toThrow(LocalAttachmentError);

    expect(() =>
      validateAttachmentExtensionAndMime({
        fileName: "doc.pdf",
        mimeType: "application/x-msdownload",
      }),
    ).toThrow(LocalAttachmentError);
  });

  it("reads local attachment bytes lazily only when readBytes() is invoked and rejects after stop", async () => {
    const root = makeTempDir("mnevie-att-lazy-");
    const sub = path.join(root, "aa");
    fs.mkdirSync(sub, { recursive: true });
    const filePath = path.join(sub, "pic.png");
    const png = makePngBytes("lazy-read");
    fs.writeFileSync(filePath, png);

    let halted = false;
    const descriptor: TextingAttachmentDescriptor = {
      attachmentId: "att-lazy-1",
      conversationExternalId: "iMessage;-;+15550001111",
      targetSourceEventId: "msg-1",
      eventKind: "message.created",
      attachmentIndex: 0,
      kind: "image",
      rawFilename: "~/Library/Messages/Attachments/aa/pic.png",
      mimeType: "image/png",
      fileName: "pic.png",
      sizeBytes: png.byteLength,
      isSticker: false,
    };

    const readSpy = vi.spyOn(fs.promises, "readFile");
    const handle = createLazyLocalAttachmentHandle(descriptor, {
      attachmentsRootDir: root,
      isHalted: () => halted,
    });

    // Construction MUST NOT read disk bytes.
    expect(readSpy).not.toHaveBeenCalled();

    const loaded = await handle.readBytes();
    expect(readSpy).toHaveBeenCalledTimes(1);
    expect(Buffer.from(loaded)).toEqual(png);

    halted = true;
    await expect(handle.readBytes()).rejects.toMatchObject({
      code: "attachment_source_stopped",
    });
  });

  it("aligns LocalAttachmentHandle[] to event.message.attachments by index", async () => {
    const root = makeTempDir("mnevie-att-align-");
    const filePath = path.join(root, "doc.pdf");
    const pdf = makePdfBytes("aligned");
    fs.writeFileSync(filePath, pdf);

    const events: IngestEvent[] = [
      {
        sourceEventId: "msg-align-1",
        kind: "message.created",
        occurredAt: "2026-12-01T12:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "iMessage;-;+15550001111",
          type: "direct",
        },
        direction: "inbound",
        sender: {
          externalId: "+15550001111",
          identifiers: [{ type: "phone_e164", value: "+15550001111" }],
        },
        message: {
          transport: "imessage",
          contentType: "document",
          attachments: [
            {
              kind: "document",
              uploaded: false,
              mimeType: "application/pdf",
              fileName: "doc.pdf",
              sizeBytes: pdf.byteLength,
            },
          ],
        },
      },
    ];

    const descriptors: TextingAttachmentDescriptor[] = [
      {
        attachmentId: "att-align-1",
        conversationExternalId: "iMessage;-;+15550001111",
        targetSourceEventId: "msg-align-1",
        eventKind: "message.created",
        attachmentIndex: 0,
        kind: "document",
        rawFilename: "doc.pdf",
        mimeType: "application/pdf",
        fileName: "doc.pdf",
        sizeBytes: pdf.byteLength,
        isSticker: false,
      },
    ];

    const map = buildLocalAttachmentHandlesByEvent(events, descriptors, {
      attachmentsRootDir: root,
    });
    const handles = map.get(0);
    expect(handles).toHaveLength(1);
    expect(handles![0]!.attachmentId).toBe("att-align-1");
    expect(Buffer.from(await handles![0]!.readBytes())).toEqual(pdf);
  });
});
