const STREAMTYPED_MAGIC = Buffer.from([
  0x04, 0x0b, 0x73, 0x74, 0x72, 0x65, 0x61, 0x6d, 0x74, 0x79, 0x70, 0x65, 0x64,
]); // \x04\x0bstreamtyped
const BPLIST_MAGIC = Buffer.from("bplist00", "ascii");

const NS_STRING_MARKER = Buffer.from("NSString", "ascii");
const NS_MUTABLE_STRING_MARKER = Buffer.from("NSMutableString", "ascii");

// typedstream string payload introducers: 0x84 0x01 0x2b ('+') or 0x84 0x01 0x2a ('*')
const TYPEDSTREAM_STRING_PREFIX_PLUS = Buffer.from([0x84, 0x01, 0x2b]);
const TYPEDSTREAM_STRING_PREFIX_STAR = Buffer.from([0x84, 0x01, 0x2a]);

const MAX_DECODED_BYTES = 16 * 1024 * 1024;
const MAX_BPLIST_OBJECTS = 100_000;
const MAX_BPLIST_DEPTH = 16;

function toBuffer(input: Uint8Array | Buffer | null | undefined): Buffer | null {
  if (!input || input.byteLength === 0) {
    return null;
  }
  return Buffer.isBuffer(input)
    ? input
    : Buffer.from(input.buffer, input.byteOffset, input.byteLength);
}

function decodeTextSlice(slice: Buffer): string {
  if (slice.length === 0) {
    return "";
  }
  if (slice.length >= 2 && slice.length % 2 === 0) {
    const b0 = slice[0];
    const b1 = slice[1];
    if (b0 === 0xff && b1 === 0xfe) {
      return slice.subarray(2).toString("utf16le");
    }
    if (b0 === 0xfe && b1 === 0xff) {
      const swapped = Buffer.from(slice.subarray(2));
      swapped.swap16();
      return swapped.toString("utf16le");
    }
  }
  return slice.toString("utf8");
}

function decodeStreamtyped(buf: Buffer): string | null {
  if (buf.length < STREAMTYPED_MAGIC.length + 4) {
    return null;
  }
  if (!buf.subarray(0, STREAMTYPED_MAGIC.length).equals(STREAMTYPED_MAGIC)) {
    return null;
  }

  const nsStringIdx = buf.indexOf(NS_STRING_MARKER, STREAMTYPED_MAGIC.length);
  const nsMutableStringIdx = buf.indexOf(
    NS_MUTABLE_STRING_MARKER,
    STREAMTYPED_MAGIC.length,
  );

  let searchStart = STREAMTYPED_MAGIC.length;
  if (nsStringIdx !== -1 && nsMutableStringIdx !== -1) {
    searchStart = Math.min(nsStringIdx, nsMutableStringIdx);
  } else if (nsStringIdx !== -1) {
    searchStart = nsStringIdx;
  } else if (nsMutableStringIdx !== -1) {
    searchStart = nsMutableStringIdx;
  }

  const plusIdx = buf.indexOf(TYPEDSTREAM_STRING_PREFIX_PLUS, searchStart);
  const starIdx = buf.indexOf(TYPEDSTREAM_STRING_PREFIX_STAR, searchStart);

  let prefixIdx = -1;
  if (plusIdx !== -1 && starIdx !== -1) {
    prefixIdx = Math.min(plusIdx, starIdx);
  } else {
    prefixIdx = plusIdx !== -1 ? plusIdx : starIdx;
  }

  if (prefixIdx === -1) {
    return null;
  }

  const lenPos = prefixIdx + 3;
  if (lenPos >= buf.length) {
    return null;
  }

  const tag = buf[lenPos];
  if (tag === undefined) {
    return null;
  }

  let byteLength = 0;
  let dataStart = 0;

  if (tag < 0x80) {
    byteLength = tag;
    dataStart = lenPos + 1;
  } else if (tag === 0x81) {
    if (lenPos + 3 > buf.length) {
      return null;
    }
    byteLength = buf.readUInt16LE(lenPos + 1);
    dataStart = lenPos + 3;
  } else if (tag === 0x82) {
    if (lenPos + 5 > buf.length) {
      return null;
    }
    byteLength = buf.readUInt32LE(lenPos + 1);
    dataStart = lenPos + 5;
  } else {
    // Reject 0x80 and 0x83..0xff (non-string length tags / corrupt blobs)
    return null;
  }

  if (
    !Number.isFinite(byteLength) ||
    byteLength < 0 ||
    byteLength > MAX_DECODED_BYTES ||
    dataStart + byteLength > buf.length
  ) {
    return null;
  }

  return decodeTextSlice(buf.subarray(dataStart, dataStart + byteLength));
}

interface BplistUid {
  uid: number;
}

type BplistValue =
  | null
  | boolean
  | number
  | bigint
  | Buffer
  | string
  | BplistUid
  | BplistValue[]
  | { [key: string]: BplistValue };

function isBplistUid(value: BplistValue | undefined): value is BplistUid {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    !Buffer.isBuffer(value) &&
    "uid" in value &&
    typeof (value as { uid: unknown }).uid === "number" &&
    Object.keys(value).length === 1
  );
}

function isPlainRecord(
  value: BplistValue | undefined,
): value is { [key: string]: BplistValue } {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    !Buffer.isBuffer(value) &&
    !isBplistUid(value)
  );
}

function readBigUIntBE(buf: Buffer, offset: number, size: number): number | null {
  if (offset < 0 || offset + size > buf.length) {
    return null;
  }
  let value = 0;
  for (let i = 0; i < size; i += 1) {
    const byte = buf[offset + i];
    if (byte === undefined) {
      return null;
    }
    value = value * 256 + byte;
    if (!Number.isSafeInteger(value)) {
      return null;
    }
  }
  return value;
}

function decodeBplistObjects(buf: Buffer): BplistValue | null {
  if (buf.length < 40 || !buf.subarray(0, BPLIST_MAGIC.length).equals(BPLIST_MAGIC)) {
    return null;
  }

  const trailerOffset = buf.length - 32;
  const offsetIntSize = buf[trailerOffset + 6];
  const objectRefSize = buf[trailerOffset + 7];
  if (
    (offsetIntSize !== 1 &&
      offsetIntSize !== 2 &&
      offsetIntSize !== 4 &&
      offsetIntSize !== 8) ||
    (objectRefSize !== 1 &&
      objectRefSize !== 2 &&
      objectRefSize !== 4 &&
      objectRefSize !== 8)
  ) {
    return null;
  }

  const numObjects = readBigUIntBE(buf, trailerOffset + 8, 8);
  const topObject = readBigUIntBE(buf, trailerOffset + 16, 8);
  const offsetTableOffset = readBigUIntBE(buf, trailerOffset + 24, 8);

  if (
    numObjects === null ||
    topObject === null ||
    offsetTableOffset === null ||
    numObjects <= 0 ||
    numObjects > MAX_BPLIST_OBJECTS ||
    topObject >= numObjects ||
    offsetTableOffset < BPLIST_MAGIC.length ||
    offsetTableOffset + numObjects * offsetIntSize > trailerOffset
  ) {
    return null;
  }

  const offsets: number[] = [];
  for (let i = 0; i < numObjects; i += 1) {
    const off = readBigUIntBE(buf, offsetTableOffset + i * offsetIntSize, offsetIntSize);
    if (off === null || off < BPLIST_MAGIC.length || off >= offsetTableOffset) {
      return null;
    }
    offsets.push(off);
  }

  const readLengthAndStart = (
    offset: number,
    lowNibble: number,
  ): { length: number; dataStart: number } | null => {
    if (lowNibble < 0x0f) {
      return { length: lowNibble, dataStart: offset + 1 };
    }
    if (offset + 2 > offsetTableOffset) {
      return null;
    }
    const intMarker = buf[offset + 1];
    if (intMarker === undefined || (intMarker & 0xf0) !== 0x10) {
      return null;
    }
    const byteCount = 1 << (intMarker & 0x0f);
    if (byteCount > 8 || offset + 2 + byteCount > offsetTableOffset) {
      return null;
    }
    const length = readBigUIntBE(buf, offset + 2, byteCount);
    if (length === null || length < 0 || length > MAX_DECODED_BYTES) {
      return null;
    }
    return { length, dataStart: offset + 2 + byteCount };
  };

  const cache = new Map<number, BplistValue>();
  const active = new Set<number>();

  const parseObject = (objIndex: number, depth: number): BplistValue => {
    if (depth > MAX_BPLIST_DEPTH) {
      throw new Error("bplist depth exceeded");
    }
    const cached = cache.get(objIndex);
    if (cached !== undefined) {
      return cached;
    }
    if (active.has(objIndex)) {
      throw new Error("bplist cycle detected");
    }
    const offset = offsets[objIndex];
    if (offset === undefined || offset >= offsetTableOffset) {
      throw new Error("bplist object offset out of range");
    }

    active.add(objIndex);
    try {
      const marker = buf[offset];
      if (marker === undefined) {
        throw new Error("missing bplist marker");
      }
      const objType = marker >> 4;
      const lowNibble = marker & 0x0f;

      let result: BplistValue;

      if (objType === 0x0) {
        if (lowNibble === 0x0) result = null;
        else if (lowNibble === 0x8) result = false;
        else if (lowNibble === 0x9) result = true;
        else result = null;
      } else if (objType === 0x1) {
        const size = 1 << lowNibble;
        if (size > 8 || offset + 1 + size > offsetTableOffset) {
          throw new Error("bplist int out of bounds");
        }
        const n = readBigUIntBE(buf, offset + 1, size);
        result = n ?? 0;
      } else if (objType === 0x2) {
        const size = 1 << lowNibble;
        if (offset + 1 + size > offsetTableOffset) {
          throw new Error("bplist real out of bounds");
        }
        result =
          size === 4
            ? buf.readFloatBE(offset + 1)
            : size === 8
              ? buf.readDoubleBE(offset + 1)
              : 0;
      } else if (objType === 0x3 && lowNibble === 0x3) {
        if (offset + 9 > offsetTableOffset) {
          throw new Error("bplist date out of bounds");
        }
        result = buf.readDoubleBE(offset + 1);
      } else if (objType === 0x4) {
        const info = readLengthAndStart(offset, lowNibble);
        if (!info || info.dataStart + info.length > offsetTableOffset) {
          throw new Error("bplist data out of bounds");
        }
        result = buf.subarray(info.dataStart, info.dataStart + info.length);
      } else if (objType === 0x5) {
        const info = readLengthAndStart(offset, lowNibble);
        if (!info || info.dataStart + info.length > offsetTableOffset) {
          throw new Error("bplist ascii out of bounds");
        }
        result = buf.subarray(info.dataStart, info.dataStart + info.length).toString("utf8");
      } else if (objType === 0x6) {
        const info = readLengthAndStart(offset, lowNibble);
        const byteLen = info ? info.length * 2 : 0;
        if (!info || byteLen > MAX_DECODED_BYTES || info.dataStart + byteLen > offsetTableOffset) {
          throw new Error("bplist utf16 out of bounds");
        }
        const copy = Buffer.from(buf.subarray(info.dataStart, info.dataStart + byteLen));
        copy.swap16();
        result = copy.toString("utf16le");
      } else if (objType === 0x8) {
        const size = lowNibble + 1;
        if (size > 8 || offset + 1 + size > offsetTableOffset) {
          throw new Error("bplist uid out of bounds");
        }
        const uid = readBigUIntBE(buf, offset + 1, size);
        if (uid === null) {
          throw new Error("bplist uid invalid");
        }
        result = { uid };
      } else if (objType === 0xa) {
        const info = readLengthAndStart(offset, lowNibble);
        if (
          !info ||
          info.dataStart + info.length * objectRefSize > offsetTableOffset
        ) {
          throw new Error("bplist array out of bounds");
        }
        const arr: BplistValue[] = [];
        for (let i = 0; i < info.length; i += 1) {
          const ref = readBigUIntBE(
            buf,
            info.dataStart + i * objectRefSize,
            objectRefSize,
          );
          if (ref === null || ref >= numObjects) {
            throw new Error("bplist array ref out of bounds");
          }
          arr.push(parseObject(ref, depth + 1));
        }
        result = arr;
      } else if (objType === 0xd) {
        const info = readLengthAndStart(offset, lowNibble);
        const totalRefBytes = info ? info.length * 2 * objectRefSize : 0;
        if (!info || info.dataStart + totalRefBytes > offsetTableOffset) {
          throw new Error("bplist dict out of bounds");
        }
        const dict: { [key: string]: BplistValue } = {};
        const keysStart = info.dataStart;
        const valsStart = info.dataStart + info.length * objectRefSize;
        for (let i = 0; i < info.length; i += 1) {
          const keyRef = readBigUIntBE(buf, keysStart + i * objectRefSize, objectRefSize);
          const valRef = readBigUIntBE(buf, valsStart + i * objectRefSize, objectRefSize);
          if (
            keyRef === null ||
            valRef === null ||
            keyRef >= numObjects ||
            valRef >= numObjects
          ) {
            throw new Error("bplist dict ref out of bounds");
          }
          const keyVal = parseObject(keyRef, depth + 1);
          if (typeof keyVal === "string") {
            dict[keyVal] = parseObject(valRef, depth + 1);
          }
        }
        result = dict;
      } else {
        throw new Error(`unsupported bplist object marker 0x${marker.toString(16)}`);
      }

      cache.set(objIndex, result);
      return result;
    } finally {
      active.delete(objIndex);
    }
  };

  try {
    return parseObject(topObject, 0);
  } catch {
    return null;
  }
}

function resolveNsKeyedArchiverString(
  objects: BplistValue[],
  node: BplistValue | undefined,
  depth = 0,
): string | null {
  if (depth > 8 || node === undefined || node === null) {
    return null;
  }
  if (typeof node === "string") {
    return node;
  }
  if (isBplistUid(node)) {
    const target = objects[node.uid];
    return resolveNsKeyedArchiverString(objects, target, depth + 1);
  }
  if (isPlainRecord(node)) {
    const candidate = node["NS.string"] ?? node["NSString"];
    if (candidate !== undefined) {
      return resolveNsKeyedArchiverString(objects, candidate, depth + 1);
    }
  }
  return null;
}

function decodeBplistAttributedString(buf: Buffer): string | null {
  const rootPlist = decodeBplistObjects(buf);
  if (!rootPlist) {
    return null;
  }
  if (typeof rootPlist === "string") {
    return rootPlist;
  }
  if (!isPlainRecord(rootPlist)) {
    return null;
  }

  // Standard NSKeyedArchiver layout: { $archiver, $objects: [...], $top: { root: UID } }
  const objects = rootPlist["$objects"];
  const top = rootPlist["$top"];
  if (Array.isArray(objects) && isPlainRecord(top)) {
    const rootRef = top["root"];
    return resolveNsKeyedArchiverString(objects, rootRef);
  }

  // Fallback for direct plist dictionary containing NSString / NS.string
  const direct = rootPlist["NS.string"] ?? rootPlist["NSString"];
  if (typeof direct === "string") {
    return direct;
  }
  return null;
}

/**
 * Decodes an Apple `NSAttributedString` / `NSMutableAttributedString` binary payload
 * (`typedstream` or `bplist00` `NSKeyedArchiver`) into its raw string (preserving `\uFFFC`).
 * Returns `null` safely on null, empty, truncated, or unrecognized buffers without throwing.
 */
export function decodeTypedstreamRaw(
  input: Uint8Array | Buffer | null | undefined,
): string | null {
  const buf = toBuffer(input);
  if (!buf) {
    return null;
  }

  if (
    buf.length >= STREAMTYPED_MAGIC.length &&
    buf.subarray(0, STREAMTYPED_MAGIC.length).equals(STREAMTYPED_MAGIC)
  ) {
    return decodeStreamtyped(buf);
  }

  if (
    buf.length >= BPLIST_MAGIC.length &&
    buf.subarray(0, BPLIST_MAGIC.length).equals(BPLIST_MAGIC)
  ) {
    return decodeBplistAttributedString(buf);
  }

  return null;
}

/**
 * Decodes an `attributedBody` binary blob, strips Apple attachment object-replacement
 * markers (`\uFFFC`), trims whitespace, and returns `null` when no text remains.
 */
export function decodeAttributedBodyText(
  input: Uint8Array | Buffer | null | undefined,
): string | null {
  const raw = decodeTypedstreamRaw(input);
  if (raw === null) {
    return null;
  }
  const cleaned = raw.replace(/\uFFFC/g, "").trim();
  return cleaned.length > 0 ? cleaned : null;
}
