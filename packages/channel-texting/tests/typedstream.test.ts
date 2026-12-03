import { describe, expect, it } from "vitest";
import {
  decodeAttributedBodyText,
  decodeTypedstreamRaw,
} from "../src/index.js";
import { buildTypedstreamBuffer } from "./helpers/synthetic-chat-db.js";

// Captured from Apple NSKeyedArchiver.archivedData(withRootObject: NSAttributedString(string: "Hello keyed 🎉"))
const REAL_APPLE_BPLIST00_HEX =
  "62706c6973743030d4010203040506070a582476657273696f6e592461726368697665725424746f7058246f626a6563747312000186a05f100f4e534b657965644172636869766572d1080954726f6f748001a60b0c13141a2055246e756c6cd30d0e0f101112584e53537472696e675624636c6173735c4e53417474726962757465738002800580036e00480065006c006c006f0020006b00650079006500640020d83cdf89d315160e171819574e532e6b6579735a4e532e6f626a65637473a0a08004d21b1c1d1e5a24636c6173736e616d655824636c61737365735c4e5344696374696f6e617279a21d1f584e534f626a656374d21b1c21225f10124e5341747472696275746564537472696e67a2231f5f10124e5341747472696275746564537472696e6700080011001a00240029003200370049004c00510053005a0060006700700077008400860088008a00a700ae00b600c100c200c300c500ca00d500de00eb00ee00f700fc011101140000000000000201000000000000002400000000000000000000000000000129";

// Captured from Apple NSArchiver.archivedData(withRootObject: NSMutableAttributedString("Hi \u{FFFC} there") with NSAttachment="att1")
const REAL_APPLE_MUTABLE_TYPEDSTREAM_HEX =
  "040b73747265616d747970656481e803840140848484194e534d757461626c6541747472696275746564537472696e67008484124e5341747472696275746564537472696e67008484084e534f626a6563740085928484840f4e534d757461626c65537472696e67018484084e53537472696e67019584012b0c486920efbfbc20746865726586840269490103928484840c4e5344696374696f6e6172790095840169008699020192849a9b01928498980c4e534174746163686d656e7486928498980461747431868699010686";

describe("typedstream & NSKeyedArchiver attributedBody decoder", () => {
  it("decodes short (<0x80) UTF-8 strings and multi-byte emojis", () => {
    const ascii = buildTypedstreamBuffer("Hello Mnevie");
    expect(decodeTypedstreamRaw(ascii)).toBe("Hello Mnevie");
    expect(decodeAttributedBodyText(ascii)).toBe("Hello Mnevie");

    const emoji = buildTypedstreamBuffer("Pick up 🎉❤️!");
    expect(decodeTypedstreamRaw(emoji)).toBe("Pick up 🎉❤️!");
    expect(decodeAttributedBodyText(emoji)).toBe("Pick up 🎉❤️!");
  });

  it("decodes medium (0x81 uint16 LE) and large (0x82 uint32 LE) strings", () => {
    const mediumText = "a".repeat(250);
    const mediumBuf = buildTypedstreamBuffer(mediumText);
    expect(decodeAttributedBodyText(mediumBuf)).toBe(mediumText);

    const largeText = "x".repeat(70_000);
    const largeBuf = buildTypedstreamBuffer(largeText);
    expect(decodeAttributedBodyText(largeBuf)).toBe(largeText);
  });

  it("isolates primary NSMutableAttributedString body without leaking trailing attributes and strips U+FFFC", () => {
    const buf = Buffer.from(REAL_APPLE_MUTABLE_TYPEDSTREAM_HEX, "hex");
    expect(decodeTypedstreamRaw(buf)).toBe("Hi \uFFFC there");
    expect(decodeAttributedBodyText(buf)).toBe("Hi  there");

    const attachmentOnly = buildTypedstreamBuffer("  \uFFFC\uFFFC  ");
    expect(decodeTypedstreamRaw(attachmentOnly)).toBe("  \uFFFC\uFFFC  ");
    expect(decodeAttributedBodyText(attachmentOnly)).toBeNull();

    const empty = buildTypedstreamBuffer("");
    expect(decodeTypedstreamRaw(empty)).toBe("");
    expect(decodeAttributedBodyText(empty)).toBeNull();
  });

  it("decodes 0x84 0x01 0x2a ('*') prefix and UTF-16LE / UTF-16BE BOM payloads", () => {
    const utf16lePayload = Buffer.concat([
      Buffer.from([0xff, 0xfe]),
      Buffer.from("Hi BOM", "utf16le"),
    ]);
    const starBuf = Buffer.concat([
      Buffer.from([0x04, 0x0b]),
      Buffer.from("streamtyped", "ascii"),
      Buffer.from([0x81, 0xe8, 0x03]),
      Buffer.from("NSString", "ascii"),
      Buffer.from([0x01, 0x94, 0x84, 0x01, 0x2a, utf16lePayload.length]),
      utf16lePayload,
      Buffer.from([0x86]),
    ]);
    expect(decodeAttributedBodyText(new Uint8Array(starBuf))).toBe("Hi BOM");

    const utf16beBytes = Buffer.from("BE OK", "utf16le");
    utf16beBytes.swap16();
    const utf16bePayload = Buffer.concat([
      Buffer.from([0xfe, 0xff]),
      utf16beBytes,
    ]);
    const beBuf = Buffer.concat([
      Buffer.from([0x04, 0x0b]),
      Buffer.from("streamtyped", "ascii"),
      Buffer.from([0x81, 0xe8, 0x03]),
      Buffer.from("NSString", "ascii"),
      Buffer.from([0x01, 0x94, 0x84, 0x01, 0x2b, utf16bePayload.length]),
      utf16bePayload,
      Buffer.from([0x86]),
    ]);
    expect(decodeAttributedBodyText(beBuf)).toBe("BE OK");
  });

  it("decodes real Apple NSKeyedArchiver (bplist00) payloads including UTF-16BE emojis", () => {
    const bplist = Buffer.from(REAL_APPLE_BPLIST00_HEX, "hex");
    expect(decodeTypedstreamRaw(bplist)).toBe("Hello keyed 🎉");
    expect(decodeAttributedBodyText(bplist)).toBe("Hello keyed 🎉");
  });

  it("returns null safely on null, empty, truncated, invalid length tags, or corrupt bplist00 buffers", () => {
    expect(decodeTypedstreamRaw(null)).toBeNull();
    expect(decodeTypedstreamRaw(undefined)).toBeNull();
    expect(decodeTypedstreamRaw(Buffer.alloc(0))).toBeNull();
    expect(decodeAttributedBodyText(Buffer.from("not-an-archive"))).toBeNull();

    const valid = buildTypedstreamBuffer("Hello world");
    // Truncated mid-string
    expect(decodeTypedstreamRaw(valid.subarray(0, valid.length - 12))).toBeNull();

    // Corrupt 0x83 length tag (float tag, invalid string length)
    const badTag = Buffer.concat([
      Buffer.from([0x04, 0x0b]),
      Buffer.from("streamtyped", "ascii"),
      Buffer.from("NSString", "ascii"),
      Buffer.from([0x84, 0x01, 0x2b, 0x83, 0x00, 0x00, 0x00, 0x00]),
    ]);
    expect(decodeTypedstreamRaw(badTag)).toBeNull();

    // Oversized length tag past buffer end
    const oobLen = Buffer.concat([
      Buffer.from([0x04, 0x0b]),
      Buffer.from("streamtyped", "ascii"),
      Buffer.from("NSString", "ascii"),
      Buffer.from([0x84, 0x01, 0x2b, 0x7f, 0x41, 0x42]),
    ]);
    expect(decodeTypedstreamRaw(oobLen)).toBeNull();

    // Corrupt bplist00 trailer
    const corruptBplist = Buffer.from(REAL_APPLE_BPLIST00_HEX, "hex");
    corruptBplist[corruptBplist.length - 2] = 0xff;
    corruptBplist[corruptBplist.length - 1] = 0xff;
    expect(decodeTypedstreamRaw(corruptBplist)).toBeNull();
  });
});
