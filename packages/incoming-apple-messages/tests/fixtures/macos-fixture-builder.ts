import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import { unixMsToCocoaNanoseconds } from "../../src/reader/chat-db-reader.js";
import {
  buildTypedstreamBuffer,
  createSyntheticChatDb,
  type SyntheticMacOsSchemaVariant,
} from "../helpers/synthetic-chat-db.js";

// Captured from Apple NSKeyedArchiver.archivedData(withRootObject: NSAttributedString(string: "Hello keyed 🎉"))
const SAMPLE_APPLE_BPLIST00_BUF = Buffer.from(
  "62706c6973743030d4010203040506070a582476657273696f6e592461726368697665725424746f7058246f626a6563747312000186a05f100f4e534b657965644172636869766572d1080954726f6f748001a60b0c13141a2055246e756c6cd30d0e0f101112584e53537472696e675624636c6173735c4e53417474726962757465738002800580036e00480065006c006c006f0020006b00650079006500640020d83cdf89d315160e171819574e532e6b6579735a4e532e6f626a65637473a0a08004d21b1c1d1e5a24636c6173736e616d655824636c61737365735c4e5344696374696f6e617279a21d1f584e534f626a656374d21b1c21225f10124e5341747472696275746564537472696e67a2231f5f10124e5341747472696275746564537472696e6700080011001a00240029003200370049004c00510053005a0060006700700077008400860088008a00a700ae00b600c100c200c300c500ca00d500de00eb00ee00f700fc011101140000000000000201000000000000002400000000000000000000000000000129",
  "hex",
);

export const FIXTURE_BASE_UNIX_MS = Date.UTC(2026, 11, 1, 12, 0, 0);

export interface MacOsFixtureSpec {
  variant: SyntheticMacOsSchemaVariant;
  fileName: string;
  osLabel: string;
  expectedSchemaFamily: "sonoma_14" | "sequoia_15_plus" | "tahoe_26";
  expectedClientVersion: number;
  supportsCustomEmojiTapback: boolean;
  supportsRcs: boolean;
}

export const MACOS_FIXTURE_SPECS: readonly MacOsFixtureSpec[] = [
  {
    variant: "sonoma_14",
    fileName: "sonoma-14.db",
    osLabel: "macOS 14 Sonoma",
    expectedSchemaFamily: "sonoma_14",
    expectedClientVersion: 17_003,
    supportsCustomEmojiTapback: false,
    supportsRcs: false,
  },
  {
    variant: "sequoia_15",
    fileName: "sequoia-15.db",
    osLabel: "macOS 15 Sequoia",
    expectedSchemaFamily: "sequoia_15_plus",
    expectedClientVersion: 18_001,
    supportsCustomEmojiTapback: true,
    supportsRcs: true,
  },
  {
    variant: "tahoe_26",
    fileName: "tahoe-26.db",
    osLabel: "macOS 26 Tahoe",
    expectedSchemaFamily: "tahoe_26",
    expectedClientVersion: 19_500,
    supportsCustomEmojiTapback: true,
    supportsRcs: true,
  },
];

export function populateMacOsChatDbFixture(
  dbPath: string,
  variant: SyntheticMacOsSchemaVariant,
): void {
  if (fs.existsSync(dbPath)) {
    fs.rmSync(dbPath, { force: true });
  }
  const db = createSyntheticChatDb(dbPath, variant, { walMode: false });

  try {
    const tag = variant === "sonoma_14" ? "14" : variant === "sequoia_15" ? "15" : "26";
    const supportsCustomEmoji = variant === "sequoia_15" || variant === "tahoe_26";
    const supportsRcs = variant === "sequoia_15" || variant === "tahoe_26";

    // Handles: synthetic +1555... / +1000... phones and @example.com emails ONLY
    const insertHandle = db.prepare(
      "INSERT INTO handle (id, country, service, uncanonicalized_id) VALUES (?, ?, ?, ?)",
    );
    insertHandle.run(`+15550${tag}0001`, "us", "iMessage", `+15550${tag}0001`);
    insertHandle.run(`+15550${tag}0002`, "us", "SMS", `+15550${tag}0002`);
    insertHandle.run(`alex.v${tag}@example.com`, null, "iMessage", `alex.v${tag}@example.com`);
    insertHandle.run(`+10005550${tag}3`, "us", supportsRcs ? "RCS" : "SMS", `+10005550${tag}3`);

    // Chats: direct iMessage, direct SMS, named group, unnamed group, and RCS (15/26)
    const insertChat = db.prepare(
      "INSERT INTO chat (guid, style, chat_identifier, service_name, display_name, group_id, last_addressed_handle, account_login) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    );
    insertChat.run(
      `iMessage;-;+15550${tag}0001`,
      45,
      `+15550${tag}0001`,
      "iMessage",
      null,
      null,
      `+155500010${tag}`,
      `e:pat.v${tag}@example.com`,
    );
    insertChat.run(
      `SMS;-;+15550${tag}0002`,
      45,
      `+15550${tag}0002`,
      "SMS",
      null,
      null,
      `+155500010${tag}`,
      `p:+155500010${tag}`,
    );
    insertChat.run(
      `iMessage;+;chat${tag}001`,
      43,
      `chat${tag}001`,
      "iMessage",
      `Fixture Group ${tag}`,
      `grp-${tag}-1`,
      `+155500010${tag}`,
      `e:pat.v${tag}@example.com`,
    );
    insertChat.run(
      `iMessage;+;chat${tag}002`,
      43,
      `chat${tag}002`,
      "iMessage",
      null,
      `grp-${tag}-2`,
      `+155500010${tag}`,
      `e:pat.v${tag}@example.com`,
    );
    if (supportsRcs) {
      insertChat.run(
        `RCS;-;+10005550${tag}3`,
        45,
        `+10005550${tag}3`,
        "RCS",
        null,
        null,
        `+155500010${tag}`,
        `p:+155500010${tag}`,
      );
    }

    const insertChatHandle = db.prepare(
      "INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (?, ?)",
    );
    insertChatHandle.run(1, 1);
    insertChatHandle.run(2, 2);
    insertChatHandle.run(3, 1);
    insertChatHandle.run(3, 3);
    insertChatHandle.run(4, 1);
    insertChatHandle.run(4, 3);
    if (supportsRcs) {
      insertChatHandle.run(5, 4);
    }

    const insertJoin = db.prepare(
      "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (?, ?, ?)",
    );
    const insertAttachment = db.prepare(
      "INSERT INTO attachment (guid, filename, mime_type, uti, transfer_name, total_bytes, is_sticker) VALUES (?, ?, ?, ?, ?, ?, ?)",
    );
    const insertMsgAttachment = db.prepare(
      "INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?, ?)",
    );

    let nextMsgRowId = 0;
    const addMsg = (params: {
      chatId: number;
      guid: string;
      text: string | null;
      attributedBody?: Buffer | null;
      handleId: number;
      service: string;
      offsetSec: number;
      editedOffsetSec?: number;
      retractedOffsetSec?: number;
      isFromMe?: number;
      associatedGuid?: string | null;
      associatedType?: number;
      associatedEmoji?: string | null;
      threadOriginatorGuid?: string | null;
      replyToGuid?: string | null;
      hasAttachments?: number;
    }): number => {
      nextMsgRowId += 1;
      const dateCocoa = unixMsToCocoaNanoseconds(FIXTURE_BASE_UNIX_MS + params.offsetSec * 1000);
      const editedCocoa = params.editedOffsetSec
        ? unixMsToCocoaNanoseconds(FIXTURE_BASE_UNIX_MS + params.editedOffsetSec * 1000)
        : 0;
      const retractedCocoa = params.retractedOffsetSec
        ? unixMsToCocoaNanoseconds(FIXTURE_BASE_UNIX_MS + params.retractedOffsetSec * 1000)
        : 0;

      if (supportsCustomEmoji) {
        db.prepare(
          `INSERT INTO message (
            guid, text, attributedBody, handle_id, service, date, date_edited, date_retracted,
            is_from_me, cache_has_attachments, item_type, associated_message_guid,
            associated_message_type, associated_message_emoji, reply_to_guid, thread_originator_guid
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`,
        ).run(
          params.guid,
          params.text,
          params.attributedBody ?? null,
          params.handleId,
          params.service,
          dateCocoa,
          editedCocoa,
          retractedCocoa,
          params.isFromMe ?? 0,
          params.hasAttachments ?? 0,
          params.associatedGuid ?? null,
          params.associatedType ?? 0,
          params.associatedEmoji ?? null,
          params.replyToGuid ?? null,
          params.threadOriginatorGuid ?? null,
        );
      } else {
        db.prepare(
          `INSERT INTO message (
            guid, text, attributedBody, handle_id, service, date, date_edited, date_retracted,
            is_from_me, cache_has_attachments, item_type, associated_message_guid,
            associated_message_type, thread_originator_guid
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)`,
        ).run(
          params.guid,
          params.text,
          params.attributedBody ?? null,
          params.handleId,
          params.service,
          dateCocoa,
          editedCocoa,
          retractedCocoa,
          params.isFromMe ?? 0,
          params.hasAttachments ?? 0,
          params.associatedGuid ?? null,
          params.associatedType ?? 0,
          params.threadOriginatorGuid ?? null,
        );
      }
      insertJoin.run(params.chatId, nextMsgRowId, dateCocoa);
      return nextMsgRowId;
    };

    // 1. Plain iMessage
    addMsg({
      chatId: 1,
      guid: `FIX-${tag}-IM-PLAIN`,
      text: `Plain iMessage on ${variant}`,
      handleId: 1,
      service: "iMessage",
      offsetSec: 10,
    });

    // 2. typedstream attributedBody (text NULL)
    addMsg({
      chatId: 1,
      guid: `FIX-${tag}-TYPEDSTREAM`,
      text: null,
      attributedBody: buildTypedstreamBuffer(`Typedstream body ${tag} \uFFFC`),
      handleId: 1,
      service: "iMessage",
      offsetSec: 20,
      threadOriginatorGuid: `p:0/FIX-${tag}-IM-PLAIN`,
    });

    // 3. bplist00 NSKeyedArchiver attributedBody (text NULL)
    addMsg({
      chatId: 3,
      guid: `FIX-${tag}-BPLIST`,
      text: null,
      attributedBody: SAMPLE_APPLE_BPLIST00_BUF,
      handleId: 3,
      service: "iMessage",
      offsetSec: 30,
    });

    // 4. SMS plain text
    addMsg({
      chatId: 2,
      guid: `FIX-${tag}-SMS`,
      text: `SMS text on ${variant}`,
      handleId: 2,
      service: "SMS",
      offsetSec: 40,
    });

    // 5. Unnamed group message
    addMsg({
      chatId: 4,
      guid: `FIX-${tag}-UNNAMED-GRP`,
      text: `Unnamed group ping ${tag}`,
      handleId: 3,
      service: "iMessage",
      offsetSec: 50,
      isFromMe: 1,
    });

    // 6. Standard tapbacks 2000..2005 and 3000..3005
    for (let idx = 0; idx < 6; idx += 1) {
      addMsg({
        chatId: 1,
        guid: `FIX-${tag}-TAP-ADD-${2000 + idx}`,
        text: null,
        handleId: 1,
        service: "iMessage",
        offsetSec: 60 + idx,
        associatedGuid: `p:0/FIX-${tag}-IM-PLAIN`,
        associatedType: 2000 + idx,
      });
      addMsg({
        chatId: 1,
        guid: `FIX-${tag}-TAP-REM-${3000 + idx}`,
        text: null,
        handleId: 1,
        service: "iMessage",
        offsetSec: 70 + idx,
        associatedGuid: `p:0/FIX-${tag}-IM-PLAIN`,
        associatedType: 3000 + idx,
      });
    }

    // 7. macOS 15+ custom emoji tapbacks (2006 / 3006)
    if (supportsCustomEmoji) {
      addMsg({
        chatId: 3,
        guid: `FIX-${tag}-TAP-CUSTOM-ADD`,
        text: null,
        handleId: 3,
        service: "iMessage",
        offsetSec: 80,
        associatedGuid: `bp:FIX-${tag}-BPLIST`,
        associatedType: 2006,
        associatedEmoji: "🎉",
      });
      addMsg({
        chatId: 3,
        guid: `FIX-${tag}-TAP-CUSTOM-REM`,
        text: null,
        handleId: 3,
        service: "iMessage",
        offsetSec: 81,
        associatedGuid: `bp:FIX-${tag}-BPLIST`,
        associatedType: 3006,
        associatedEmoji: "🎉",
      });
    }

    // 8. Edited message (D22)
    addMsg({
      chatId: 1,
      guid: `FIX-${tag}-EDITED`,
      text: `Edited content ${tag}`,
      handleId: 1,
      service: "iMessage",
      offsetSec: 90,
      editedOffsetSec: 95,
    });

    // 9. Retracted/unsent message (with date_edited also set to verify retracted precedence per D22)
    addMsg({
      chatId: 1,
      guid: `FIX-${tag}-RETRACTED`,
      text: `Original before unsend ${tag}`,
      handleId: 1,
      service: "iMessage",
      offsetSec: 100,
      editedOffsetSec: 102,
      retractedOffsetSec: 105,
    });

    // 10. Message with attachment
    const attMsgId = addMsg({
      chatId: 1,
      guid: `FIX-${tag}-ATTACHMENT`,
      text: `Photo from ${variant}`,
      handleId: 1,
      service: "iMessage",
      offsetSec: 110,
      hasAttachments: 1,
    });
    const attRes = insertAttachment.run(
      `ATT-FIX-${tag}-1`,
      `~/Library/Messages/Attachments/${tag}/01/ATT-FIX-${tag}-1/photo.heic`,
      "image/heif",
      "public.heif",
      "photo.heic",
      12_345,
      0,
    );
    insertMsgAttachment.run(attMsgId, Number(attRes.lastInsertRowid));

    // 11. RCS message (macOS 15+ & 26)
    if (supportsRcs) {
      addMsg({
        chatId: 5,
        guid: `FIX-${tag}-RCS`,
        text: `RCS message on ${variant}`,
        handleId: 4,
        service: "RCS",
        offsetSec: 120,
        replyToGuid: `p:0/FIX-${tag}-IM-PLAIN`,
      });
    }

    db.pragma("journal_mode = DELETE");
  } finally {
    db.close();
  }
}

export function generateAllMacOsFixtures(fixturesDir: string): string[] {
  fs.mkdirSync(fixturesDir, { recursive: true });
  const generated: string[] = [];
  for (const spec of MACOS_FIXTURE_SPECS) {
    const outPath = path.join(fixturesDir, spec.fileName);
    populateMacOsChatDbFixture(outPath, spec.variant);
    generated.push(outPath);
  }
  return generated;
}

export function assertNoSqliteSidecars(dir: string): void {
  const entries = fs.readdirSync(dir);
  for (const entry of entries) {
    if (entry.endsWith("-wal") || entry.endsWith("-shm") || entry.endsWith("-journal")) {
      throw new Error(`Unexpected SQLite sidecar in ${dir}: ${entry}`);
    }
  }
}

export function openReadOnlyRaw(dbPath: string): InstanceType<typeof Database> {
  return new Database(dbPath, { readonly: true, fileMustExist: true });
}
