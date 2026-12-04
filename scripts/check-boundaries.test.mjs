import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { checkBoundaries } from "./check-boundaries.mjs";

function withTempWorkspace(setupFn) {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-mc-boundary-"));
  try {
    setupFn(dir);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test("checkBoundaries passes on clean workspace structure", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "packages/channel-texting/src"), { recursive: true });
    fs.mkdirSync(path.join(dir, "packages/channel-whatsapp/src"), { recursive: true });
    fs.mkdirSync(path.join(dir, "apps/desktop/src"), { recursive: true });
    fs.writeFileSync(path.join(dir, "packages/channel-texting/src/index.ts"), "export const x = 1;\n");
    fs.writeFileSync(path.join(dir, "packages/channel-whatsapp/src/index.ts"), "export const y = 2;\n");
    fs.writeFileSync(
      path.join(dir, "apps/desktop/src/main.ts"),
      'import { x } from "@mnevie/channel-texting";\nimport { y } from "@mnevie/channel-whatsapp";\nconsole.log(x, y);\n',
    );
    const res = checkBoundaries(dir);
    assert.equal(res.sourceFilesChecked, 3);
  });
});

test("checkBoundaries rejects Baileys in packages/channel-texting", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "packages/channel-texting/src"), { recursive: true });
    const pkg = ["@whiskeysockets", "baileys"].join("/");
    fs.writeFileSync(
      path.join(dir, "packages/channel-texting/src/bad.ts"),
      `import makeWASocket from "${pkg}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden WhatsApp\/Baileys dependency/);
  });
});

test("checkBoundaries rejects chat.db in packages/channel-whatsapp", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "packages/channel-whatsapp/src"), { recursive: true });
    fs.writeFileSync(
      path.join(dir, "packages/channel-whatsapp/src/bad.ts"),
      `export const path = "${["chat", "db"].join(".")}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Apple Messages chat\.db reference/);
  });
});

test("checkBoundaries rejects deep relative cross-package imports in apps/desktop", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "apps/desktop/src"), { recursive: true });
    const deep = ["..", "..", "packages", "channel-texting", "src", "index.js"].join("/");
    fs.writeFileSync(
      path.join(dir, "apps/desktop/src/bad.ts"),
      `import { x } from "${deep}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Deep cross-package relative import forbidden/);
  });
});

test("checkBoundaries allows @mnevie/messaging-connector and rejects legacy @mnevie/desktop-connector", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "apps/desktop/src"), { recursive: true });
    fs.writeFileSync(
      path.join(dir, "apps/desktop/src/ok.ts"),
      'import "@mnevie/messaging-connector";\n',
    );
    assert.equal(checkBoundaries(dir).sourceFilesChecked, 1);

    const legacyPkg = ["@mnevie", "desktop-connector"].join("/");
    fs.writeFileSync(
      path.join(dir, "apps/desktop/src/bad.ts"),
      `import "${legacyPkg}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden private @mnevie package/);
  });
});

test("checkBoundaries allows @mnevie/connector-core and rejects forbidden imports inside packages/connector-core", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "packages/connector-core/src"), { recursive: true });
    fs.mkdirSync(path.join(dir, "apps/desktop/src"), { recursive: true });
    fs.writeFileSync(
      path.join(dir, "packages/connector-core/src/index.ts"),
      'import "@mnevie/connector-kit/platform";\nimport "@mnevie/ingestion-protocol";\n',
    );
    fs.writeFileSync(
      path.join(dir, "apps/desktop/src/host.ts"),
      'import "@mnevie/connector-core";\n',
    );
    assert.equal(checkBoundaries(dir).sourceFilesChecked, 2);

    fs.writeFileSync(
      path.join(dir, "packages/connector-core/src/bad-client.ts"),
      'import "@mnevie/ingestion-client";\n',
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden plugin\/client dependency/);
    fs.rmSync(path.join(dir, "packages/connector-core/src/bad-client.ts"));

    fs.writeFileSync(
      path.join(dir, "packages/connector-core/src/bad-channel.ts"),
      'import "@mnevie/channel-whatsapp";\n',
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden plugin\/client dependency/);
    fs.rmSync(path.join(dir, "packages/connector-core/src/bad-channel.ts"));

    fs.writeFileSync(
      path.join(dir, "packages/connector-core/src/bad-relative.ts"),
      'import "../../incoming-whatsapp/src/index.js";\n',
    );
    assert.throws(() => checkBoundaries(dir), /Deep cross-package relative import forbidden/);
  });
});

test("checkBoundaries allows @mnevie/outgoing-mnevie and enforces isolation in packages/outgoing-*", () => {
  withTempWorkspace((dir) => {
    fs.mkdirSync(path.join(dir, "packages/outgoing-mnevie/src"), { recursive: true });
    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/package.json"),
      JSON.stringify({
        name: "@mnevie/outgoing-mnevie",
        dependencies: {
          "@mnevie/connector-core": "workspace:*",
          "@mnevie/connector-kit": "0.1.0",
          "@mnevie/ingestion-client": "0.2.0",
          "@mnevie/ingestion-protocol": "0.2.0",
        },
      }),
    );
    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/index.ts"),
      'import "@mnevie/connector-core";\nimport "@mnevie/ingestion-client";\n',
    );
    assert.equal(checkBoundaries(dir).sourceFilesChecked, 1);

    const incomingPkg = ["@mnevie", "incoming-whatsapp"].join("/");
    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/bad-incoming.ts"),
      `import "${incomingPkg}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden incoming\/cross-outgoing dependency/);
    fs.rmSync(path.join(dir, "packages/outgoing-mnevie/src/bad-incoming.ts"));

    const channelPkg = ["@mnevie", "channel-texting"].join("/");
    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/bad-channel.ts"),
      `import "${channelPkg}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden incoming\/cross-outgoing dependency/);
    fs.rmSync(path.join(dir, "packages/outgoing-mnevie/src/bad-channel.ts"));

    const otherOutgoingPkg = ["@mnevie", "outgoing-muse"].join("/");
    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/bad-outgoing.ts"),
      `import "${otherOutgoingPkg}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Forbidden incoming\/cross-outgoing dependency/);
    fs.rmSync(path.join(dir, "packages/outgoing-mnevie/src/bad-outgoing.ts"));

    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/bad-jid.ts"),
      `export const jid = "15551234567@${["s.whatsapp", "net"].join(".")}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /legacy WhatsApp JID literal/);
    fs.rmSync(path.join(dir, "packages/outgoing-mnevie/src/bad-jid.ts"));

    fs.writeFileSync(
      path.join(dir, "packages/outgoing-mnevie/src/bad-apple.ts"),
      `export const db = "${["chat", "db"].join(".")}";\n`,
    );
    assert.throws(() => checkBoundaries(dir), /Apple Messages chat\.db reference/);
  });
});
