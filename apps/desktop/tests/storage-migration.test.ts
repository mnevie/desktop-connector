import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  MIGRATED_SENTINEL_FILENAME,
  migrateLegacyChannelStorage,
  resolveLegacyChannelCandidateDirs,
} from "../src/runtime/storage-migration.js";

describe("storage-migration", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    while (tempDirs.length > 0) {
      fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
    }
  });

  function makeTempDir(prefix = "mnevie-mig-"): string {
    const dir = fs.mkdtempSync(path.join(tmpdir(), prefix));
    tempDirs.push(dir);
    return dir;
  }

  it("resolves candidate legacy roots in expected precedence order", () => {
    const root = makeTempDir();
    const baseDir = path.join(root, "Messaging Connector", "messaging-connector");
    const candidates = resolveLegacyChannelCandidateDirs(baseDir, "texting");

    expect(candidates).toEqual([
      path.join(root, "Messaging Connector", "messaging-connector", "channels", "texting"),
      path.join(root, "Messaging Connector", "mnevie-desktop-connector", "channels", "texting"),
      path.join(root, "Mnevie Connector", "mnevie-desktop-connector", "channels", "texting"),
    ]);
  });

  it("migrates legacy baseDir/channels/{texting,whatsapp} into incoming/{apple-messages,whatsapp} non-destructively", () => {
    const baseDir = makeTempDir();
    const legacyTexting = path.join(baseDir, "channels", "texting");
    const legacyWa = path.join(baseDir, "channels", "whatsapp");
    fs.mkdirSync(path.join(legacyTexting, "secrets"), { recursive: true });
    fs.mkdirSync(path.join(legacyWa, "secrets"), { recursive: true });
    fs.writeFileSync(path.join(legacyTexting, "connector.db"), "sqlite-texting-bytes");
    fs.writeFileSync(path.join(legacyTexting, "secrets", "k1.bin"), "secret-1");
    fs.writeFileSync(path.join(legacyWa, "connector.db"), "sqlite-wa-bytes");

    const res = migrateLegacyChannelStorage(baseDir);
    expect(res.migrated.map((m) => m.targetId)).toEqual(["apple-messages", "whatsapp"]);

    const targetApple = path.join(baseDir, "incoming", "apple-messages");
    const targetWa = path.join(baseDir, "incoming", "whatsapp");
    expect(fs.readFileSync(path.join(targetApple, "connector.db"), "utf8")).toBe(
      "sqlite-texting-bytes",
    );
    expect(fs.readFileSync(path.join(targetApple, "secrets", "k1.bin"), "utf8")).toBe(
      "secret-1",
    );
    expect(fs.existsSync(path.join(targetApple, MIGRATED_SENTINEL_FILENAME))).toBe(true);

    expect(fs.readFileSync(path.join(targetWa, "connector.db"), "utf8")).toBe(
      "sqlite-wa-bytes",
    );
    expect(fs.existsSync(path.join(targetWa, MIGRATED_SENTINEL_FILENAME))).toBe(true);

    // Legacy directories remain intact/non-destructive.
    expect(fs.existsSync(path.join(legacyTexting, "connector.db"))).toBe(true);
    expect(fs.existsSync(path.join(legacyWa, "connector.db"))).toBe(true);

    // Second run is idempotent.
    const second = migrateLegacyChannelStorage(baseDir);
    expect(second.migrated).toHaveLength(0);
    expect(second.skipped.map((s) => s.reason)).toEqual([
      "already_migrated",
      "already_migrated",
    ]);
  });

  it("probes sibling Mnevie Connector/mnevie-desktop-connector/channels when productName changed userData parent", () => {
    const appSupportRoot = makeTempDir();
    const baseDir = path.join(appSupportRoot, "Messaging Connector", "messaging-connector");
    fs.mkdirSync(baseDir, { recursive: true });

    const legacyParentChannel = path.join(
      appSupportRoot,
      "Mnevie Connector",
      "mnevie-desktop-connector",
      "channels",
      "whatsapp",
    );
    fs.mkdirSync(legacyParentChannel, { recursive: true });
    fs.writeFileSync(path.join(legacyParentChannel, "connector.db"), "legacy-wa-from-old-app");

    const res = migrateLegacyChannelStorage(baseDir);
    expect(res.migrated).toHaveLength(1);
    expect(res.migrated[0]!.targetId).toBe("whatsapp");
    expect(res.migrated[0]!.sourceDir).toBe(legacyParentChannel);
    expect(
      fs.readFileSync(path.join(baseDir, "incoming", "whatsapp", "connector.db"), "utf8"),
    ).toBe("legacy-wa-from-old-app");
  });

  it("cleans stale .migrating-* remnants and never overwrites an existing valid target directory", () => {
    const baseDir = makeTempDir();
    const incomingRoot = path.join(baseDir, "incoming");
    const staleDir = path.join(incomingRoot, ".migrating-whatsapp-12345");
    fs.mkdirSync(staleDir, { recursive: true });
    fs.writeFileSync(path.join(staleDir, "partial.tmp"), "stale");

    // Existing valid target DB
    const existingTarget = path.join(incomingRoot, "whatsapp");
    fs.mkdirSync(existingTarget, { recursive: true });
    fs.writeFileSync(path.join(existingTarget, "connector.db"), "current-live-db");

    // Legacy source has older DB
    const legacyWa = path.join(baseDir, "channels", "whatsapp");
    fs.mkdirSync(legacyWa, { recursive: true });
    fs.writeFileSync(path.join(legacyWa, "connector.db"), "old-legacy-db");

    const res = migrateLegacyChannelStorage(baseDir);
    expect(res.cleanedStagingDirs).toEqual([staleDir]);
    expect(fs.existsSync(staleDir)).toBe(false);
    expect(res.migrated).toHaveLength(0);
    expect(res.skipped.find((s) => s.targetId === "whatsapp")?.reason).toBe("target_exists");
    expect(fs.readFileSync(path.join(existingTarget, "connector.db"), "utf8")).toBe(
      "current-live-db",
    );
  });

  it("migrates secrets-only legacy sources over empty target subdirs and preserves non-empty secrets-only targets", () => {
    const appSupportRoot = makeTempDir();
    const baseDir = path.join(appSupportRoot, "Messaging Connector", "messaging-connector");

    // Target apple-messages has only empty subdirs (no files yet)
    const emptyAppleTarget = path.join(baseDir, "incoming", "apple-messages");
    fs.mkdirSync(path.join(emptyAppleTarget, "secrets"), { recursive: true });
    fs.mkdirSync(path.join(emptyAppleTarget, "logs"), { recursive: true });

    const legacyTexting = path.join(
      appSupportRoot,
      "Mnevie Connector",
      "mnevie-desktop-connector",
      "channels",
      "texting",
    );
    fs.mkdirSync(path.join(legacyTexting, "secrets"), { recursive: true });
    fs.writeFileSync(path.join(legacyTexting, "secrets", "k1.bin"), "secret-only");

    // Target whatsapp has a non-empty secrets file without connector.db or .migrated
    const existingWaTarget = path.join(baseDir, "incoming", "whatsapp");
    fs.mkdirSync(path.join(existingWaTarget, "secrets"), { recursive: true });
    fs.writeFileSync(path.join(existingWaTarget, "secrets", "existing.bin"), "keep-me");
    const legacyWa = path.join(baseDir, "channels", "whatsapp");
    fs.mkdirSync(legacyWa, { recursive: true });
    fs.writeFileSync(path.join(legacyWa, "connector.db"), "legacy-wa-db");

    const res = migrateLegacyChannelStorage(baseDir);
    expect(res.migrated.map((m) => m.targetId)).toEqual(["apple-messages"]);
    expect(res.skipped.find((s) => s.targetId === "whatsapp")?.reason).toBe("target_exists");
    expect(
      fs.readFileSync(path.join(emptyAppleTarget, "secrets", "k1.bin"), "utf8"),
    ).toBe("secret-only");
    expect(fs.existsSync(path.join(emptyAppleTarget, MIGRATED_SENTINEL_FILENAME))).toBe(true);
    expect(
      fs.readFileSync(path.join(existingWaTarget, "secrets", "existing.bin"), "utf8"),
    ).toBe("keep-me");
  });
});
