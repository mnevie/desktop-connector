import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { getPlatformKind } from "@mnevie/connector-kit/platform";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const distDir = path.join(root, "dist");
const platformKind = getPlatformKind();
const isWindows = platformKind === "windows";

fs.rmSync(distDir, { recursive: true, force: true });

const res = spawnSync("pnpm", ["exec", "tsc", "-p", "tsconfig.build.json"], {
  cwd: root,
  stdio: "inherit",
  shell: isWindows,
});
if (res.error) {
  throw res.error;
}
if (res.status !== 0) {
  process.exit(res.status ?? 1);
}

const swiftHelperSrc = path.join(root, "native", "contacts-helper", "ContactsHelper.swift");
if (platformKind === "macos" && fs.existsSync(swiftHelperSrc)) {
  const distNativeDir = path.join(distDir, "native");
  const outBin = path.join(distNativeDir, "mnevie-contacts-helper");
  fs.mkdirSync(distNativeDir, { recursive: true });
  const swiftRes = spawnSync(
    "swiftc",
    [
      "-O",
      "-framework",
      "Contacts",
      "-framework",
      "Foundation",
      swiftHelperSrc,
      "-o",
      outBin,
    ],
    {
      cwd: root,
      stdio: "inherit",
      shell: false,
    },
  );
  if (swiftRes.error) {
    throw swiftRes.error;
  }
  if (swiftRes.status !== 0) {
    process.exit(swiftRes.status ?? 1);
  }
  fs.chmodSync(outBin, 0o755);
}
