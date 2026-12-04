import fs from "node:fs";
import path from "node:path";

export interface LegacyChannelMigrationSpec {
  readonly legacyName: string;
  readonly targetId: string;
}

export const DEFAULT_LEGACY_CHANNEL_MIGRATIONS: readonly LegacyChannelMigrationSpec[] = [
  { legacyName: "texting", targetId: "apple-messages" },
  { legacyName: "whatsapp", targetId: "whatsapp" },
];

export interface MigratedChannelEntry {
  targetId: string;
  legacyName: string;
  sourceDir: string;
  targetDir: string;
}

export interface SkippedMigrationEntry {
  targetId: string;
  reason: "already_migrated" | "target_exists" | "no_legacy_source";
  targetDir: string;
}

export interface StorageMigrationResult {
  migrated: MigratedChannelEntry[];
  skipped: SkippedMigrationEntry[];
  cleanedStagingDirs: string[];
}

export const MIGRATED_SENTINEL_FILENAME = ".migrated";

export function resolveLegacyChannelCandidateDirs(baseDir: string, legacyName: string): string[] {
  const resolvedBase = path.resolve(baseDir);
  const candidates = [
    path.join(resolvedBase, "channels", legacyName),
    path.join(path.dirname(resolvedBase), "mnevie-desktop-connector", "channels", legacyName),
    path.join(
      path.dirname(path.dirname(resolvedBase)),
      "Mnevie Connector",
      "mnevie-desktop-connector",
      "channels",
      legacyName,
    ),
  ];

  const unique: string[] = [];
  const seen = new Set<string>();
  for (const candidate of candidates) {
    const normalized = path.normalize(candidate);
    if (!seen.has(normalized)) {
      seen.add(normalized);
      unique.push(normalized);
    }
  }
  return unique;
}

function listRelativeFiles(rootDir: string): Array<{ relPath: string; size: number }> {
  const results: Array<{ relPath: string; size: number }> = [];
  if (!fs.existsSync(rootDir)) {
    return results;
  }

  const walk = (currentDir: string, prefix: string): void => {
    const entries = fs.readdirSync(currentDir, { withFileTypes: true });
    for (const entry of entries) {
      if (entry.isSymbolicLink()) {
        continue;
      }
      const fullPath = path.join(currentDir, entry.name);
      const relPath = prefix ? path.posix.join(prefix, entry.name) : entry.name;
      if (entry.isDirectory()) {
        walk(fullPath, relPath);
      } else if (entry.isFile()) {
        const stat = fs.statSync(fullPath);
        results.push({ relPath, size: stat.size });
      }
    }
  };

  walk(rootDir, "");
  return results;
}

function isNonEmptyLegacySource(dir: string): boolean {
  if (!fs.existsSync(dir)) {
    return false;
  }
  try {
    if (!fs.statSync(dir).isDirectory()) {
      return false;
    }
  } catch {
    return false;
  }

  const dbPath = path.join(dir, "connector.db");
  if (fs.existsSync(dbPath)) {
    return true;
  }
  return listRelativeFiles(dir).length > 0;
}

function hasValidTargetState(targetDir: string): boolean {
  if (!fs.existsSync(targetDir)) {
    return false;
  }
  if (fs.existsSync(path.join(targetDir, MIGRATED_SENTINEL_FILENAME))) {
    return true;
  }
  if (fs.existsSync(path.join(targetDir, "connector.db"))) {
    return true;
  }
  return listRelativeFiles(targetDir).length > 0;
}

function cleanupStaleStagingDirs(incomingRoot: string, targetId: string): string[] {
  const removed: string[] = [];
  if (!fs.existsSync(incomingRoot)) {
    return removed;
  }
  const prefix = `.migrating-${targetId}-`;
  const entries = fs.readdirSync(incomingRoot, { withFileTypes: true });
  for (const entry of entries) {
    if (entry.name.startsWith(prefix)) {
      const fullPath = path.join(incomingRoot, entry.name);
      fs.rmSync(fullPath, { recursive: true, force: true });
      removed.push(fullPath);
    }
  }
  return removed;
}

function copyDirectoryTree(sourceDir: string, stagingDir: string): void {
  fs.mkdirSync(stagingDir, { recursive: true, mode: 0o700 });
  const entries = fs.readdirSync(sourceDir, { withFileTypes: true });
  for (const entry of entries) {
    if (entry.isSymbolicLink()) {
      continue;
    }
    const srcPath = path.join(sourceDir, entry.name);
    const dstPath = path.join(stagingDir, entry.name);
    if (entry.isDirectory()) {
      copyDirectoryTree(srcPath, dstPath);
    } else if (entry.isFile()) {
      fs.copyFileSync(srcPath, dstPath);
    }
  }
}

function verifyCopiedArtifacts(sourceDir: string, stagingDir: string): void {
  const sourceFiles = listRelativeFiles(sourceDir);
  for (const srcFile of sourceFiles) {
    const stagedPath = path.join(stagingDir, ...srcFile.relPath.split("/"));
    if (!fs.existsSync(stagedPath)) {
      throw new Error(`Migration verification failed: missing copied file ${srcFile.relPath}`);
    }
    const stagedStat = fs.statSync(stagedPath);
    if (!stagedStat.isFile() || stagedStat.size !== srcFile.size) {
      throw new Error(`Migration verification failed: size mismatch for ${srcFile.relPath}`);
    }
  }

  const srcDb = path.join(sourceDir, "connector.db");
  if (fs.existsSync(srcDb)) {
    const stagedDb = path.join(stagingDir, "connector.db");
    if (!fs.existsSync(stagedDb) || fs.statSync(stagedDb).size !== fs.statSync(srcDb).size) {
      throw new Error("Migration verification failed: connector.db integrity check failed");
    }
  }
}

export function migrateLegacyChannelStorage(
  baseDir: string,
  specs: readonly LegacyChannelMigrationSpec[] = DEFAULT_LEGACY_CHANNEL_MIGRATIONS,
  nowMs: () => number = () => Date.now(),
): StorageMigrationResult {
  const resolvedBase = path.resolve(baseDir);
  const incomingRoot = path.join(resolvedBase, "incoming");
  const migrated: MigratedChannelEntry[] = [];
  const skipped: SkippedMigrationEntry[] = [];
  const cleanedStagingDirs: string[] = [];

  for (const spec of specs) {
    cleanedStagingDirs.push(...cleanupStaleStagingDirs(incomingRoot, spec.targetId));

    const targetDir = path.join(incomingRoot, spec.targetId);
    if (fs.existsSync(path.join(targetDir, MIGRATED_SENTINEL_FILENAME))) {
      skipped.push({
        targetId: spec.targetId,
        reason: "already_migrated",
        targetDir,
      });
      continue;
    }

    if (hasValidTargetState(targetDir)) {
      skipped.push({
        targetId: spec.targetId,
        reason: "target_exists",
        targetDir,
      });
      continue;
    }

    const candidates = resolveLegacyChannelCandidateDirs(resolvedBase, spec.legacyName);
    const sourceDir = candidates.find((candidate) => isNonEmptyLegacySource(candidate));
    if (!sourceDir) {
      skipped.push({
        targetId: spec.targetId,
        reason: "no_legacy_source",
        targetDir,
      });
      continue;
    }

    fs.mkdirSync(incomingRoot, { recursive: true, mode: 0o700 });
    const stagingDir = path.join(incomingRoot, `.migrating-${spec.targetId}-${nowMs()}`);
    if (fs.existsSync(stagingDir)) {
      fs.rmSync(stagingDir, { recursive: true, force: true });
    }

    try {
      copyDirectoryTree(sourceDir, stagingDir);
      verifyCopiedArtifacts(sourceDir, stagingDir);

      const sentinel = {
        schemaVersion: 1,
        targetId: spec.targetId,
        legacyName: spec.legacyName,
        migratedFrom: sourceDir,
        migratedAtIso: new Date(nowMs()).toISOString(),
      };
      fs.writeFileSync(
        path.join(stagingDir, MIGRATED_SENTINEL_FILENAME),
        `${JSON.stringify(sentinel, null, 2)}\n`,
        { encoding: "utf8", mode: 0o600 },
      );

      if (fs.existsSync(targetDir)) {
        // Only possible if targetDir was an empty directory tree; remove so rename succeeds cross-platform.
        fs.rmSync(targetDir, { recursive: true, force: true });
      }
      fs.renameSync(stagingDir, targetDir);

      migrated.push({
        targetId: spec.targetId,
        legacyName: spec.legacyName,
        sourceDir,
        targetDir,
      });
    } catch (err) {
      fs.rmSync(stagingDir, { recursive: true, force: true });
      throw err;
    }
  }

  return {
    migrated,
    skipped,
    cleanedStagingDirs,
  };
}
