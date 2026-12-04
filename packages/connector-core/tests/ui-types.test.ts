import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { describe, expect, it } from "vitest";

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
);

describe("@mnevie/connector-core/ui browser-safe type contract", () => {
  it("compiles cleanly under browser tsconfig (types: [], DOM lib) with zero Node-only types", () => {
    const uiTypesPath = path.join(PACKAGE_ROOT, "src", "ui-types.ts");
    const tempDir = fs.mkdtempSync(path.join(tmpdir(), "connector-core-ui-types-"));
    try {
      const consumerPath = path.join(tempDir, "consumer.ts");
      fs.writeFileSync(
        consumerPath,
        [
          `import type {`,
          `  ConnectorDirection,`,
          `  ConnectorStatus,`,
          `  ConnectorCapabilities,`,
          `  ConnectorPluginManifest,`,
          `  UiActionButton,`,
          `  UiFormField,`,
          `  UiBlock,`,
          `  UiSection,`,
          `  OverviewCardSpec,`,
          `  ConnectorUiView,`,
          `  ConnectorSnapshot,`,
          `  ConnectorActionResult,`,
          `  ChatFilterItem,`,
          `  IncomingFilterState,`,
          `  RouteStatusView,`,
          `  PlatformKind,`,
          `} from ${JSON.stringify(uiTypesPath.replace(/\.ts$/, ".js"))};`,
          `export type SmokeCheck = {`,
          `  dir: ConnectorDirection;`,
          `  status: ConnectorStatus;`,
          `  caps: ConnectorCapabilities;`,
          `  manifest: ConnectorPluginManifest;`,
          `  btn: UiActionButton;`,
          `  field: UiFormField;`,
          `  block: UiBlock;`,
          `  section: UiSection;`,
          `  card: OverviewCardSpec;`,
          `  view: ConnectorUiView;`,
          `  snap: ConnectorSnapshot;`,
          `  res: ConnectorActionResult;`,
          `  chat: ChatFilterItem;`,
          `  filters: IncomingFilterState;`,
          `  route: RouteStatusView;`,
          `  platform: PlatformKind;`,
          `};`,
        ].join("\n"),
      );

      const program = ts.createProgram([uiTypesPath, consumerPath], {
        target: ts.ScriptTarget.ES2022,
        lib: ["lib.es2023.d.ts", "lib.dom.d.ts", "lib.dom.iterable.d.ts"],
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        types: [],
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      });

      const diagnostics = ts.getPreEmitDiagnostics(program);
      const formatted = diagnostics.map((d) =>
        ts.flattenDiagnosticMessageText(d.messageText, "\n"),
      );
      expect(formatted).toEqual([]);

      const loadedFiles = program
        .getSourceFiles()
        .map((sf) => sf.fileName.replace(/\\/g, "/"));
      expect(loadedFiles.some((f) => f.includes("/@types/node/"))).toBe(false);
      expect(loadedFiles.some((f) => f.includes("/electron/"))).toBe(false);
      expect(loadedFiles.some((f) => f.includes("secret-store.d.ts"))).toBe(false);
    } finally {
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });
});
