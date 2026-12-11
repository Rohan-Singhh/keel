// Runs once before all test files: builds keeld with `go build` and this
// app with `tsc` (the SDK was built by the test script), and shares the
// paths with the tests.

import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import type { TestProject } from "vitest/node";

declare module "vitest" {
  export interface ProvidedContext {
    keeldPath: string;
    appDir: string;
  }
}

function goBinary(): string {
  if (process.env.GO) return process.env.GO;
  const windowsDefault = "C:/Program Files/Go/bin/go.exe";
  if (process.platform === "win32" && existsSync(windowsDefault)) return windowsDefault;
  return "go";
}

export default function setup({ provide }: TestProject): () => void {
  const appDir = fileURLToPath(new URL("..", import.meta.url));
  const engine = fileURLToPath(new URL("../../../engine", import.meta.url));
  const dir = mkdtempSync(join(tmpdir(), "keeld-bin-"));
  const bin = join(dir, process.platform === "win32" ? "keeld.exe" : "keeld");
  execFileSync(goBinary(), ["build", "-o", bin, "./cmd/keeld"], { cwd: engine, stdio: "inherit" });
  // typescript's exports map hides bin/, so find it next to package.json.
  const tsc = join(dirname(createRequire(import.meta.url).resolve("typescript/package.json")), "bin", "tsc");
  execFileSync(process.execPath, [tsc, "-p", "tsconfig.build.json"], { cwd: appDir, stdio: "inherit" });
  provide("keeldPath", bin);
  provide("appDir", appDir);
  return () => rmSync(dirname(bin), { recursive: true, force: true });
}
