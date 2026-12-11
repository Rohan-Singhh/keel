// Runs once before all test files: builds keeld from ../engine with
// `go build` into a temp directory and shares the binary's path with the
// tests through vitest's provide/inject.

import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import type { TestProject } from "vitest/node";

declare module "vitest" {
  export interface ProvidedContext {
    keeldPath: string;
  }
}

/** The go binary: $GO, else the Windows default install, else go on PATH. */
function goBinary(): string {
  if (process.env.GO) return process.env.GO;
  const windowsDefault = "C:/Program Files/Go/bin/go.exe";
  if (process.platform === "win32" && existsSync(windowsDefault)) return windowsDefault;
  return "go";
}

export default function setup({ provide }: TestProject): () => void {
  const engine = fileURLToPath(new URL("../../engine", import.meta.url));
  const dir = mkdtempSync(join(tmpdir(), "keeld-bin-"));
  const bin = join(dir, process.platform === "win32" ? "keeld.exe" : "keeld");
  execFileSync(goBinary(), ["build", "-o", bin, "./cmd/keeld"], { cwd: engine, stdio: "inherit" });
  provide("keeldPath", bin);
  return () => rmSync(dirname(bin), { recursive: true, force: true });
}
