// Starts a real keeld for a test file and stops it afterwards.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export interface Node {
  url: string;
  dataDir: string;
  /** Kills the process (TerminateProcess on Windows) and keeps its data, to restart on it. */
  kill: () => Promise<void>;
  /** Kills the process and deletes its data. */
  stop: () => Promise<void>;
}

export interface StartOptions {
  /** Reuse this data directory (a restart). Default: a fresh temp directory. */
  dataDir?: string;
  /** Extra keeld flags. */
  args?: string[];
}

/**
 * Runs keeld on a free port (-addr 127.0.0.1:0) with short retry delays and
 * a 10 ms timer tick, and resolves once it prints its URL.
 */
export async function startKeeld(bin: string, opts: StartOptions = {}): Promise<Node> {
  const dataDir = opts.dataDir ?? (await mkdtemp(join(tmpdir(), "keel-sdk-test-")));
  const flags = ["-addr", "127.0.0.1:0", "-data", dataDir, "-retry-base", "20ms", "-retry-cap", "100ms", "-timer-tick", "10ms"];
  const child = spawn(bin, [...flags, ...(opts.args ?? [])], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (d: Buffer) => (stderr += d.toString()));

  const kill = async (): Promise<void> => {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill();
      await exited;
    }
  };
  const stop = async (): Promise<void> => {
    await kill();
    // Windows may hold the files a moment after exit.
    await rm(dataDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  };

  try {
    const url = await new Promise<string>((resolve, reject) => {
      let out = "";
      const timer = setTimeout(() => reject(new Error("keeld did not start within 10 s")), 10_000);
      child.stdout.on("data", (d: Buffer) => {
        out += d.toString();
        const m = /keeld listening on (\S+)/.exec(out);
        if (m?.[1] !== undefined) {
          clearTimeout(timer);
          resolve(m[1]);
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`keeld exited with ${code}: ${stderr}`));
      });
    });
    return { url, dataDir, kill, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}

/** Polls check() until it returns a value that is not undefined, or fails after timeoutMs. */
export async function waitFor<T>(check: () => Promise<T | undefined>, timeoutMs = 10_000): Promise<T> {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const v = await check();
    if (v !== undefined) return v;
    if (Date.now() > end) throw new Error(`condition not met within ${timeoutMs} ms`);
    await new Promise((r) => setTimeout(r, 25));
  }
}

let n = 0;
/** A queue name no other test uses, so tests sharing a node do not interfere. */
export function freshQueue(prefix: string): string {
  n++;
  return `${prefix}-${n}-${Date.now()}`;
}
