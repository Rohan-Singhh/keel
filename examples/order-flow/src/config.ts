// Settings from environment variables, shared by the app and the workers.

import { join, resolve } from "node:path";
import type { LoadLimits } from "./load.js";

export interface Config {
  /** Every Keel node: KEEL_URLS (comma separated, a cluster) or KEEL_URL (one node). */
  keelUrls: string[];
  dataDir: string;
  effectsPath: string;
  ordersPath: string;
}

export function config(env: NodeJS.ProcessEnv = process.env): Config {
  const dataDir = resolve(env.DATA_DIR ?? "data/order-flow");
  return {
    keelUrls: (env.KEEL_URLS ?? env.KEEL_URL ?? "http://127.0.0.1:7070")
      .split(",")
      .map((u) => u.trim())
      .filter((u) => u !== ""),
    dataDir,
    effectsPath: join(dataDir, "effects.jsonl"),
    ordersPath: join(dataDir, "orders.jsonl"),
  };
}

/**
 * Caps on a load run: LOAD_MAX_SECONDS and LOAD_MAX_RATE (orders a second).
 * Unset or 0: no cap. keellab demo -public sets both.
 */
export function loadLimits(env: NodeJS.ProcessEnv = process.env): LoadLimits {
  return { maxSeconds: envInt(env, "LOAD_MAX_SECONDS", 0), maxPerSecond: envInt(env, "LOAD_MAX_RATE", 0) };
}

/** A whole number from env, or the default. */
export function envInt(env: NodeJS.ProcessEnv, name: string, dflt: number): number {
  const v = env[name];
  if (v === undefined || v === "") return dflt;
  const n = Number(v);
  if (!Number.isInteger(n) || n < 0) throw new Error(`${name} must be a whole number, got ${v}`);
  return n;
}

/**
 * Calls onGone (every `everyMs` until stopped) once process `pid` no longer
 * exists. keellab and the demo scripts pass their pid as PARENT_PID, so
 * the app and the workers stop when the program that started them is
 * killed outright (on Windows that sends the children no signal). EPERM
 * means the process exists but is not ours: alive. Only ESRCH means gone.
 */
export function watchParent(
  pid: string | undefined,
  onGone: () => void,
  everyMs = 1000,
): ReturnType<typeof setInterval> | undefined {
  const n = Number(pid);
  if (pid === undefined || pid === "" || !Number.isInteger(n) || n <= 0) return undefined;
  const t = setInterval(() => {
    try {
      process.kill(n, 0);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ESRCH") onGone();
    }
  }, everyMs);
  t.unref();
  return t;
}
