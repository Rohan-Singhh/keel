// Settings from environment variables, shared by the app and the workers.

import { join, resolve } from "node:path";

export interface Config {
  keelUrl: string;
  dataDir: string;
  effectsPath: string;
  ordersPath: string;
}

export function config(env: NodeJS.ProcessEnv = process.env): Config {
  const dataDir = resolve(env.DATA_DIR ?? "data/order-flow");
  return {
    keelUrl: env.KEEL_URL ?? "http://127.0.0.1:7070",
    dataDir,
    effectsPath: join(dataDir, "effects.jsonl"),
    ordersPath: join(dataDir, "orders.jsonl"),
  };
}

/** A whole number from env, or the default. */
export function envInt(env: NodeJS.ProcessEnv, name: string, dflt: number): number {
  const v = env[name];
  if (v === undefined || v === "") return dflt;
  const n = Number(v);
  if (!Number.isInteger(n) || n < 0) throw new Error(`${name} must be a whole number, got ${v}`);
  return n;
}
