// The effects file: an append-only JSON-lines file standing in for the
// outside world (the bank, the warehouse, the mail server). Every side
// effect is one line, keyed by the idempotency key of the delivery that
// caused it. The checker reads it back to count lost and duplicated effects.

import { appendFileSync, closeSync, fstatSync, mkdirSync, openSync, readFileSync, readSync } from "node:fs";
import { dirname } from "node:path";

export interface Effect {
  key: string; // idempotency key of the delivery, e.g. "<workflow id>:0"
  effect: string; // charge, reserve, email, courier, refund
  orderId: string;
  at: number;
}

/**
 * Applies effects at most once per key, as seen by this file.
 *
 * Before appending, it reads whatever was appended since it last looked
 * (by this process or another) and skips the effect if its key is there.
 * Within one process the read, check and append are synchronous, so two
 * handlers cannot interleave. Across processes they are not atomic: two
 * deliveries of the same key at the same instant in two processes could
 * both append. That needs a lease to expire while its handler still runs;
 * the checker would then report a duplicate, which is what it is for.
 */
export class EffectsLedger {
  private readonly keys = new Set<string>();
  private offset = 0; // bytes of the file already read
  private partial = ""; // a last line without its newline yet

  constructor(readonly path: string) {
    mkdirSync(dirname(path), { recursive: true });
  }

  /** Records the effect unless its key is already in the file. True if recorded now. */
  apply(e: Omit<Effect, "at">): boolean {
    this.catchUp();
    if (this.keys.has(e.key)) return false;
    const line: Effect = { key: e.key, effect: e.effect, orderId: e.orderId, at: Date.now() };
    appendFileSync(this.path, JSON.stringify(line) + "\n");
    this.keys.add(e.key); // our own line is read again by the next catchUp; a Set does not mind
    return true;
  }

  /** Whether an effect with this key is in the file (by any process). */
  has(key: string): boolean {
    this.catchUp();
    return this.keys.has(key);
  }

  /** Reads lines appended since the last call. */
  private catchUp(): void {
    let fd: number;
    try {
      fd = openSync(this.path, "r");
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
      throw err;
    }
    try {
      const size = fstatSync(fd).size;
      if (size <= this.offset) return;
      const buf = Buffer.alloc(size - this.offset);
      readSync(fd, buf, 0, buf.length, this.offset);
      this.offset = size;
      const lines = (this.partial + buf.toString("utf8")).split("\n");
      this.partial = lines.pop() ?? "";
      for (const line of lines) {
        const e = parse(line);
        if (e !== undefined) this.keys.add(e.key);
      }
    } finally {
      closeSync(fd);
    }
  }
}

export interface EffectsReport {
  effects: Effect[];
  /** Keys that appear on more than one line: side effects that happened twice. */
  duplicatedKeys: string[];
  /** Lines that are not a whole effect (a torn last line, for example). */
  badLines: number;
}

/** Reads the whole effects file, for the checker. */
export function readEffects(path: string): EffectsReport {
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return { effects: [], duplicatedKeys: [], badLines: 0 };
    throw err;
  }
  const effects: Effect[] = [];
  const seen = new Map<string, number>();
  let badLines = 0;
  for (const line of text.split("\n")) {
    if (line === "") continue;
    const e = parse(line);
    if (e === undefined) {
      badLines++;
      continue;
    }
    effects.push(e);
    seen.set(e.key, (seen.get(e.key) ?? 0) + 1);
  }
  const duplicatedKeys = [...seen].filter(([, n]) => n > 1).map(([k]) => k);
  return { effects, duplicatedKeys, badLines };
}

function parse(line: string): Effect | undefined {
  try {
    const e = JSON.parse(line) as Partial<Effect>;
    if (typeof e.key === "string" && typeof e.effect === "string" && typeof e.orderId === "string") return e as Effect;
  } catch {
    // fall through: not a whole line
  }
  return undefined;
}
