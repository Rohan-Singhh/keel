import { appendFileSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { EffectsLedger, readEffects } from "../src/effects.js";

function tempFile(): string {
  return join(mkdtempSync(join(tmpdir(), "order-flow-effects-")), "effects.jsonl");
}

describe("EffectsLedger", () => {
  it("applies an effect once per idempotency key", () => {
    const path = tempFile();
    const ledger = new EffectsLedger(path);
    expect(ledger.apply({ key: "w1:0", effect: "charge", orderId: "o1" })).toBe(true);
    expect(ledger.apply({ key: "w1:0", effect: "charge", orderId: "o1" })).toBe(false);
    expect(ledger.apply({ key: "w1:1", effect: "reserve", orderId: "o1" })).toBe(true);
    const lines = readFileSync(path, "utf8").trim().split("\n");
    expect(lines).toHaveLength(2);
    expect(JSON.parse(lines[0]!)).toMatchObject({ key: "w1:0", effect: "charge", orderId: "o1" });
  });

  it("sees keys another process appended (a restarted worker)", () => {
    const path = tempFile();
    new EffectsLedger(path).apply({ key: "w1:0", effect: "charge", orderId: "o1" });
    const later = new EffectsLedger(path); // a new process on the same file
    expect(later.apply({ key: "w1:0", effect: "charge", orderId: "o1" })).toBe(false);
    const other = new EffectsLedger(path);
    later.apply({ key: "w1:1", effect: "reserve", orderId: "o1" });
    expect(other.apply({ key: "w1:1", effect: "reserve", orderId: "o1" })).toBe(false);
  });
});

describe("readEffects", () => {
  it("counts keys applied more than once and skips torn lines", () => {
    const path = tempFile();
    const line = (key: string) => JSON.stringify({ key, effect: "email", orderId: "o1", at: 1 }) + "\n";
    appendFileSync(path, line("a") + line("b") + line("a") + line("a") + '{"key":"tor');
    const r = readEffects(path);
    expect(r.effects).toHaveLength(4);
    expect(r.duplicatedKeys).toEqual(["a"]);
    expect(r.badLines).toBe(1);
  });

  it("treats a missing file as no effects", () => {
    expect(readEffects(join(tmpdir(), "no-such-dir-keel", "effects.jsonl"))).toEqual({ effects: [], duplicatedKeys: [], badLines: 0 });
  });
});
