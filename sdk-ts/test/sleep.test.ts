import { getEventListeners } from "node:events";
import { describe, expect, it } from "vitest";
import { sleep } from "../src/sleep.js";

describe("sleep", () => {
  // Review fix: the worker sleeps 1 s after each failed lease while the node
  // is down. Each sleep added an abort listener that was only removed on
  // abort, so they piled up for as long as the node stayed down.
  it("removes its abort listener when the timer fires", async () => {
    const ctl = new AbortController();
    for (let i = 0; i < 5; i++) await sleep(1, ctl.signal);
    expect(getEventListeners(ctl.signal, "abort")).toHaveLength(0);
  });

  it("returns at once when the signal is already aborted", async () => {
    const ctl = new AbortController();
    ctl.abort();
    const started = Date.now();
    await sleep(10_000, ctl.signal);
    expect(Date.now() - started).toBeLessThan(500);
  });

  it("returns early when the signal aborts", async () => {
    const ctl = new AbortController();
    const started = Date.now();
    setTimeout(() => ctl.abort(), 20);
    await sleep(10_000, ctl.signal);
    expect(Date.now() - started).toBeLessThan(500);
    expect(getEventListeners(ctl.signal, "abort")).toHaveLength(0);
  });
});
