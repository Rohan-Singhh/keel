import { describe, expect, it } from "vitest";
import { sleep } from "../src/sleep.js";

describe("sleep", () => {
  it("returns at once when the signal is already aborted", async () => {
    const ctl = new AbortController();
    ctl.abort();
    const started = Date.now();
    await sleep(10_000, ctl.signal);
    expect(Date.now() - started).toBeLessThan(500);
  });
});
