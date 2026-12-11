import { describe, expect, it } from "vitest";
import type { KeelApi, ShopApi } from "../src/api/http.ts";
import { loadSnapshot } from "../src/state/snapshot.ts";
import { latestOnly } from "../src/state/usePolling.ts";

/** A call that never answers on its own; it only ends when its signal aborts. */
const hang = (signal?: AbortSignal) =>
  new Promise<never>((_, reject) => signal?.addEventListener("abort", () => reject(signal.reason), { once: true }));

// Review fix (stage 4): a snapshot read that never answered left the page
// syncing forever, buffering every frame.
describe("loadSnapshot", () => {
  it("gives up after its timeout instead of waiting forever", async () => {
    const keel = { stats: hang } as unknown as KeelApi;
    const shop = { orders: hang } as unknown as ShopApi;
    const started = Date.now();
    await expect(loadSnapshot(keel, shop, new AbortController().signal, 50)).rejects.toBeDefined();
    expect(Date.now() - started).toBeLessThan(2000);
  });
});

// Review fix (stage 4): two polls in flight could answer out of order, and
// the older answer overwrote the newer one.
describe("latestOnly", () => {
  it("drops an answer that is older than one already taken", () => {
    const seq = latestOnly();
    const first = seq.begin();
    const second = seq.begin();
    expect(seq.take(second)).toBe(true);
    expect(seq.take(first)).toBe(false);
    expect(seq.take(seq.begin())).toBe(true);
  });
});
