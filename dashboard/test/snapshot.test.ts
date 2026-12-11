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

// Stage 6: the shop lists an order before the cluster confirmed it; such an
// order has no workflow to read yet.
describe("loadSnapshot with an unconfirmed order", () => {
  it("reads workflows only for orders that have one", async () => {
    const asked: string[] = [];
    const keel = {
      stats: async () => ({ applied_index: 7 }),
      workflow: async (id: string) => {
        asked.push(id);
        return { id };
      },
    } as unknown as KeelApi;
    const shop = { orders: async () => [{ orderId: "o1", workflowId: "wf-1", at: 0 }, { orderId: "o2", at: 0 }] } as unknown as ShopApi;
    const snap = await loadSnapshot(keel, shop, new AbortController().signal);
    expect(asked).toEqual(["wf-1"]);
    expect(snap.workflows).toHaveLength(1);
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
