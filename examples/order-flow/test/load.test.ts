import { describe, expect, it } from "vitest";
import { LoadGenerator } from "../src/load.js";

async function finished(load: LoadGenerator): Promise<void> {
  while (load.status().running) await new Promise((r) => setTimeout(r, 5));
}

describe("LoadGenerator", () => {
  it("places every nth order out of stock when asked, so refunds run under load too", async () => {
    const placed: boolean[] = [];
    const load = new LoadGenerator(async (o) => void placed.push(o.outOfStock));
    load.start(10, 500, 5);
    await finished(load);
    expect(placed).toHaveLength(10);
    expect(placed.filter(Boolean)).toHaveLength(2);
    expect(placed[4]).toBe(true);
    expect(load.status()).toMatchObject({ submitted: 10, failed: 0, outOfStockEvery: 5 });
  });

  it("places none out of stock by default", async () => {
    const placed: boolean[] = [];
    const load = new LoadGenerator(async (o) => void placed.push(o.outOfStock));
    load.start(4, 500);
    await finished(load);
    expect(placed).toEqual([false, false, false, false]);
  });
});

describe("LoadGenerator limits (the public demo)", () => {
  it("lowers a rate above the cap instead of refusing it", async () => {
    const load = new LoadGenerator(async () => {}, { maxSeconds: 0, maxPerSecond: 20 });
    load.start(10, 500);
    expect(load.status()).toMatchObject({ running: true, perSecond: 20, total: 10 });
    await load.stop();
  });

  it("shrinks the total to what fits in the time cap", async () => {
    const load = new LoadGenerator(async () => {}, { maxSeconds: 60, maxPerSecond: 50 });
    load.start(10_000, 2);
    expect(load.status()).toMatchObject({ perSecond: 2, total: 120 });
    await load.stop();
  });

  it("stops itself at the time cap even when the cluster is too slow to reach the total", async () => {
    // Each placement hangs for 1.5 s, so 32 in flight stall the loop; the
    // deadline (1 s) must still end the run.
    let placed = 0;
    const load = new LoadGenerator(
      async () => {
        placed++;
        await new Promise((r) => setTimeout(r, 1500));
      },
      { maxSeconds: 1, maxPerSecond: 100 },
    );
    const began = Date.now();
    load.start(10_000, 100);
    await finished(load);
    expect(load.status().running).toBe(false);
    expect(placed).toBeLessThanOrEqual(33);
    expect(Date.now() - began).toBeLessThan(5000);
  });

  it("has no caps by default", async () => {
    const load = new LoadGenerator(async () => {});
    load.start(10_000, 500);
    expect(load.status()).toMatchObject({ perSecond: 500, total: 10_000 });
    await load.stop();
  });
});
