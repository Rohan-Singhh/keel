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
