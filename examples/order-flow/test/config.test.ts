import { describe, expect, it } from "vitest";
import { config, watchParent } from "../src/config.js";

describe("config", () => {
  it("reads one node from KEEL_URL", () => {
    expect(config({ KEEL_URL: "http://a:1" }).keelUrls).toEqual(["http://a:1"]);
  });

  it("reads every node of a cluster from KEEL_URLS", () => {
    expect(config({ KEEL_URLS: "http://a:1, http://b:2,http://c:3" }).keelUrls).toEqual([
      "http://a:1",
      "http://b:2",
      "http://c:3",
    ]);
  });

  it("defaults to one local node", () => {
    expect(config({}).keelUrls).toEqual(["http://127.0.0.1:7070"]);
  });
});

describe("watchParent", () => {
  it("calls back once the parent pid is gone, not while it lives", async () => {
    let gone = 0;
    const alive = watchParent(String(process.pid), () => gone++, 10);
    await new Promise((r) => setTimeout(r, 50));
    clearInterval(alive);
    expect(gone).toBe(0);
    const dead = watchParent("999999999", () => gone++, 10);
    await new Promise((r) => setTimeout(r, 50));
    clearInterval(dead);
    expect(gone).toBeGreaterThan(0);
  });
});
