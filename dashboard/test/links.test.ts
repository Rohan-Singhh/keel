import { describe, expect, it } from "vitest";
import type { ClusterView, NodeView } from "../src/api/types.ts";
import { hostOf } from "../src/format.ts";
import { shopPageUrl } from "../src/links.ts";
import { setupLine } from "../src/state/cluster.ts";

const node = (id: string): NodeView => ({ id, url: `http://127.0.0.1:7070`, role: "follower", term: 1, last_index: 1, applied_index: 1 });

describe("shopPageUrl", () => {
  it("is port 3000 on this page's host", () => {
    expect(shopPageUrl({ protocol: "http:", hostname: "127.0.0.1" })).toBe("http://127.0.0.1:3000/");
    expect(shopPageUrl({ protocol: "http:", hostname: "localhost" })).toBe("http://localhost:3000/");
  });

  it("uses the shop's port when the dev server was told another one", () => {
    expect(shopPageUrl({ protocol: "http:", hostname: "127.0.0.1" }, "3100")).toBe("http://127.0.0.1:3100/");
  });

  it("is keellab's /shop/ on the public demo, where no other port is reachable", () => {
    expect(shopPageUrl({ protocol: "https:", hostname: "1-2-3-4.sslip.io" }, undefined, true)).toBe("/shop/");
  });
});

describe("hostOf", () => {
  it("shows a node URL as host:port", () => {
    expect(hostOf("http://127.0.0.1:7071")).toBe("127.0.0.1:7071");
    expect(hostOf("http://127.0.0.1:7071/")).toBe("127.0.0.1:7071");
  });

  it("keeps a URL it cannot parse as it is", () => {
    expect(hostOf("n1")).toBe("n1");
  });
});

describe("setupLine", () => {
  it("names the lab when keellab answers", () => {
    expect(setupLine(3, undefined)).toBe("3-node lab on this machine");
  });

  it("names a single node or a cluster read without the lab", () => {
    const one: ClusterView = { mode: "single", leader: "n1", term: 1, nodes: [node("n1")] };
    const three: ClusterView = { mode: "raft", leader: "n1", term: 1, nodes: [node("n1"), node("n2"), node("n3")] };
    expect(setupLine(undefined, one)).toBe("Single node");
    expect(setupLine(undefined, three)).toBe("3-node cluster");
  });

  it("says nothing until something has answered", () => {
    expect(setupLine(undefined, undefined)).toBeUndefined();
  });
});
