import { describe, expect, it } from "vitest";
import type { ClusterView, NodeView } from "../src/api/types.ts";
import { clusterStatus } from "../src/state/cluster.ts";

const node = (id: string, role: string, term = 3): NodeView => ({ id, url: `http://${id}`, role, term, last_index: 10, applied_index: 10 });
const cluster = (...nodes: NodeView[]): ClusterView => ({ mode: nodes.length > 1 ? "raft" : "single", leader: "", term: 3, nodes });

describe("clusterStatus", () => {
  it("is unreachable when /v1/cluster could not be read", () => {
    expect(clusterStatus(undefined)).toMatchObject({ level: "down", title: "Node unreachable" });
  });

  it("is healthy with one node that leads (stage 4)", () => {
    const s = clusterStatus(cluster(node("n1", "leader", 0)));
    expect(s).toMatchObject({ level: "ok", title: "Healthy" });
    expect(s.detail).toBe("One node; n1 is the leader of term 0.");
  });

  it("is electing when no node leads (a cluster, read from /v1/cluster without the lab)", () => {
    expect(clusterStatus(cluster(node("n1", "follower"), node("n2", "candidate"), node("n3", "follower")))).toMatchObject({ level: "warn", title: "Electing" });
  });

  it("has no majority when fewer than two of three nodes are up (a cluster, read from /v1/cluster without the lab)", () => {
    expect(clusterStatus(cluster(node("n1", "leader"), node("n2", "unreachable"), node("n3", "unreachable")))).toMatchObject({ level: "down", title: "No majority" });
  });

  it("is healthy with a leader and a majority (a cluster, read from /v1/cluster without the lab)", () => {
    const s = clusterStatus(cluster(node("n1", "follower"), node("n2", "leader", 4), node("n3", "unreachable")));
    expect(s).toMatchObject({ level: "ok", title: "Healthy" });
    expect(s.detail).toBe("2 of 3 nodes up; n2 is the leader of term 4.");
  });
});
