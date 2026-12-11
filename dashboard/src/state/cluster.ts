// The cluster status line without the lab, computed from GET /v1/cluster.
// Pure. With keellab running the page uses labStatus (state/lab.ts)
// instead, which also knows which processes are down or cut off.

import type { ClusterView } from "../api/types.ts";

export interface ClusterStatus {
  level: "ok" | "warn" | "down";
  title: string;
  detail: string;
}

export function clusterStatus(cluster: ClusterView | undefined): ClusterStatus {
  if (cluster === undefined) {
    return { level: "down", title: "Node unreachable", detail: "Start keeld (port 7070), or check the dashboard's proxy." };
  }
  const total = cluster.nodes.length;
  const up = cluster.nodes.filter((n) => n.role !== "unreachable").length;
  const majority = Math.floor(total / 2) + 1;
  if (up < majority) {
    return { level: "down", title: "No majority", detail: `${up} of ${total} nodes up; writes are refused until ${majority} are.` };
  }
  const leader = cluster.nodes.find((n) => n.role === "leader");
  if (leader === undefined) {
    return { level: "warn", title: "Electing", detail: `${up} of ${total} nodes up; no leader yet.` };
  }
  const who = `${leader.id} is the leader of term ${leader.term}.`;
  return { level: "ok", title: "Healthy", detail: total === 1 ? `One node; ${who}` : `${up} of ${total} nodes up; ${who}` };
}
