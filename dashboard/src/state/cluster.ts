// The cluster status line, computed from GET /v1/cluster. Pure.
//
// Written for three nodes so stage 5 only has to send more nodes and roles:
// with one node (stage 4) only "unreachable" and "healthy" can happen.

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
  const up = cluster.nodes.filter((n) => n.role !== "down").length;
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
