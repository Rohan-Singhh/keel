// What the page says about the three-node lab, computed from keellab's
// GET /lab/cluster. Pure: every word of the cluster status, the leader
// story and each node card comes from here, so tests pin it down.

import type { LabCluster, LabNode, LeaderChange, RaftStatus } from "../api/types.ts";
import type { ClusterStatus } from "./cluster.ts";

const seconds = (ms: number): string => `${(Math.max(0, ms) / 1000).toFixed(1)} s`;

/** Nodes running, answering and not cut off. */
function upCount(lab: LabCluster): number {
  return lab.nodes.filter((n) => n.process === "running" && n.reachable && !n.cut).length;
}

export function labStatus(lab: LabCluster | undefined): ClusterStatus {
  if (lab === undefined) {
    return { level: "down", title: "Lab unreachable", detail: "keellab stopped answering. Start it again with npm run demo." };
  }
  const total = lab.nodes.length;
  const majority = Math.floor(total / 2) + 1;
  const up = upCount(lab);
  if (lab.health === "healthy") {
    return { level: "ok", title: "Healthy", detail: `${up} of ${total} nodes up. ${lab.leader} leads term ${lab.term}.` };
  }
  if (lab.health === "no_majority") {
    const connected = lab.nodes.filter((n) => n.process === "running" && !n.cut).length;
    return {
      level: "down",
      title: "No majority",
      detail: `${connected} of ${total} nodes up and connected. Writes are refused until ${majority} are.`,
    };
  }
  const c = lab.last_change;
  const since = c !== undefined && c.to === "" ? `No leader for ${seconds(lab.now - c.lost_at)}. ` : "No leader yet. ";
  return { level: "warn", title: "Electing", detail: `${since}${up} of ${total} nodes can vote.` };
}

const lostWords: Record<string, string> = { killed: "went down", cut: "was cut off", lost: "stopped leading" };

/**
 * One sentence about the last change of leader, with keellab's measured
 * time. `health` keeps it honest while there is no leader: without a
 * majority, no election can succeed.
 */
export function leaderStory(c: LeaderChange | undefined, health?: LabCluster["health"]): string {
  if (c === undefined) return "";
  if (c.from === "") return c.to === "" ? "" : `${c.to} won the first election, for term ${c.term}.`;
  // The time is how long the cluster was without a serving leader: the
  // election, plus any time no majority was up to hold one.
  const won = `won term ${c.term} after ${seconds(c.election_ms)} without a leader.`;
  // The same node again: it stepped down (a healed node came back with a
  // higher term, since there is no pre-vote; or it briefly lost its
  // majority) and won the next election.
  if (c.to === c.from) return `${c.to} stepped down, then ${won}`;
  const lost = `${c.from} ${lostWords[c.reason] ?? "stopped leading"}.`;
  if (c.to === "") {
    return health === "no_majority" ? `${lost} No leader can be elected until a majority is back.` : `${lost} The others are electing a new leader.`;
  }
  return `${lost} ${c.to} ${won}`;
}

export type CardKind = "leader" | "follower" | "candidate" | "down" | "cut" | "unreachable" | "starting";

export interface CardState {
  kind: CardKind;
  badge: string;
  note: string;
}

const restartNote = "Restart brings it back on its data.";

/** The state one node card shows. */
export function cardState(n: LabNode, lab: LabCluster): CardState {
  if (n.process === "stopped") {
    const c = lab.last_change;
    const why = c !== undefined && c.from === n.id && c.reason === "killed" ? "Killed while leading." : "Process stopped.";
    return { kind: "down", badge: "Down", note: `${why} ${restartNote}` };
  }
  if (n.process === "starting") return { kind: "starting", badge: "Starting", note: "Reading its log back from disk." };
  const st = n.status;
  if (st === undefined) return { kind: "unreachable", badge: "Not answering", note: "The process runs but does not answer." };
  if (n.cut) {
    const belief =
      st.role === "leader"
        ? `Still thinks it leads term ${st.term}, but cannot commit.`
        : st.role === "candidate"
          ? `Can reach no one. Asking for votes for term ${st.term}.`
          : `Can reach no one. Last followed ${st.leader || "nobody"} in term ${st.term}.`;
    return { kind: "cut", badge: "Cut off", note: belief };
  }
  if (st.role === "leader") {
    return st.serving
      ? { kind: "leader", badge: "Leader", note: `Serving clients for term ${st.term}.` }
      : { kind: "leader", badge: "Leader", note: `Won term ${st.term}. Applying its first entry before it serves.` };
  }
  if (st.role === "candidate") return { kind: "candidate", badge: "Candidate", note: `Asking for votes for term ${st.term}.` };
  return { kind: "follower", badge: "Follower", note: st.leader ? `Following ${st.leader}.` : "No leader yet. Waiting to hear from one." };
}

/** How far a node's applied index has come, against the furthest log in the cluster (0..1). */
export function logShare(st: RaftStatus | undefined, lab: LabCluster): number {
  const furthest = Math.max(0, ...lab.nodes.map((n) => n.status?.last_index ?? 0));
  if (st === undefined || furthest === 0) return 0;
  return Math.min(1, st.applied_index / furthest);
}
