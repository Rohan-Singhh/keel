import { afterEach, describe, expect, it, vi } from "vitest";
import { HttpError } from "../src/api/http.ts";
import { labApi } from "../src/api/lab.ts";
import type { LabCluster, LabNode } from "../src/api/types.ts";
import { cardState, labStatus, leaderStory, logShare } from "../src/state/lab.ts";

afterEach(() => vi.unstubAllGlobals());

function fakeFetch(status: number, body: string) {
  const calls: { url: string; method: string | undefined }[] = [];
  vi.stubGlobal("fetch", async (url: string, init?: RequestInit) => {
    calls.push({ url, method: init?.method });
    return new Response(body, { status, headers: { "content-type": "application/json" } });
  });
  return calls;
}

const running = (id: string, role: string, term = 5, more: Partial<LabNode> = {}): LabNode => ({
  id,
  url: `http://${id}`,
  process: "running",
  cut: false,
  reachable: true,
  status: { id, role, term, leader: role === "leader" ? id : "n2", last_index: 40, commit_index: 40, applied_index: 40, serving: role === "leader" },
  ...more,
});
const stopped = (id: string): LabNode => ({ id, url: `http://${id}`, process: "stopped", cut: false, reachable: false });

const lab = (nodes: LabNode[], more: Partial<LabCluster> = {}): LabCluster => ({
  nodes,
  leader: nodes.find((n) => n.status?.serving && !n.cut)?.id ?? "",
  term: 5,
  health: "healthy",
  now: 100_000,
  ...more,
});

describe("lab client", () => {
  it("reads the cluster and presses the buttons on keellab's lab API", async () => {
    const calls = fakeFetch(200, JSON.stringify(lab([running("n1", "leader")])));
    const api = labApi("http://lab");
    expect((await api.cluster()).leader).toBe("n1");
    await api.kill("n1");
    await api.restart("n1");
    await api.cut("n2");
    await api.heal("n2");
    expect(calls.map((c) => `${c.method} ${c.url}`)).toEqual([
      "GET http://lab/lab/cluster",
      "POST http://lab/lab/nodes/n1/kill",
      "POST http://lab/lab/nodes/n1/restart",
      "POST http://lab/lab/nodes/n2/cut",
      "POST http://lab/lab/nodes/n2/heal",
    ]);
  });

  it("reports keellab's error text", async () => {
    fakeFetch(500, '{"error":"n1 /lab/partition: connection refused","code":"lab_failed"}');
    const err = await labApi("").cut("n1").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(HttpError);
    expect(err).toMatchObject({ message: "n1 /lab/partition: connection refused" });
  });
});

describe("labStatus", () => {
  it("is unreachable when keellab does not answer", () => {
    expect(labStatus(undefined)).toMatchObject({ level: "down", title: "Lab unreachable" });
  });

  it("is healthy with a leader, and names it", () => {
    const s = labStatus(lab([running("n1", "follower"), running("n2", "leader"), running("n3", "follower")]));
    expect(s).toMatchObject({ level: "ok", title: "Healthy" });
    expect(s.detail).toBe("3 of 3 nodes up. n2 leads term 5.");
  });

  it("is electing, and says for how long", () => {
    const s = labStatus(
      lab([stopped("n1"), running("n2", "candidate", 6), running("n3", "follower", 6)], {
        health: "electing",
        leader: "",
        last_change: { from: "n1", to: "", term: 0, reason: "killed", lost_at: 99_400, elected_at: 0, election_ms: 0 },
      }),
    );
    expect(s).toMatchObject({ level: "warn", title: "Electing" });
    expect(s.detail).toBe("No leader for 0.6 s. 2 of 3 nodes can vote.");
  });

  it("has no majority with two nodes down", () => {
    const s = labStatus(lab([stopped("n1"), stopped("n2"), running("n3", "candidate")], { health: "no_majority", leader: "" }));
    expect(s).toMatchObject({ level: "down", title: "No majority" });
    expect(s.detail).toBe("1 of 3 nodes up and connected. Writes are refused until 2 are.");
  });
});

describe("leaderStory", () => {
  const change = { from: "n1", to: "n3", term: 5, reason: "killed", lost_at: 1000, elected_at: 1912, election_ms: 912 };
  it("tells a failover after a kill", () => {
    expect(leaderStory(change)).toBe("n1 went down. n3 won term 5 after 0.9 s without a leader.");
  });
  it("tells a failover after a cut", () => {
    expect(leaderStory({ ...change, reason: "cut" })).toBe("n1 was cut off. n3 won term 5 after 0.9 s without a leader.");
  });
  it("tells a leader that stepped down by itself", () => {
    expect(leaderStory({ ...change, reason: "lost" })).toBe("n1 stopped leading. n3 won term 5 after 0.9 s without a leader.");
  });
  it("tells the first election", () => {
    expect(leaderStory({ ...change, from: "", term: 1 })).toBe("n3 won the first election, for term 1.");
  });
  it("tells an election still running", () => {
    expect(leaderStory({ ...change, to: "", term: 0, elected_at: 0, election_ms: 0 })).toBe("n1 went down. The others are electing a new leader.");
  });
  it("does not promise an election without a majority", () => {
    expect(leaderStory({ ...change, from: "n3", reason: "lost", to: "", term: 0, elected_at: 0, election_ms: 0 }, "no_majority")).toBe(
      "n3 stopped leading. No leader can be elected until a majority is back.",
    );
  });
  it("tells a leader that stepped down and won again", () => {
    expect(leaderStory({ ...change, from: "n3", to: "n3", reason: "lost", term: 17, election_ms: 800 })).toBe(
      "n3 stepped down, then won term 17 after 0.8 s without a leader.",
    );
  });
  it("says nothing without a change", () => {
    expect(leaderStory(undefined)).toBe("");
  });
});

describe("cardState", () => {
  const nodes = [running("n1", "follower"), running("n2", "leader"), running("n3", "follower")];
  const c = lab(nodes);

  it("leader serving", () => {
    expect(cardState(nodes[1]!, c)).toMatchObject({ kind: "leader", badge: "Leader", note: "Serving clients for term 5." });
  });
  it("follower", () => {
    expect(cardState(nodes[0]!, c)).toMatchObject({ kind: "follower", badge: "Follower", note: "Following n2." });
  });
  it("candidate", () => {
    expect(cardState(running("n3", "candidate", 7), c)).toMatchObject({ kind: "candidate", badge: "Candidate", note: "Asking for votes for term 7." });
  });
  it("down, and why if it was the leader", () => {
    const st = cardState(stopped("n1"), { ...c, last_change: { from: "n1", to: "n2", term: 6, reason: "killed", lost_at: 1, elected_at: 2, election_ms: 1 } });
    expect(st).toMatchObject({ kind: "down", badge: "Down", note: "Killed while leading. Restart brings it back on its data." });
    expect(cardState(stopped("n3"), c)).toMatchObject({ kind: "down", note: "Process stopped. Restart brings it back on its data." });
  });
  it("cut off, with the role it believes it has", () => {
    const st = cardState(running("n2", "leader", 5, { cut: true }), c);
    expect(st).toMatchObject({ kind: "cut", badge: "Cut off", note: "Still thinks it leads term 5, but cannot commit." });
    expect(cardState(running("n1", "candidate", 9, { cut: true }), c).note).toBe("Can reach no one. Asking for votes for term 9.");
  });
  it("unreachable", () => {
    expect(cardState({ ...running("n1", "follower"), reachable: false, status: undefined }, c)).toMatchObject({ kind: "unreachable", badge: "Not answering" });
  });
  it("starting", () => {
    expect(cardState({ ...stopped("n1"), process: "starting" }, c)).toMatchObject({ kind: "starting", badge: "Starting" });
  });
  it("leader not serving yet", () => {
    const n = running("n2", "leader", 6);
    n.status!.serving = false;
    expect(cardState(n, { ...c, leader: "" })).toMatchObject({ kind: "leader", note: "Won term 6. Applying its first entry before it serves." });
  });
});

describe("logShare", () => {
  it("is each node's applied index against the furthest log in the cluster", () => {
    const behind = running("n3", "follower");
    behind.status!.applied_index = 10;
    const c = lab([running("n1", "leader"), behind]);
    expect(logShare(c.nodes[0]!.status, c)).toBe(1);
    expect(logShare(behind.status, c)).toBe(0.25);
    expect(logShare(undefined, c)).toBe(0);
  });
});
