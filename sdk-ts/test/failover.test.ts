// A worker against a real three-node cluster while the leader is killed.

import { afterAll, beforeAll, describe, expect, inject, it } from "vitest";
import { KeelClient, Worker } from "../src/index.js";
import { servingLeader, startCluster, waitFor, type ClusterNode } from "./keeld.js";

let nodes: ClusterNode[];

beforeAll(async () => {
  nodes = await startCluster(inject("keeldPath"));
}, 30_000);
afterAll(async () => {
  await Promise.all(nodes.map((n) => n.stop()));
});

describe("leader failover", () => {
  it("a worker keeps finishing jobs when the leader is killed", async () => {
    const leader = await servingLeader(nodes);
    // The client starts at a follower on purpose: it must follow the 421.
    const urls = [...nodes.filter((n) => n !== leader).map((n) => n.url), leader.url];
    const client = new KeelClient({ urls });

    const total = 40;
    for (let i = 0; i < total; i++) {
      await client.submit("fo", { i }, { idempotencyKey: `job-${i}` });
    }

    const done = new Set<string>();
    const worker = new Worker<{ i: number }>(client, { queue: "fo", concurrency: 4, leaseMs: 2000, waitMs: 200 });
    worker.handle(async (job) => {
      await new Promise((r) => setTimeout(r, 20));
      done.add(job.idempotencyKey);
      return { ok: true };
    });
    worker.start();
    try {
      await waitFor(async () => (done.size >= 10 ? true : undefined));
      await leader.kill();
      const next = await servingLeader(nodes, leader);
      expect(next).not.toBe(leader);

      // Every job ends done on the new leader. A job whose ack was lost in
      // the failover runs again (at-least-once); none is lost.
      await waitFor(async () => {
        const st = (await (await fetch(next.url + "/v1/stats")).json()) as { queues: Record<string, Record<string, number>> };
        return st.queues.fo?.done === total ? true : undefined;
      }, 20_000);
      expect(done.size).toBe(total);
    } finally {
      await worker.stop();
    }

    // The old leader comes back and catches up as a follower.
    await leader.restart();
    await waitFor(async () => {
      const st = (await (await fetch(leader.url + "/v1/stats")).json()) as { queues: Record<string, Record<string, number>> };
      return st.queues.fo?.done === total ? true : undefined;
    });
  }, 60_000);
});
