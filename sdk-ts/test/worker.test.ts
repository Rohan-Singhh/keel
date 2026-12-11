import { afterAll, beforeAll, describe, expect, inject, it } from "vitest";
import { KeelClient, Worker, type Delivery } from "../src/index.js";
import { freshQueue, startKeeld, waitFor, type Node } from "./keeld.js";

let node: Node;
let client: KeelClient;

beforeAll(async () => {
  node = await startKeeld(inject("keeldPath"));
  client = new KeelClient({ urls: [node.url] });
});
afterAll(async () => {
  await node?.stop();
});

/** Collects worker errors instead of printing them. */
function quietWorker<P>(queue: string, opts: { concurrency?: number; leaseMs?: number } = {}) {
  const errors: unknown[] = [];
  const worker = new Worker<P>(client, { queue, waitMs: 1000, ...opts, onError: (e) => errors.push(e) });
  return { worker, errors };
}

async function jobIn(id: string, status: string) {
  return waitFor(async () => {
    const job = await client.get(id);
    return job.status === status ? job : undefined;
  });
}

describe("Worker", () => {
  it("runs the handler and acks its result", async () => {
    const queue = freshQueue("email");
    const seen: Delivery<{ to: string }>[] = [];
    const { worker, errors } = quietWorker<{ to: string }>(queue);
    worker.handle((d) => {
      seen.push(d);
      return { sent: d.payload.to };
    });
    worker.start();
    try {
      const { job } = await client.submit(queue, { to: "a@example.com" }, { idempotencyKey: "welcome-1" });
      const done = await jobIn(job.id, "done");
      expect(done.result).toEqual({ sent: "a@example.com" });
      expect(seen).toEqual([{ id: job.id, queue, payload: { to: "a@example.com" }, attempt: 1, idempotencyKey: "welcome-1" }]);
      expect(errors).toEqual([]);
    } finally {
      await worker.stop();
    }
  });

  it("retries a failing job, then moves it to the dead-letter list", async () => {
    const queue = freshQueue("flaky");
    const attempts: number[] = [];
    const keys = new Set<string>();
    const { worker } = quietWorker(queue);
    worker.handle((d) => {
      attempts.push(d.attempt);
      keys.add(d.idempotencyKey);
      throw new Error(`bank said no (attempt ${d.attempt})`);
    });
    worker.start();
    try {
      const { job } = await client.submit(queue, null, { maxAttempts: 3 });
      const dead = await jobIn(job.id, "dead");
      expect(dead.attempt).toBe(3);
      expect(dead.lastError).toBe("bank said no (attempt 3)");
      expect(attempts).toEqual([1, 2, 3]);
      // No key was given at submit: the job id stands in, the same every time.
      expect([...keys]).toEqual([job.id]);
    } finally {
      await worker.stop();
    }
  });

  it("picks up a job whose worker died holding the lease", async () => {
    const queue = freshQueue("crash");
    const { job } = await client.submit(queue, "work");
    // A worker leases the job and dies: no heartbeat, no ack.
    await client.lease(queue, { worker: "dead-worker", leaseMs: 300 });

    const attempts: number[] = [];
    const { worker } = quietWorker(queue);
    worker.handle((d) => {
      attempts.push(d.attempt);
      return "ok";
    });
    worker.start();
    try {
      const done = await jobIn(job.id, "done");
      expect(attempts).toEqual([2]);
      expect(done.worker).toBe(worker.id);
    } finally {
      await worker.stop();
    }
  });

  it("heartbeats so a slow handler keeps its lease", async () => {
    const queue = freshQueue("slow");
    let calls = 0;
    const { worker, errors } = quietWorker(queue, { leaseMs: 300 });
    worker.handle(async () => {
      calls++;
      await new Promise((r) => setTimeout(r, 1200)); // four lease lengths
      return "finished";
    });
    worker.start();
    try {
      const { job } = await client.submit(queue, null);
      const done = await jobIn(job.id, "done");
      expect(done.attempt).toBe(1);
      expect(calls).toBe(1);
      expect(errors).toEqual([]);
    } finally {
      await worker.stop();
    }
  });

  it("runs up to `concurrency` jobs at once and finishes them before stop() returns", async () => {
    const queue = freshQueue("parallel");
    let running = 0;
    let peak = 0;
    const { worker } = quietWorker(queue, { concurrency: 4 });
    worker.handle(async () => {
      running++;
      peak = Math.max(peak, running);
      await new Promise((r) => setTimeout(r, 100));
      running--;
    });
    const ids: string[] = [];
    for (let i = 0; i < 10; i++) ids.push((await client.submit(queue, i)).job.id);
    worker.start();
    await waitFor(async () => ((await client.stats()).queues[queue]?.done === 10 ? true : undefined));
    await worker.stop();
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(4);
    expect(running).toBe(0);
  });
});
