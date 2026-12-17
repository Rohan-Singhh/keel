import { afterAll, beforeAll, describe, expect, inject, it } from "vitest";
import { KeelClient, KeelError } from "../src/index.js";
import { freshQueue, startKeeld, type Node } from "./keeld.js";

let node: Node;
let client: KeelClient;

beforeAll(async () => {
  node = await startKeeld(inject("keeldPath"));
  client = new KeelClient({ urls: [node.url] });
});
afterAll(async () => {
  await node?.stop();
});

describe("KeelClient", () => {
  it("submits and reads back a job", async () => {
    const queue = freshQueue("email");
    const { job, duplicate } = await client.submit(queue, { to: "a@example.com" }, { maxAttempts: 3 });
    expect(duplicate).toBe(false);
    expect(job).toMatchObject({ queue, status: "pending", attempt: 0, maxAttempts: 3, payload: { to: "a@example.com" } });

    const again = await client.get<{ to: string }>(job.id);
    expect(again.payload.to).toBe("a@example.com");
  });

  it("returns the first job for a repeated idempotency key", async () => {
    const queue = freshQueue("charge");
    const first = await client.submit(queue, { amount: 10 }, { idempotencyKey: "order-42" });
    const second = await client.submit(queue, { amount: 99 }, { idempotencyKey: "order-42" });
    expect(second.duplicate).toBe(true);
    expect(second.job.id).toBe(first.job.id);
    expect(second.job.payload).toEqual({ amount: 10 });

    const other = await client.submit(queue, { amount: 10 }, { idempotencyKey: "order-43" });
    expect(other.job.id).not.toBe(first.job.id);
  });

  it("throws KeelError with the node's code", async () => {
    const err = await client.get("no-such-job").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(KeelError);
    expect(err).toMatchObject({ status: 404, code: "not_found" });

    const bad = await client.submit("bad queue name", {}).catch((e: unknown) => e);
    expect(bad).toMatchObject({ status: 400, code: "bad_request" });
  });

  it("hands an expired lease to the next worker and refuses the old one", async () => {
    const queue = freshQueue("expiry");
    const { job } = await client.submit(queue, null);

    const [first] = await client.lease(queue, { worker: "crashes", leaseMs: 200 });
    expect(first).toMatchObject({ id: job.id, attempt: 1, status: "leased", worker: "crashes" });
    // The "crashed" worker never acks. While its lease is live nobody else gets the job.
    expect(await client.lease(queue, { worker: "second" })).toEqual([]);

    await new Promise((r) => setTimeout(r, 300));
    const [second] = await client.lease(queue, { worker: "second", leaseMs: 5000 });
    expect(second).toMatchObject({ id: job.id, attempt: 2, worker: "second" });

    const late = await client.ack(job.id, 1).catch((e: unknown) => e);
    expect(late).toMatchObject({ status: 409, code: "lease_lost" });
    expect(await client.ack(job.id, 2, { ok: true })).toMatchObject({ status: "done", result: { ok: true } });
  });

  it("long-polls until a job arrives", async () => {
    const queue = freshQueue("poll");
    const started = Date.now();
    const leasing = client.lease(queue, { worker: "w", waitMs: 10_000 });
    await new Promise((r) => setTimeout(r, 100));
    const { job } = await client.submit(queue, 1);
    const jobs = await leasing;
    expect(jobs.map((j) => j.id)).toEqual([job.id]);
    expect(Date.now() - started).toBeLessThan(5000);
  });

  it("lists, requeues and counts dead jobs", async () => {
    const queue = freshQueue("dead");
    const { job } = await client.submit(queue, null, { maxAttempts: 1 });
    await client.lease(queue, { worker: "w" });
    expect(await client.nack(job.id, 1, "card declined")).toMatchObject({ status: "dead", lastError: "card declined" });

    expect((await client.dead(queue)).map((j) => j.id)).toEqual([job.id]);
    const stats = await client.stats();
    expect(stats.queues[queue]).toEqual({ pending: 0, leased: 0, done: 0, dead: 1 });
    expect(stats.appliedIndex).toBeGreaterThan(0);

    // Attempt is the lease token and never goes down; attemptBase gives the fresh budget.
    expect(await client.requeue(job.id)).toMatchObject({ status: "pending", attempt: 1, attemptBase: 1 });
    expect(await client.requeue(job.id).catch((e: unknown) => e)).toMatchObject({ status: 409, code: "not_dead" });
  });

  it("requeues with the attempt the job died at, safely repeated", async () => {
    const queue = freshQueue("dead");
    const { job } = await client.submit(queue, null, { maxAttempts: 1 });
    await client.lease(queue, { worker: "w" });
    const dead = await client.nack(job.id, 1, "card declined");

    // A repeat (as after a lost answer) changes nothing and does not throw.
    expect(await client.requeue(job.id, dead.attempt)).toMatchObject({ status: "pending", attemptBase: 1 });
    expect(await client.requeue(job.id, dead.attempt)).toMatchObject({ status: "pending", attemptBase: 1 });

    // After it dies again, the old requeue repeated still changes nothing.
    await client.lease(queue, { worker: "w" });
    await client.nack(job.id, 2, "card declined again");
    expect(await client.requeue(job.id, dead.attempt)).toMatchObject({ status: "dead", attempt: 2, attemptBase: 1 });
  });
});
