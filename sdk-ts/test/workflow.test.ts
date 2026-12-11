import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { inject } from "vitest";
import { defineWorkflow, KeelClient, KeelError, Worker, type Delivery } from "../src/index.js";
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

function quietWorker<P>(queue: string, fn: (d: Delivery<P>) => unknown) {
  const errors: unknown[] = [];
  const worker = new Worker<P>(client, { queue, waitMs: 1000, leaseMs: 2000, onError: (e) => errors.push(e) });
  worker.handle(fn);
  worker.start();
  return { worker, errors };
}

async function workflowIn(id: string, status: string) {
  return waitFor(async () => {
    const w = await client.getWorkflow(id);
    return w.status === status ? w : undefined;
  });
}

describe("defineWorkflow", () => {
  it("packages a name and steps", () => {
    const def = defineWorkflow("order", [
      { kind: "task", name: "charge", queue: "pay", compensateQueue: "refund", maxAttempts: 3 },
      { kind: "sleep", ms: 100 },
    ]);
    expect(def.name).toBe("order");
    expect(def.steps).toHaveLength(2);
    expect(Object.isFrozen(def)).toBe(true);
  });

  it("rejects a malformed definition at once", () => {
    expect(() => defineWorkflow("", [{ kind: "sleep", ms: 1 }])).toThrow(/name/);
    expect(() => defineWorkflow("x", [])).toThrow(/step/);
    expect(() => defineWorkflow("x", [{ kind: "task", name: "a", queue: "" }])).toThrow(/queue/);
    expect(() => defineWorkflow("x", [{ kind: "task", name: "", queue: "q" }])).toThrow(/name/);
    expect(() => defineWorkflow("x", [{ kind: "sleep", ms: 0 }])).toThrow(/ms/);
    expect(() => defineWorkflow("x", [{ kind: "jump" } as never])).toThrow(/kind/);
  });
});

describe("workflows", () => {
  it("starts, reads back and deduplicates a workflow", async () => {
    const q = freshQueue("wf-start");
    const def = defineWorkflow("start-test", [{ kind: "task", name: "only", queue: q }]);
    const key = `k-${Date.now()}`;
    const first = await client.startWorkflow(def, { orderId: 1 }, { idempotencyKey: key });
    expect(first.duplicate).toBe(false);
    expect(first.workflow).toMatchObject({ name: "start-test", status: "running", currentStep: 0, input: { orderId: 1 } });
    expect(first.workflow.steps[0]).toMatchObject({ index: 0, kind: "task", queue: q, status: "running", jobId: `${first.workflow.id}-s0` });

    const again = await client.startWorkflow(def, { orderId: 2 }, { idempotencyKey: key });
    expect(again).toMatchObject({ duplicate: true, workflow: { id: first.workflow.id, input: { orderId: 1 } } });

    const job = await client.get(`${first.workflow.id}-s0`);
    expect(job).toMatchObject({ workflowId: first.workflow.id, step: 0, idempotencyKey: `${first.workflow.id}:0` });

    const err = await client.getWorkflow("no-such-workflow").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(KeelError);
    expect(err).toMatchObject({ status: 404, code: "not_found" });
  });

  it("finds a workflow by name and idempotency key, or answers undefined", async () => {
    const q = freshQueue("wf-find");
    const def = defineWorkflow("find-test", [{ kind: "task", name: "only", queue: q }]);
    const key = `k-${Date.now()}`;
    expect(await client.findWorkflow(def.name, key)).toBeUndefined();
    const { workflow } = await client.startWorkflow(def, { orderId: 1 }, { idempotencyKey: key });
    const found = await client.findWorkflow(def.name, key);
    expect(found).toMatchObject({ id: workflow.id, name: "find-test", idempotencyKey: key, input: { orderId: 1 } });
    expect(await client.findWorkflow("another-name", key)).toBeUndefined();
  });

  it("runs every step in order, carrying results forward, through a sleep", async () => {
    const pay = freshQueue("wf-pay");
    const mail = freshQueue("wf-mail");
    const def = defineWorkflow("run-test", [
      { kind: "task", name: "charge", queue: pay },
      { kind: "sleep", ms: 50 },
      { kind: "task", name: "email", queue: mail },
    ]);
    const seen: Delivery[] = [];
    const a = quietWorker<{ orderId: number }>(pay, (d) => {
      seen.push(d);
      return { chargeId: `ch-${d.payload.orderId}` };
    });
    const b = quietWorker(mail, (d) => {
      seen.push(d);
      return { sent: true };
    });
    try {
      const { workflow } = await client.startWorkflow(def, { orderId: 7 });
      const done = await workflowIn(workflow.id, "completed");
      expect(done.output).toEqual({ orderId: 7, chargeId: "ch-7", sent: true });
      expect(done.currentStep).toBe(3);
      expect(seen.map((d) => d.idempotencyKey)).toEqual([`${workflow.id}:0`, `${workflow.id}:2`]);
      expect(seen[1]?.payload).toEqual({ orderId: 7, chargeId: "ch-7" });
      const sleep = done.steps[1]!;
      expect(sleep.fireAt! - sleep.startedAt!).toBe(50);
      expect(done.history.map((h) => h.kind)).toEqual([
        "workflow_started", "step_started", "attempt_started", "step_done", "timer_set", "timer_fired",
        "step_started", "attempt_started", "step_done", "workflow_completed",
      ]);
      expect([...a.errors, ...b.errors]).toEqual([]);
    } finally {
      await a.worker.stop();
      await b.worker.stop();
    }
  });

  it("refunds the charge when a later step fails for good", async () => {
    const pay = freshQueue("wf-pay");
    const stock = freshQueue("wf-stock");
    const refund = freshQueue("wf-refund");
    const def = defineWorkflow("undo-test", [
      { kind: "task", name: "charge", queue: pay, compensateQueue: refund },
      { kind: "task", name: "reserve", queue: stock, maxAttempts: 2 },
    ]);
    const refunds: unknown[] = [];
    const workers = [
      quietWorker(pay, () => ({ chargeId: "ch-1" })),
      quietWorker(stock, () => {
        throw new Error("out of stock");
      }),
      quietWorker(refund, (d) => {
        refunds.push(d.payload);
        return { refunded: true };
      }),
    ];
    try {
      const { workflow } = await client.startWorkflow(def, { orderId: 9 });
      const w = await workflowIn(workflow.id, "compensated");
      expect(w.error).toBe("step 1 (reserve) failed: out of stock");
      expect(w.steps.map((s) => s.status)).toEqual(["compensated", "failed"]);
      expect(refunds).toEqual([{ orderId: 9, chargeId: "ch-1" }]);
      const kinds = w.history.map((h) => h.kind);
      expect(kinds.filter((k) => k === "attempt_failed")).toHaveLength(1); // one retry, then dead
      const order = ["step_failed", "compensation_started", "compensation_done", "workflow_compensated"].map((k) => kinds.indexOf(k));
      expect(order.every((i, n) => i >= 0 && (n === 0 || i > order[n - 1]!))).toBe(true);
    } finally {
      await Promise.all(workers.map((w) => w.worker.stop()));
    }
  });
});
