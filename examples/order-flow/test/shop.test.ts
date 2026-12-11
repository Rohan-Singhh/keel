// placeOrder under an unknown outcome. Stage 5 found the bug: a start the
// node committed, whose answer was lost when the leader died, was retried
// three times over 0.6 s and then dropped without a trace. The workflow
// ran anyway, and its effects looked like effects of an order nobody
// placed. Now the order is recorded before the first attempt, and the
// retries last long enough to ride out a failover.

import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { KeelError, type KeelClient, type Workflow } from "@keel/sdk";
import { describe, expect, it } from "vitest";
import { OrdersLog } from "../src/orders.js";
import { placeOrder, type StartClient } from "../src/shop.js";
import { verify } from "../src/verify.js";

function tempDir(): string {
  return mkdtempSync(join(tmpdir(), "order-flow-shop-"));
}

/**
 * A fake node that keeps workflows by idempotency key. `answer(n)` decides
 * what call n (1, 2, ...) sees AFTER the node has committed the start:
 * "ok", or an error thrown instead of the answer (the answer was lost).
 * `commits(n)` says whether call n reaches the log at all.
 */
function fakeNode(opts: { answer: (n: number) => "ok" | Error; commits?: (n: number) => boolean }) {
  const byKey = new Map<string, Workflow>();
  let calls = 0;
  const keysSeen: string[] = [];
  let seenAtFirstCall: ReturnType<OrdersLog["all"]> | undefined;
  const client = {
    async startWorkflow(def: { name: string }, input: object, o: { idempotencyKey?: string } = {}) {
      calls++;
      const key = o.idempotencyKey!;
      keysSeen.push(key);
      const existing = byKey.get(key);
      const committed = (opts.commits ?? (() => true))(calls);
      let wf = existing;
      if (wf === undefined && committed) {
        wf = { id: `wf-${byKey.size + 1}`, name: def.name, idempotencyKey: key, status: "completed", input, history: [] } as unknown as Workflow;
        byKey.set(key, wf);
      }
      const a = opts.answer(calls);
      if (a instanceof Error) throw a;
      if (wf === undefined) throw new Error("fake: answered ok without committing");
      return { workflow: wf, duplicate: existing !== undefined };
    },
    async getWorkflow(id: string) {
      for (const w of byKey.values()) if (w.id === id) return w;
      throw new KeelError(404, "not_found", "workflow not found");
    },
    async findWorkflow(name: string, key: string) {
      const w = byKey.get(key);
      return w !== undefined && w.name === name ? w : undefined;
    },
  };
  return {
    client,
    byKey,
    keysSeen,
    calls: () => calls,
    watch(log: OrdersLog) {
      const start = client.startWorkflow.bind(client);
      client.startWorkflow = async (...args) => {
        seenAtFirstCall ??= log.all();
        return start(...args);
      };
    },
    seenAtFirstCall: () => seenAtFirstCall,
  };
}

// Virtual time: sleeping moves the clock, so a 15 s retry window runs at once.
function virtualClock() {
  let now = 1_000_000;
  return { now: () => now, sleep: async (ms: number) => void (now += ms), elapsed: () => now - 1_000_000 };
}

const lost = () => new Error("fetch failed"); // the connection dropped after the request was sent

describe("placeOrder", () => {
  it("records the order before the first start attempt", async () => {
    const log = new OrdersLog(join(tempDir(), "orders.jsonl"));
    const node = fakeNode({ answer: () => "ok" });
    node.watch(log);
    const rec = await placeOrder(node.client as StartClient, log);
    const before = node.seenAtFirstCall()!;
    expect(before).toHaveLength(1);
    expect(before[0]).toMatchObject({ orderId: rec.orderId });
    expect(before[0]!.workflowId).toBeUndefined();
    expect(log.all()).toEqual([{ ...rec }]);
    expect(rec.workflowId).toBe("wf-1");
  });

  it("confirms a start that committed but lost its first answer, without a second workflow", async () => {
    const log = new OrdersLog(join(tempDir(), "orders.jsonl"));
    const clock = virtualClock();
    const node = fakeNode({ answer: (n) => (n === 1 ? lost() : "ok") });
    const rec = await placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now });
    expect(node.calls()).toBe(2);
    expect(new Set(node.keysSeen)).toEqual(new Set([rec.orderId])); // same key every time
    expect(node.byKey.size).toBe(1);
    expect(log.all()).toEqual([expect.objectContaining({ orderId: rec.orderId, workflowId: "wf-1" })]);
  });

  it("keeps trying through a failover far longer than 0.6 s", async () => {
    const log = new OrdersLog(join(tempDir(), "orders.jsonl"));
    const clock = virtualClock();
    // No leader for the first 3 s of virtual time.
    const node = fakeNode({
      answer: () => (clock.elapsed() < 3000 ? new KeelError(503, "no_leader", "no leader") : "ok"),
      commits: () => clock.elapsed() >= 3000,
    });
    const rec = await placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now });
    expect(rec.workflowId).toBe("wf-1");
    expect(clock.elapsed()).toBeGreaterThanOrEqual(3000);
  });

  it("gives up after retryForMs but leaves the order on record for the checker", async () => {
    const log = new OrdersLog(join(tempDir(), "orders.jsonl"));
    const clock = virtualClock();
    const node = fakeNode({ answer: lost });
    await expect(placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now, retryForMs: 15_000 })).rejects.toThrow(
      /fetch failed/,
    );
    expect(clock.elapsed()).toBeGreaterThan(10_000);
    expect(clock.elapsed()).toBeLessThanOrEqual(15_000);
    const [o] = log.all();
    expect(o).toBeDefined();
    expect(o!.workflowId).toBeUndefined();
  });

  it("does not retry an answer that cannot change", async () => {
    const log = new OrdersLog(join(tempDir(), "orders.jsonl"));
    const clock = virtualClock();
    const node = fakeNode({ answer: () => new KeelError(400, "bad_request", "steps are malformed"), commits: () => false });
    await expect(placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now })).rejects.toThrow(/malformed/);
    expect(node.calls()).toBe(1);
  });
});

describe("the stage 5 bug, end to end with a fake node", () => {
  const effectsOf = (orderId: string, wf: string) =>
    ["charge", "reserve", "email", "courier"]
      .map((effect, i) => JSON.stringify({ key: `${wf}:${i}`, effect, orderId, at: 0 }))
      .join("\n") + "\n";

  it("counts a committed start whose every answer was lost as an order, not as stray effects", async () => {
    const dir = tempDir();
    const log = new OrdersLog(join(dir, "orders.jsonl"));
    const clock = virtualClock();
    // The node commits on the first call, then every answer is lost.
    const node = fakeNode({ answer: lost });
    await expect(placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now })).rejects.toThrow();
    const [o] = log.all();
    // The workflow ran and did its four effects.
    const effects = join(dir, "effects.jsonl");
    writeFileSync(effects, effectsOf(o!.orderId, "wf-1"));

    const r = await verify(node.client as unknown as KeelClient, new OrdersLog(log.path).all(), effects, 0);
    expect(r).toMatchObject({ placed: 1, submitted: 1, completed: 1, lost: 0, duplicated: 0, strayEffects: 0, failedSubmits: 0 });
  });

  it("reports a start that never reached the log as a failed submit, not as lost", async () => {
    const dir = tempDir();
    const log = new OrdersLog(join(dir, "orders.jsonl"));
    const clock = virtualClock();
    const node = fakeNode({ answer: () => new KeelError(503, "no_leader", "no leader"), commits: () => false });
    await expect(placeOrder(node.client as StartClient, log, { sleep: clock.sleep, now: clock.now })).rejects.toThrow();
    const r = await verify(node.client as unknown as KeelClient, log.all(), join(dir, "effects.jsonl"), 0);
    expect(r).toMatchObject({ placed: 1, submitted: 0, failedSubmits: 1, lost: 0, duplicated: 0, strayEffects: 0 });
  });
});
