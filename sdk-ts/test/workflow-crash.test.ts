// Crash tests: keeld is killed (TerminateProcess on Windows, SIGKILL
// elsewhere) while a workflow runs, and restarted on the same data
// directory. The workflow must continue from its first unfinished step.

import { afterEach, describe, expect, inject, it } from "vitest";
import { defineWorkflow, KeelClient, Worker } from "../src/index.js";
import { freshQueue, startKeeld, waitFor, type Node } from "./keeld.js";

const nodes: Node[] = [];
const workers: Worker[] = [];
afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.stop()));
  // The same data dir may back several node processes; delete it once.
  const last = nodes.splice(0);
  for (const n of last.slice(0, -1)) await n.kill();
  await last.at(-1)?.stop();
});

async function start(dataDir?: string): Promise<{ node: Node; client: KeelClient }> {
  const node = await startKeeld(inject("keeldPath"), dataDir === undefined ? {} : { dataDir });
  nodes.push(node);
  return { node, client: new KeelClient({ urls: [node.url] }) };
}

function work(client: KeelClient, queue: string, fn: () => unknown): void {
  const w = new Worker(client, { queue, waitMs: 500, leaseMs: 300, onError: () => {} });
  w.handle(fn).start();
  workers.push(w);
}

async function completed(client: KeelClient, id: string) {
  return waitFor(async () => {
    const w = await client.getWorkflow(id);
    return w.status === "completed" ? w : undefined;
  });
}

describe("a workflow across a keeld kill", () => {
  it("continues from the step that was running when the node died", async () => {
    const a = freshQueue("crash-a");
    const b = freshQueue("crash-b");
    const def = defineWorkflow("crash-mid-step", [
      { kind: "task", name: "a", queue: a },
      { kind: "task", name: "b", queue: b },
    ]);
    let { node, client } = await start();
    let ranA = 0;
    work(client, a, () => ++ranA);
    const { workflow } = await client.startWorkflow(def, {});
    await waitFor(async () => ((await client.getWorkflow(workflow.id)).currentStep === 1 ? true : undefined));
    await workers.pop()!.stop();

    // Step b is leased by a "worker" that never acks, then the node dies.
    const [leased] = await client.lease(b, { worker: "doomed", leaseMs: 300 });
    expect(leased?.id).toBe(`${workflow.id}-s1`);
    await node.kill();

    ({ node, client } = await start(node.dataDir));
    const after = await client.getWorkflow(workflow.id);
    expect(after).toMatchObject({ status: "running", currentStep: 1 });
    expect(after.steps.map((s) => s.status)).toEqual(["done", "running"]);

    let ranB = 0;
    work(client, b, () => ++ranB);
    const done = await completed(client, workflow.id);
    expect(ranA).toBe(1); // step a is not run again
    expect(ranB).toBe(1);
    expect(done.history.map((h) => h.kind)).toContain("lease_expired");
  });

  it("fires a sleep timer that came due while the node was down", async () => {
    const q = freshQueue("crash-after-sleep");
    const def = defineWorkflow("crash-mid-sleep", [
      { kind: "sleep", ms: 800 },
      { kind: "task", name: "after", queue: q },
    ]);
    let { node, client } = await start();
    const { workflow } = await client.startWorkflow(def, {});
    await node.kill();
    await new Promise((r) => setTimeout(r, 1000)); // fire_at passes while down

    ({ node, client } = await start(node.dataDir));
    let ran = 0;
    work(client, q, () => ++ran);
    const done = await completed(client, workflow.id);
    const sleep = done.steps[0]!;
    expect(sleep.fireAt! - sleep.startedAt!).toBe(800);
    expect(sleep.finishedAt!).toBeGreaterThanOrEqual(sleep.fireAt!);
    expect(ran).toBe(1);
  });
});
