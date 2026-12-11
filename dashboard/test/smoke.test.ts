// Smoke test: the page's own client code (SSE reader, snapshot, reducer)
// against a real keeld. No browser and no order app: the order list is
// empty at connect (the shop base points nowhere), and a workflow started
// afterwards must appear from the stream alone, step by step.

import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, inject, it } from "vitest";
import { keelApi, shopApi } from "../src/api/http.ts";
import { readEventStream } from "../src/api/sse.ts";
import type { ChangeFrame } from "../src/api/types.ts";
import { initialState, reducer, type Action, type State } from "../src/state/reducer.ts";
import { loadSnapshot } from "../src/state/snapshot.ts";

let node: ChildProcess;
let url = "";
const dataDir = mkdtempSync(join(tmpdir(), "dashboard-smoke-"));

beforeAll(async () => {
  node = spawn(inject("keeldPath"), ["-addr", "127.0.0.1:0", "-data", dataDir, "-nosync", "-retry-base", "10ms", "-retry-cap", "20ms"], { stdio: ["ignore", "pipe", "pipe"] });
  url = await new Promise<string>((resolve, reject) => {
    let out = "";
    node.stdout!.on("data", (d: Buffer) => {
      out += d.toString();
      const m = /keeld listening on (\S+)/.exec(out);
      if (m) resolve(m[1]!);
    });
    node.once("exit", (code) => reject(new Error(`keeld exited ${code}: ${out}`)));
  });
});

afterAll(async () => {
  if (node.exitCode === null) {
    const exited = new Promise((r) => node.once("exit", r));
    node.kill();
    await exited;
  }
  rmSync(dataDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
});

async function post(path: string, body: object): Promise<any> {
  const res = await fetch(url + path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  return res.json();
}

async function until(check: () => boolean, what: string): Promise<void> {
  const end = Date.now() + 10_000;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

describe("against a real keeld", () => {
  it("connects, reads a snapshot, and follows a workflow from the stream", async () => {
    // A job submitted before the page connects: in the snapshot's index, not in the feed.
    await post("/v1/jobs", { queue: "email", payload: {} });

    const keel = keelApi(url);
    const shop = shopApi("http://127.0.0.1:9"); // nothing listens: the order list starts empty
    let state: State = initialState;
    const dispatch = (a: Action) => (state = reducer(state, a));
    const stop = new AbortController();
    const done = readEventStream(
      keel.eventsUrl,
      (m) => {
        if (m.kind === "comment" && m.text === "connected") {
          dispatch({ type: "opened" });
          void loadSnapshot(keel, shop, stop.signal).then((s) => dispatch({ type: "snapshot", ...s }));
        } else if (m.kind === "event" && m.event === "message") {
          dispatch({ type: "frame", frame: JSON.parse(m.data) as ChangeFrame });
        }
      },
      stop.signal,
    );

    await until(() => state.stream === "live", "the stream to go live");
    expect(state.applied).toBe(1);
    expect(state.feed).toEqual([]);

    const { workflow } = await post("/v1/workflows", {
      name: "order",
      steps: [{ kind: "task", name: "charge", queue: "pay" }, { kind: "task", name: "email", queue: "mail" }],
      input: { orderId: "o-smoke" },
      idempotency_key: "o-smoke", // as the shop does; frames carry the key, not the input
    });
    // Fail the charge once, then succeed: the retry must show as attempt 2.
    let lease = await post("/v1/queues/pay/lease", { worker: "w1", max: 1, lease_ms: 5000 });
    await post(`/v1/jobs/${lease.jobs[0].id}/nack`, { attempt: 1, error: "card declined" });
    lease = await post("/v1/queues/pay/lease", { worker: "w1", max: 1, lease_ms: 5000, wait_ms: 2000 });
    await post(`/v1/jobs/${lease.jobs[0].id}/ack`, { attempt: 2, result: { chargeId: "c1" } });

    await until(() => state.workflows[workflow.id]?.steps[1]?.status === "running", "the email step to start");
    const row = state.workflows[workflow.id]!;
    expect(row.label).toBe("o-smoke");
    expect(row.steps[0]).toMatchObject({ name: "charge", status: "done", attempt: 2, lastError: "card declined" });
    expect(state.feed[0]!.text).toBe("charge done, o-smoke");

    stop.abort();
    await done;
  });
});
