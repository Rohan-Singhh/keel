import { describe as group, expect, it } from "vitest";
import type { ChangeFrame } from "../src/api/types.ts";
import { describe } from "../src/state/describe.ts";

const f = (type: string, extra: Partial<ChangeFrame> = {}): ChangeFrame => ({ index: 1, type, at: 0, id: "x", ...extra });
const order = { id: "W", name: "order", status: "running" as const, input: { orderId: "o-1" }, current_step: 0, steps: [], started_at: 0 };
const step = (n: number, attempt: number, extra = {}) => ({ id: `W-s${n}`, queue: "order.charge", status: "leased" as const, attempt, workflow_id: "W", step: n, ...extra });

group("describe", () => {
  it("names the order and the step, in words", () => {
    expect(describe(f("workflow_started", { workflows: [order] }))).toEqual({ text: "Order o-1 placed", tone: "info" });
    expect(describe(f("job_acked", { job: step(0, 1, { status: "done" }), workflows: [{ ...order, steps: [{ index: 0, kind: "task", name: "charge", status: "done" }] }] }))).toEqual({
      text: "charge done, o-1",
      tone: "good",
    });
    expect(describe(f("lease_requested", { jobs: [step(0, 2, { worker: "w-9" })], workflows: [{ ...order, steps: [{ index: 0, kind: "task", name: "charge", status: "running" }] }] }))).toEqual({
      text: "charge started, try 2, o-1",
      tone: "motion", // amber in the log: the step is in motion
    });
  });

  // Review fix (stage 4): frames no longer carry the workflow's input, so
  // the label falls back to the idempotency key (the shop uses the order id).
  it("labels a frame's workflow by its idempotency key when the input is left out", () => {
    const { input: _input, ...framed } = order;
    expect(describe(f("workflow_started", { workflows: [{ ...framed, idempotency_key: "o-7" }] }))).toEqual({ text: "Order o-7 placed", tone: "info" });
    expect(describe(f("workflow_started", { workflows: [{ ...framed, id: "abcdef123456" }] }))).toEqual({ text: "Order abcdef12 placed", tone: "info" });
  });

  it("says when a step will be retried and when it is dead", () => {
    const wfs = [{ ...order, steps: [{ index: 0, kind: "task" as const, name: "reserve", status: "running" as const }] }];
    expect(describe(f("job_nacked", { job: step(0, 1, { status: "pending", last_error: "out of stock" }), workflows: wfs }))).toEqual({
      text: "reserve failed (out of stock), will retry, o-1",
      tone: "warn",
    });
    expect(describe(f("job_nacked", { job: step(0, 3, { status: "dead", last_error: "out of stock" }), workflows: wfs }))).toEqual({
      text: "reserve failed for good (out of stock), o-1",
      tone: "bad",
    });
  });

  it("describes plain jobs, refused events, and leaves out noise", () => {
    expect(describe(f("job_submitted", { job: { id: "j", queue: "email", status: "pending", attempt: 0 } }))).toEqual({ text: "Job submitted to email", tone: "info" });
    expect(describe(f("job_acked", { error: "store: lease lost" }))).toEqual({ text: "job_acked refused: store: lease lost", tone: "warn" });
    expect(describe(f("job_heartbeat", { job: step(0, 1) }))).toBeNull();
    expect(describe(f("lease_requested", { queue: "q" }))).toBeNull();
  });

  it("shows compensation as an undo", () => {
    const wfs = [{ ...order, status: "compensating" as const, steps: [{ index: 0, kind: "task" as const, name: "charge", status: "compensating" as const }] }];
    expect(describe(f("job_acked", { job: step(0, 1, { id: "W-c0", compensation: true, status: "done" }), workflows: wfs }))).toEqual({
      text: "charge undone, o-1",
      tone: "good",
    });
  });
});
