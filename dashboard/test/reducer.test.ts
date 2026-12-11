import { describe, expect, it } from "vitest";
import type { ChangeFrame, JobView, StepStatus, WorkflowStatus, WorkflowView } from "../src/api/types.ts";
import { initialState, MAX_FEED, MAX_ROWS, reducer, visibleWorkflows, type Action, type State } from "../src/state/reducer.ts";

// Builders: an order workflow with four steps, and frames around it.

const names = ["charge", "reserve", "email", "courier"];

function wf(id: string, status: WorkflowStatus, steps: StepStatus[], startedAt = 1, extra: Partial<WorkflowView> = {}): WorkflowView {
  return {
    id,
    name: "order",
    status,
    input: { orderId: `o-${id}` },
    current_step: Math.max(0, steps.indexOf("running")),
    steps: steps.map((s, index) => ({ index, kind: "task", name: names[index]!, queue: `order.${names[index]}`, status: s })),
    started_at: startedAt,
    ...extra,
  };
}

function job(workflow: string, step: number, attempt: number, extra: Partial<JobView> = {}): JobView {
  return { id: `${workflow}-s${step}`, queue: `order.${names[step]}`, status: "leased", attempt, workflow_id: workflow, step, ...extra };
}

function frame(index: number, type: string, extra: Partial<ChangeFrame> = {}): ChangeFrame {
  return { index, type, at: 1_700_000_000_000 + index, id: `e${index}`, ...extra };
}

const run = (s: State, ...actions: Action[]) => actions.reduce(reducer, s);
const live = (applied = 0): State => run(initialState, { type: "opened" }, { type: "snapshot", applied, workflows: [] });

describe("connecting and the snapshot", () => {
  it("buffers frames until the snapshot arrives", () => {
    const s = run(initialState, { type: "opened" }, { type: "frame", frame: frame(5, "workflow_started", { workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    expect(s.stream).toBe("syncing");
    expect(s.buffer).toHaveLength(1);
    expect(s.workflows).toEqual({});
    expect(s.feed).toEqual([]);
  });

  it("applies only the buffered frames newer than the snapshot, then goes live", () => {
    const started = wf("A", "running", ["running", "pending", "pending", "pending"]);
    const acked = wf("A", "running", ["done", "running", "pending", "pending"]);
    const s = run(
      initialState,
      { type: "opened" },
      { type: "frame", frame: frame(4, "workflow_started", { workflows: [started] }) }, // already in the snapshot
      { type: "frame", frame: frame(5, "job_acked", { job: job("A", 0, 1, { status: "done" }), workflows: [acked] }) },
      { type: "snapshot", applied: 4, workflows: [started] },
    );
    expect(s.stream).toBe("live");
    expect(s.buffer).toEqual([]);
    expect(s.applied).toBe(5);
    expect(s.workflows.A!.steps.map((st) => st.status)).toEqual(["done", "running", "pending", "pending"]);
    expect(s.feed.map((f) => f.index)).toEqual([5]); // frame 4 was in the snapshot: not news
  });

  // Review fix (stage 4): frames leave the workflow's input out.
  it("keeps the label a snapshot read from the input when frames carry none", () => {
    const { input: _input, ...framed } = wf("A", "running", ["done", "running", "pending", "pending"]);
    const s = run(
      initialState,
      { type: "opened" },
      { type: "snapshot", applied: 4, workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] },
      { type: "frame", frame: frame(5, "job_acked", { workflows: [framed] }) },
    );
    expect(s.workflows.A!.label).toBe("o-A");
  });

  it("takes attempts and the last error from a snapshot's history", () => {
    const view = wf("A", "running", ["done", "running", "pending", "pending"], 1, {
      history: [
        { at: 1, kind: "attempt_started", step: 0, attempt: 1 },
        { at: 2, kind: "attempt_started", step: 1, attempt: 1 },
        { at: 3, kind: "attempt_failed", step: 1, attempt: 1, error: "out of stock" },
        { at: 4, kind: "attempt_started", step: 1, attempt: 2 },
        { at: 5, kind: "attempt_started", step: 0, undo: true, attempt: 7 }, // an undo job's attempt is not the step's
      ],
    });
    const s = run(initialState, { type: "opened" }, { type: "snapshot", applied: 9, workflows: [view] });
    expect(s.workflows.A!.steps.map((st) => st.attempt)).toEqual([1, 2, 0, 0]);
    expect(s.workflows.A!.steps[1]!.lastError).toBe("out of stock");
    expect(s.workflows.A!.label).toBe("o-A");
  });
});

describe("live frames", () => {
  it("drops a frame it has already applied (dedupe by log index)", () => {
    const s1 = run(live(10), { type: "frame", frame: frame(11, "workflow_started", { workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    const s2 = run(s1, { type: "frame", frame: frame(11, "workflow_started", { workflows: [wf("A", "failed", ["failed", "pending", "pending", "pending"])] }) });
    const s3 = run(s2, { type: "frame", frame: frame(7, "job_acked") });
    expect(s3).toBe(s1);
  });

  it("updates status and steps from the frame and attempts from its jobs", () => {
    let s = run(live(), { type: "frame", frame: frame(1, "workflow_started", { workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    s = run(s, { type: "frame", frame: frame(2, "lease_requested", { queue: "order.charge", jobs: [job("A", 0, 1, { worker: "w1" })], workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    s = run(s, { type: "frame", frame: frame(3, "job_nacked", { job: job("A", 0, 1, { status: "pending", last_error: "card declined" }), workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    expect(s.workflows.A!.steps[0]).toMatchObject({ status: "running", attempt: 1, lastError: "card declined" });
    s = run(s, { type: "frame", frame: frame(4, "lease_requested", { jobs: [job("A", 0, 2)], workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    s = run(s, { type: "frame", frame: frame(5, "job_acked", { job: job("A", 0, 2, { status: "done" }), workflows: [wf("A", "running", ["done", "running", "pending", "pending"])] }) });
    expect(s.workflows.A!.steps.map((st) => [st.status, st.attempt])).toEqual([
      ["done", 2],
      ["running", 0],
      ["pending", 0],
      ["pending", 0],
    ]);
    expect(s.applied).toBe(5);
  });

  it("does not count an undo job's attempts as the step's", () => {
    let s = run(live(), { type: "frame", frame: frame(1, "workflow_started", { workflows: [wf("A", "compensating", ["compensating", "failed", "pending", "pending"])] }) });
    s = run(s, { type: "frame", frame: frame(2, "lease_requested", { jobs: [job("A", 0, 3, { id: "A-c0", compensation: true })] }) });
    expect(s.workflows.A!.steps[0]!.attempt).toBe(0);
  });

  it("adds a workflow it has not seen, and keeps only the newest rows", () => {
    let s = live();
    for (let i = 1; i <= MAX_ROWS + 5; i++) {
      s = run(s, { type: "frame", frame: frame(i, "workflow_started", { workflows: [wf(`W${i}`, "running", ["running", "pending", "pending", "pending"], i)] }) });
    }
    expect(Object.keys(s.workflows)).toHaveLength(MAX_ROWS);
    expect(s.workflows.W1).toBeUndefined();
    expect(visibleWorkflows(s, 3).map((w) => w.id)).toEqual([`W${MAX_ROWS + 5}`, `W${MAX_ROWS + 4}`, `W${MAX_ROWS + 3}`]);
  });
});

describe("the feed", () => {
  it("is newest first, capped, and leaves out heartbeats and empty leases", () => {
    let s = live();
    s = run(s, { type: "frame", frame: frame(1, "job_heartbeat", { job: job("A", 0, 1) }) });
    s = run(s, { type: "frame", frame: frame(2, "lease_requested", { queue: "order.charge" }) });
    expect(s.feed).toEqual([]);
    expect(s.applied).toBe(2); // left out of the feed, still applied
    for (let i = 3; i < 3 + MAX_FEED + 10; i++) s = run(s, { type: "frame", frame: frame(i, "job_submitted", { job: { id: `j${i}`, queue: "email", status: "pending", attempt: 0 } }) });
    expect(s.feed).toHaveLength(MAX_FEED);
    expect(s.feed[0]!.index).toBe(2 + MAX_FEED + 10);
  });
});

describe("resync and reconnect", () => {
  it("goes back to buffering on resync, says so in the feed, and catches up with the next snapshot", () => {
    let s = run(live(3), { type: "resync", index: 50 });
    expect(s.stream).toBe("syncing");
    expect(s.feed[0]!.text).toMatch(/fell behind/i);
    s = run(s, { type: "frame", frame: frame(52, "workflow_started", { workflows: [wf("B", "running", ["running", "pending", "pending", "pending"], 2)] }) });
    s = run(s, { type: "snapshot", applied: 51, workflows: [wf("A", "completed", ["done", "done", "done", "done"])] });
    expect(s.stream).toBe("live");
    expect(Object.keys(s.workflows).sort()).toEqual(["A", "B"]);
    expect(s.applied).toBe(52);
  });

  it("marks the stream reconnecting when it ends, and keeps what it knows", () => {
    const before = run(live(3), { type: "frame", frame: frame(4, "workflow_started", { workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] }) });
    const s = run(before, { type: "closed" });
    expect(s.stream).toBe("reconnecting");
    expect(s.workflows).toBe(before.workflows);
    expect(s.applied).toBe(4);
    // Frames arriving before the next stream opens are not trusted.
    expect(run(s, { type: "frame", frame: frame(5, "job_acked") }).applied).toBe(4);
  });

  // Review fix (stage 4): a snapshot read for a stream that has since ended
  // must not claim the page is live; frames after it would be missed.
  it("ignores a snapshot that arrives after the stream ended", () => {
    const s = run(initialState, { type: "opened" }, { type: "closed" }, { type: "snapshot", applied: 9, workflows: [wf("A", "running", ["running", "pending", "pending", "pending"])] });
    expect(s.stream).toBe("reconnecting");
    expect(s.applied).toBe(0);
    expect(s.workflows).toEqual({});
  });

  it("ignores a snapshot while already live", () => {
    const before = live(3);
    expect(run(before, { type: "snapshot", applied: 9, workflows: [] })).toBe(before);
  });
});
