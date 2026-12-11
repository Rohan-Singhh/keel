// The event stream turned into page state. Pure: no fetch, no timers, no
// React. The hook in useControlRoom.ts feeds it actions; the tests feed it
// the same actions by hand.
//
// The one rule that makes it correct: the stream has no history, it starts
// at "now". So on every (re)connect the page opens the stream FIRST, keeps
// the frames that arrive in `buffer`, then reads a snapshot (whose log index
// is `applied`), and only then applies the buffered frames newer than the
// snapshot. The log index is the identity of an event: a frame at or below
// `applied` is already in the state and is dropped.

import type { ChangeFrame, JobView, StepStatus, WorkflowStatus, WorkflowView } from "../api/types.ts";
import { describe, workflowLabel, type Tone } from "./describe.ts";

export type StreamState = "connecting" | "syncing" | "live" | "reconnecting";

export interface StepRow {
  name: string;
  status: StepStatus;
  /** Leases handed out for the step's job so far; 2 or more means retries. */
  attempt: number;
  lastError?: string;
}

export interface WorkflowRow {
  id: string;
  name: string;
  label: string; // the order id, for orders
  status: WorkflowStatus;
  currentStep: number;
  startedAt: number;
  error?: string;
  steps: StepRow[];
}

export interface FeedItem {
  index: number; // log index; also the React key
  at: number;
  text: string;
  tone: Tone;
}

export interface State {
  stream: StreamState;
  /** Highest log index already in this state. */
  applied: number;
  /** Frames that arrived while a snapshot was being read. */
  buffer: ChangeFrame[];
  workflows: Record<string, WorkflowRow>;
  /** Newest first. */
  feed: FeedItem[];
}

export type Action =
  | { type: "opened" } // the stream said ": connected"
  | { type: "closed" } // the stream ended or failed
  | { type: "resync"; index: number } // the node dropped frames we had not read
  | { type: "snapshot"; applied: number; workflows: WorkflowView[] }
  | { type: "frame"; frame: ChangeFrame };

/** Rows kept in memory; the page draws fewer. */
export const MAX_ROWS = 30;
/** Feed entries kept. */
export const MAX_FEED = 40;

export const initialState: State = { stream: "connecting", applied: 0, buffer: [], workflows: {}, feed: [] };

export function reducer(state: State, action: Action): State {
  switch (action.type) {
    case "opened":
      return { ...state, stream: "syncing", buffer: [] };

    case "closed":
      return { ...state, stream: "reconnecting", buffer: [] };

    case "resync": {
      const note: FeedItem = {
        index: action.index,
        at: Date.now(),
        text: "The page fell behind the node and skipped some events; re-reading state.",
        tone: "warn",
      };
      return { ...state, stream: "syncing", buffer: [], feed: [note, ...state.feed].slice(0, MAX_FEED) };
    }

    case "snapshot": {
      // Only a stream that is open and waiting for its snapshot can take
      // one. A late snapshot (the stream ended meanwhile, or a newer one
      // already applied) would claim "live" with frames missing.
      if (state.stream !== "syncing") return state;
      const workflows = { ...state.workflows };
      for (const view of action.workflows) workflows[view.id] = rowFromView(view, workflows[view.id]);
      let next: State = { ...state, stream: "live", buffer: [], workflows: trim(workflows), applied: Math.max(state.applied, action.applied) };
      for (const f of state.buffer) next = applyFrame(next, f);
      return next;
    }

    case "frame":
      if (state.stream === "syncing") return { ...state, buffer: [...state.buffer, action.frame] };
      if (state.stream !== "live") return state; // no stream we trust is open
      return applyFrame(state, action.frame);
  }
}

/** The newest n workflows, newest first. */
export function visibleWorkflows(state: State, n = 8): WorkflowRow[] {
  return Object.values(state.workflows)
    .toSorted((a, b) => b.startedAt - a.startedAt || b.id.localeCompare(a.id))
    .slice(0, n);
}

function applyFrame(state: State, f: ChangeFrame): State {
  if (f.index <= state.applied) return state; // dedupe: already applied

  // A frame carries each changed workflow as it is AFTER the event, and a
  // job's attempt is an absolute number, so applying a frame twice would
  // be harmless too. Nothing here adds one to anything.
  let workflows = state.workflows;
  if (f.workflows?.length || f.job || f.jobs?.length || f.dead?.length) {
    workflows = { ...workflows };
    for (const view of f.workflows ?? []) workflows[view.id] = rowFromView(view, workflows[view.id]);
    for (const j of [...(f.job ? [f.job] : []), ...(f.jobs ?? []), ...(f.dead ?? [])]) noteAttempt(workflows, j);
    workflows = trim(workflows);
  }

  let feed = state.feed;
  const d = describe(f);
  if (d !== null) feed = [{ index: f.index, at: f.at, ...d }, ...feed].slice(0, MAX_FEED);

  return { ...state, applied: f.index, workflows, feed };
}

/**
 * A row from a workflow view. Frames carry no history, so attempts come
 * from the history when the view has one (a snapshot), otherwise from the
 * row the page already had.
 */
function rowFromView(view: WorkflowView, prev: WorkflowRow | undefined): WorkflowRow {
  const steps: StepRow[] = view.steps.map((s, i) => {
    const old = prev?.steps[i];
    const row: StepRow = { name: s.name ?? s.kind, status: s.status, attempt: old?.attempt ?? 0 };
    if (old?.lastError !== undefined) row.lastError = old.lastError;
    return row;
  });
  for (const h of view.history ?? []) {
    const st = h.step === undefined || h.undo ? undefined : steps[h.step];
    if (st === undefined) continue;
    if (h.kind === "attempt_started" && h.attempt !== undefined) st.attempt = Math.max(st.attempt, h.attempt);
    if (h.kind === "attempt_failed" && h.error !== undefined) st.lastError = h.error;
  }
  const row: WorkflowRow = {
    id: view.id,
    name: view.name,
    // Frames carry no input; keep a label read from a snapshot's input.
    label: view.input === undefined && prev !== undefined ? prev.label : workflowLabel(view),
    status: view.status,
    currentStep: view.current_step,
    startedAt: view.started_at,
    steps,
  };
  if (view.error !== undefined) row.error = view.error;
  return row;
}

/** Copies a step job's attempt and last error onto its row (undo jobs are not the step's attempts). */
function noteAttempt(workflows: Record<string, WorkflowRow>, j: JobView): void {
  if (j.workflow_id === undefined || j.step === undefined || j.compensation) return;
  const row = workflows[j.workflow_id];
  const step = row?.steps[j.step];
  if (row === undefined || step === undefined) return;
  const next: StepRow = { ...step, attempt: Math.max(step.attempt, j.attempt) };
  if (j.last_error !== undefined) next.lastError = j.last_error;
  workflows[j.workflow_id] = { ...row, steps: row.steps.map((s, i) => (i === j.step ? next : s)) };
}

/** Keeps the MAX_ROWS newest workflows. */
function trim(workflows: Record<string, WorkflowRow>): Record<string, WorkflowRow> {
  const rows = Object.values(workflows);
  if (rows.length <= MAX_ROWS) return workflows;
  const keep = rows.toSorted((a, b) => b.startedAt - a.startedAt || b.id.localeCompare(a.id)).slice(0, MAX_ROWS);
  return Object.fromEntries(keep.map((r) => [r.id, r]));
}
