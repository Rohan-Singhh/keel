// The node's JSON shapes (snake_case) and the conversion to SDK types.

import type {
  HistoryEntry,
  Job,
  JobStatus,
  Stats,
  StepDef,
  StepStatus,
  Workflow,
  WorkflowStatus,
  WorkflowStep,
} from "./types.js";

export interface WireJob {
  id: string;
  queue: string;
  payload: unknown;
  idempotency_key?: string;
  status: JobStatus;
  attempt: number;
  max_attempts: number;
  attempt_base?: number;
  available_at: number;
  lease_until?: number;
  worker?: string;
  last_error?: string;
  result?: unknown;
  submitted_at: number;
  completed_at?: number;
  workflow_id?: string;
  step?: number;
  compensation?: boolean;
}

export interface WireStats {
  queues: Record<string, Record<JobStatus, number>>;
  dead: number;
  workflows: Record<WorkflowStatus, number>;
  applied_index: number;
  last_index: number;
}

export function toJob<P>(w: WireJob): Job<P> {
  const job: Job<P> = {
    id: w.id,
    queue: w.queue,
    payload: w.payload as P,
    status: w.status,
    attempt: w.attempt,
    maxAttempts: w.max_attempts,
    attemptBase: w.attempt_base ?? 0,
    availableAt: w.available_at,
    submittedAt: w.submitted_at,
  };
  // Optional fields are copied only when present, so a job never carries
  // keys whose value is undefined.
  if (w.idempotency_key !== undefined) job.idempotencyKey = w.idempotency_key;
  if (w.lease_until !== undefined) job.leaseUntil = w.lease_until;
  if (w.worker !== undefined) job.worker = w.worker;
  if (w.last_error !== undefined) job.lastError = w.last_error;
  if (w.result !== undefined) job.result = w.result;
  if (w.completed_at !== undefined) job.completedAt = w.completed_at;
  if (w.workflow_id !== undefined) job.workflowId = w.workflow_id;
  if (w.step !== undefined) job.step = w.step;
  if (w.compensation !== undefined) job.compensation = w.compensation;
  return job;
}

export function toStats(w: WireStats): Stats {
  return { queues: w.queues, dead: w.dead, workflows: w.workflows, appliedIndex: w.applied_index, lastIndex: w.last_index };
}

export interface WireStep {
  index: number;
  kind: "task" | "sleep";
  name?: string;
  queue?: string;
  max_attempts?: number;
  compensate_queue?: string;
  ms?: number;
  status: StepStatus;
  job_id?: string;
  compensation_job_id?: string;
  input?: unknown;
  result?: unknown;
  fire_at?: number;
  started_at?: number;
  finished_at?: number;
}

export interface WireHistoryEntry {
  at: number;
  kind: string;
  step?: number;
  undo?: boolean;
  attempt?: number;
  worker?: string;
  error?: string;
}

export interface WireWorkflow {
  id: string;
  name: string;
  idempotency_key?: string;
  status: WorkflowStatus;
  input: unknown;
  output?: unknown;
  error?: string;
  current_step: number;
  steps: WireStep[];
  history?: WireHistoryEntry[];
  started_at: number;
  finished_at?: number;
}

/** The body of POST /v1/workflows for one step. */
export function stepToWire(s: StepDef): Record<string, unknown> {
  return s.kind === "task"
    ? { kind: "task", name: s.name, queue: s.queue, max_attempts: s.maxAttempts, compensate_queue: s.compensateQueue }
    : { kind: "sleep", ms: s.ms, name: s.name };
}

export function toWorkflow<I>(w: WireWorkflow): Workflow<I> {
  const wf: Workflow<I> = {
    id: w.id,
    name: w.name,
    status: w.status,
    input: w.input as I,
    currentStep: w.current_step,
    steps: w.steps.map(toStep),
    history: (w.history ?? []).map(toHistory),
    startedAt: w.started_at,
  };
  if (w.idempotency_key !== undefined) wf.idempotencyKey = w.idempotency_key;
  if (w.output !== undefined) wf.output = w.output;
  if (w.error !== undefined) wf.error = w.error;
  if (w.finished_at !== undefined) wf.finishedAt = w.finished_at;
  return wf;
}

function toStep(s: WireStep): WorkflowStep {
  const step: WorkflowStep = { index: s.index, kind: s.kind, status: s.status };
  if (s.name !== undefined) step.name = s.name;
  if (s.queue !== undefined) step.queue = s.queue;
  if (s.max_attempts !== undefined) step.maxAttempts = s.max_attempts;
  if (s.compensate_queue !== undefined) step.compensateQueue = s.compensate_queue;
  if (s.ms !== undefined) step.ms = s.ms;
  if (s.job_id !== undefined) step.jobId = s.job_id;
  if (s.compensation_job_id !== undefined) step.compensationJobId = s.compensation_job_id;
  if (s.input !== undefined) step.input = s.input;
  if (s.result !== undefined) step.result = s.result;
  if (s.fire_at !== undefined) step.fireAt = s.fire_at;
  if (s.started_at !== undefined) step.startedAt = s.started_at;
  if (s.finished_at !== undefined) step.finishedAt = s.finished_at;
  return step;
}

function toHistory(h: WireHistoryEntry): HistoryEntry {
  const e: HistoryEntry = { at: h.at, kind: h.kind, undo: h.undo ?? false };
  if (h.step !== undefined) e.step = h.step;
  if (h.attempt !== undefined) e.attempt = h.attempt;
  if (h.worker !== undefined) e.worker = h.worker;
  if (h.error !== undefined) e.error = h.error;
  return e;
}
