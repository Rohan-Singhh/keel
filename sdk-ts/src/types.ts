// Shapes the SDK hands to callers. Field names are camelCase here and
// snake_case on the wire; wire.ts converts.

export type JobStatus = "pending" | "leased" | "done" | "dead";

/** A job as the node reports it. Times are Unix milliseconds. */
export interface Job<P = unknown> {
  id: string;
  queue: string;
  payload: P;
  idempotencyKey?: string;
  status: JobStatus;
  /** Leases handed out so far. Also the lease token for ack/nack/heartbeat. */
  attempt: number;
  maxAttempts: number;
  /**
   * `attempt` at the last requeue (0 if never requeued). Attempts left:
   * maxAttempts - (attempt - attemptBase). Requeue raises this instead of
   * resetting `attempt`, so a lease token is never reused.
   */
  attemptBase: number;
  availableAt: number;
  /**
   * While leased: when the lease runs out. A "leased" job with leaseUntil in
   * the past has an expired lease; the node acts on that at the next lease
   * request for its queue.
   */
  leaseUntil?: number;
  worker?: string;
  lastError?: string;
  result?: unknown;
  submittedAt: number;
  completedAt?: number;
  /** Set on jobs a workflow created: the workflow, the step index, and whether this is the step's undo job. */
  workflowId?: string;
  step?: number;
  compensation?: boolean;
}

export interface SubmitOptions {
  /** Unique per queue. A second submit with the same key returns the first job. */
  idempotencyKey?: string;
  /** Attempts before the job goes to the dead-letter list. Node default: 5. */
  maxAttempts?: number;
  /** Wait this long before the first attempt. */
  delayMs?: number;
}

export interface SubmitResult<P = unknown> {
  job: Job<P>;
  /** True when the idempotency key was already used: `job` is the first job. */
  duplicate: boolean;
}

export interface LeaseOptions {
  worker: string;
  /** Most jobs to take (1-100). Default 1. */
  max?: number;
  /** Lease length. Default 30 s on the node. */
  leaseMs?: number;
  /** Long poll: wait up to this long (max 30 s) for a job. Default 0. */
  waitMs?: number;
  signal?: AbortSignal;
}

export interface Stats {
  queues: Record<string, Record<JobStatus, number>>;
  dead: number;
  workflows: Record<WorkflowStatus, number>;
  appliedIndex: number;
  lastIndex: number;
}

// Workflows (stage 3).

/** A step that runs as a job in `queue`. */
export interface TaskStep {
  kind: "task";
  name: string;
  queue: string;
  /** Attempts before the step fails for good. Node default: 5. */
  maxAttempts?: number;
  /** If a later step fails for good, an undo job for this step runs here. */
  compensateQueue?: string;
}

/** A durable timer: the workflow waits `ms` milliseconds, across restarts. */
export interface SleepStep {
  kind: "sleep";
  ms: number;
  name?: string;
}

export type StepDef = TaskStep | SleepStep;

/** A named, ordered list of steps. Make one with defineWorkflow(). */
export interface WorkflowDef {
  readonly name: string;
  readonly steps: readonly StepDef[];
}

export type WorkflowStatus = "running" | "completed" | "failed" | "compensating" | "compensated";

export type StepStatus =
  | "pending"
  | "running"
  | "sleeping"
  | "done"
  | "failed"
  | "compensating"
  | "compensated"
  | "compensation_failed";

/** One step of a running workflow: its definition plus what happened to it. Times are Unix ms. */
export interface WorkflowStep {
  index: number;
  kind: "task" | "sleep";
  name?: string;
  queue?: string;
  maxAttempts?: number;
  compensateQueue?: string;
  ms?: number;
  status: StepStatus;
  jobId?: string;
  compensationJobId?: string;
  /** The payload the step received: the workflow input plus every earlier result. */
  input?: unknown;
  result?: unknown;
  fireAt?: number;
  startedAt?: number;
  finishedAt?: number;
}

/** One thing that happened to a workflow (step started, attempt failed, timer fired, ...). */
export interface HistoryEntry {
  at: number;
  kind: string;
  /** Absent for entries about the workflow as a whole. */
  step?: number;
  /** About the step's undo job. */
  undo: boolean;
  attempt?: number;
  worker?: string;
  error?: string;
}

export interface Workflow<I = unknown> {
  id: string;
  name: string;
  idempotencyKey?: string;
  status: WorkflowStatus;
  input: I;
  /** Once completed: the last step's payload merged with its result. */
  output?: unknown;
  error?: string;
  /** The step running or sleeping now; steps.length once completed. */
  currentStep: number;
  steps: WorkflowStep[];
  history: HistoryEntry[];
  startedAt: number;
  finishedAt?: number;
}

export interface StartWorkflowOptions {
  /** Unique per workflow name. A second start with the same key returns the first workflow. */
  idempotencyKey?: string;
}

export interface StartWorkflowResult<I = unknown> {
  workflow: Workflow<I>;
  /** True when the idempotency key was already used: `workflow` is the first one. */
  duplicate: boolean;
}
