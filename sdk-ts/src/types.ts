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
  appliedIndex: number;
  lastIndex: number;
}
