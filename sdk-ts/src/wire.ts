// The node's JSON shapes (snake_case) and the conversion to SDK types.

import type { Job, JobStatus, Stats } from "./types.js";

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
}

export interface WireStats {
  queues: Record<string, Record<JobStatus, number>>;
  dead: number;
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
  return job;
}

export function toStats(w: WireStats): Stats {
  return { queues: w.queues, dead: w.dead, appliedIndex: w.applied_index, lastIndex: w.last_index };
}
