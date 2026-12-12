// One event-stream frame in words, for the event feed. Pure.

import type { ChangeFrame, JobView, WorkflowView } from "../api/types.ts";

/**
 * The colour of an entry's dot in the log: info (grey), motion (amber: a
 * step started), good (navy: done), warn (amber: a retry or a refusal),
 * bad (red: failed for good).
 */
export type Tone = "info" | "motion" | "good" | "warn" | "bad";

export interface Description {
  text: string;
  tone: Tone;
}

/**
 * "o-1" for an order, else a short id. Event-stream frames leave the input
 * out (it can be large), so the idempotency key is the fallback: the shop
 * starts each order with its order id as the key.
 */
export function workflowLabel(w: Pick<WorkflowView, "id" | "input" | "idempotency_key">): string {
  const input = w.input as { orderId?: unknown } | null | undefined;
  if (typeof input?.orderId === "string") return input.orderId;
  return w.idempotency_key ?? w.id.slice(0, 8);
}

/**
 * Describes a frame, or returns null for frames that change nothing worth
 * reading: heartbeats (a lease got longer) and lease requests that handed
 * out no job. Those still count as applied; they are just not news.
 */
export function describe(f: ChangeFrame): Description | null {
  if (f.error !== undefined) return { text: `${f.type} refused: ${f.error}`, tone: "warn" };

  switch (f.type) {
    case "workflow_started": {
      const w = f.workflows?.[0];
      if (w === undefined) return { text: "Workflow started", tone: "info" };
      if (f.duplicate) return { text: `Order ${workflowLabel(w)} placed again (same key, same workflow)`, tone: "info" };
      return { text: w.name === "order" ? `Order ${workflowLabel(w)} placed` : `Workflow ${w.name} started`, tone: "info" };
    }
    case "job_submitted":
      return f.job ? { text: `Job submitted to ${f.job.queue}${f.duplicate ? " (duplicate key)" : ""}`, tone: "info" } : null;
    case "lease_requested": {
      const buried = (f.dead ?? []).map((j) => stepText(f, j, "failed for good (lease expired)"));
      const leased = (f.jobs ?? []).map((j) => stepText(f, j, j.attempt > 1 ? `started, try ${j.attempt}` : "started"));
      if (buried.length > 0) return { text: buried.join("; "), tone: "bad" };
      if (leased.length === 0) return null;
      return { text: leased.length === 1 ? leased[0]! : `${leased.length} jobs started from ${f.queue ?? "a queue"}`, tone: "motion" };
    }
    case "job_acked":
      return f.job ? { text: stepText(f, f.job, f.job.compensation ? "undone" : "done"), tone: "good" } : null;
    case "job_nacked": {
      if (!f.job) return null;
      const why = f.job.last_error ? ` (${f.job.last_error})` : "";
      if (f.job.status === "dead") return { text: stepText(f, f.job, `failed for good${why}`), tone: "bad" };
      return { text: stepText(f, f.job, `failed${why}, will retry`), tone: "warn" };
    }
    case "job_requeued":
      return f.job ? { text: stepText(f, f.job, "requeued from the dead-letter list"), tone: "info" } : null;
    case "timers_fire":
      return { text: "Timer fired", tone: "info" };
    case "job_heartbeat":
      return null;
    default:
      return { text: f.type, tone: "info" };
  }
}

/** "charge done, o-1" for a step job; "job done in email" for a plain one. */
function stepText(f: ChangeFrame, j: JobView, what: string): string {
  const w = f.workflows?.find((x) => x.id === j.workflow_id);
  if (j.workflow_id === undefined || j.step === undefined) return `Job ${what} in ${j.queue}`;
  const name = w?.steps[j.step]?.name ?? `step ${j.step}`;
  return `${name} ${what}, ${w ? workflowLabel(w) : j.workflow_id.slice(0, 8)}`;
}
