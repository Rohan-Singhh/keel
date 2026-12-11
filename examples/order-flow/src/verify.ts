// The checker: compares what was ordered with what the workflows say and
// with the side effects in the effects file.

import type { KeelClient, Workflow } from "@keel/sdk";
import { readEffects, type EffectsReport } from "./effects.js";
import { EXPECTED_EFFECTS } from "./order.js";
import type { OrderRecord } from "./orders.js";

export interface VerifyReport {
  /** Orders whose startWorkflow succeeded. */
  submitted: number;
  /** Workflow completed and all four effects recorded. */
  completed: number;
  /** Workflow compensated, and the charge and the refund recorded. */
  compensated: number;
  /** Submitted orders that are neither: the sum of the four counts below. */
  lost: number;
  /** Effect keys recorded more than once: side effects that happened twice. */
  duplicated: number;
  unfinished: number; // still running when the wait ended
  failed: number; // workflow failed
  missingWorkflows: number; // the node does not know the workflow
  missingEffects: number; // finished, but an expected effect is not in the file
  /** Leases that expired before their worker acked (a worker died or stalled). */
  redeliveries: number;
  /** Lines in the effects file that are not a whole effect. */
  badLines: number;
}

/** What the tally needs from a workflow. */
export interface WorkflowSummary {
  status: string;
  lease_expired: number;
}

export function summarize(w: Workflow): WorkflowSummary {
  return { status: w.status, lease_expired: w.history.filter((h) => h.kind === "lease_expired").length };
}

/** Pure arithmetic over orders, workflow summaries and the effects file. */
export function tally(
  orders: OrderRecord[],
  workflows: Map<string, WorkflowSummary | undefined>,
  effects: EffectsReport,
): VerifyReport {
  const byOrder = new Map<string, Set<string>>();
  for (const e of effects.effects) {
    const set = byOrder.get(e.orderId) ?? new Set<string>();
    set.add(e.effect);
    byOrder.set(e.orderId, set);
  }
  const r: VerifyReport = {
    submitted: orders.length,
    completed: 0,
    compensated: 0,
    lost: 0,
    duplicated: effects.duplicatedKeys.length,
    unfinished: 0,
    failed: 0,
    missingWorkflows: 0,
    missingEffects: 0,
    redeliveries: 0,
    badLines: effects.badLines,
  };
  for (const o of orders) {
    const w = workflows.get(o.workflowId);
    if (w === undefined) {
      r.missingWorkflows++;
      continue;
    }
    r.redeliveries += w.lease_expired;
    const has = (names: readonly string[]) => names.every((n) => byOrder.get(o.orderId)?.has(n));
    if (w.status === "completed") {
      if (has(EXPECTED_EFFECTS.completed)) r.completed++;
      else r.missingEffects++;
    } else if (w.status === "compensated") {
      if (has(EXPECTED_EFFECTS.compensated)) r.compensated++;
      else r.missingEffects++;
    } else if (w.status === "failed") {
      r.failed++;
    } else {
      r.unfinished++;
    }
  }
  r.lost = r.unfinished + r.failed + r.missingWorkflows + r.missingEffects;
  return r;
}

/**
 * Waits up to waitMs for every submitted order's workflow to finish, then
 * tallies. Workflows already finished are not fetched again.
 */
export async function verify(client: KeelClient, orders: OrderRecord[], effectsPath: string, waitMs: number): Promise<VerifyReport> {
  const deadline = Date.now() + waitMs;
  const workflows = new Map<string, WorkflowSummary | undefined>();
  const final = new Set(["completed", "compensated", "failed"]);
  for (;;) {
    const open = orders.filter((o) => !final.has(workflows.get(o.workflowId)?.status ?? ""));
    await mapLimit(open, 16, async (o) => {
      workflows.set(o.workflowId, await client.getWorkflow(o.workflowId).then(summarize, () => undefined));
    });
    const stillOpen = orders.some((o) => !final.has(workflows.get(o.workflowId)?.status ?? ""));
    if (!stillOpen || Date.now() >= deadline) break;
    await new Promise((r) => setTimeout(r, 250));
  }
  return tally(orders, workflows, readEffects(effectsPath));
}

/** Runs fn over items, at most limit at a time. */
async function mapLimit<T>(items: T[], limit: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  const run = async (): Promise<void> => {
    while (next < items.length) await fn(items[next++]!);
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, run));
}
