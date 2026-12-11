// The checker: compares what was ordered with what the workflows say and
// with the side effects in the effects file.

import { KeelError, type KeelClient, type Workflow } from "@keel/sdk";
import { readEffects, type EffectsReport } from "./effects.js";
import { EXPECTED_EFFECTS } from "./order.js";
import type { OrderRecord } from "./orders.js";

export interface VerifyReport {
  /** Orders whose startWorkflow succeeded. */
  submitted: number;
  /** Workflow completed, and exactly the four effects recorded, once each. */
  completed: number;
  /**
   * Workflow compensated, and exactly: charge and refund once each, or
   * neither (the charge never happened, so there was nothing to refund);
   * reserve, email and courier at most once each (steps without an undo
   * may have done their effect before failing for good).
   */
  compensated: number;
  /** Submitted orders that did not end well: the sum of the four counts below. */
  lost: number;
  /**
   * Effect lines beyond the ones the order should have: the same effect
   * twice for one order (whatever its key), or an effect its final status
   * rules out (a refund on a completed order). Side effects that should not
   * have happened.
   */
  duplicated: number;
  unfinished: number; // still running when the wait ended
  failed: number; // workflow failed
  missingWorkflows: number; // the node does not know the workflow
  missingEffects: number; // finished, but an expected effect is not in the file
  /** Finished orders with every expected effect but also extra ones (counted in duplicated). Neither completed nor lost. */
  extraEffects: number;
  /** Effect lines for an order id that is not in the orders file. */
  strayEffects: number;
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

/** How many times one effect may appear for an order: at least min, at most max. */
interface Range {
  min: number;
  max: number;
}

/**
 * The effect counts a finished order may have (effect name to range), or
 * undefined while it is not finished.
 *
 * - completed: each of the four effects exactly once.
 * - compensated: charge and refund exactly once each, or neither (the
 *   charge step failed before charging, so the refund found nothing to
 *   undo). Reserve, email and courier at most once each: those steps have
 *   no undo, and a step that recorded its effect and then lost every lease
 *   goes dead and starts compensation with its effect still in the file.
 *   (Review fix, stage 4: requiring zero of them was a false alarm.)
 */
function expectedCounts(status: string, have: Map<string, number>): Record<string, Range> | undefined {
  const exactly = (n: number): Range => ({ min: n, max: n });
  if (status === "completed") return Object.fromEntries(EXPECTED_EFFECTS.completed.map((n) => [n, exactly(1)]));
  if (status !== "compensated") return undefined;
  const charged = have.has("charge") || have.has("refund");
  const want: Record<string, Range> = Object.fromEntries(EXPECTED_EFFECTS.compensated.map((n) => [n, exactly(charged ? 1 : 0)]));
  for (const n of EXPECTED_EFFECTS.completed) want[n] ??= { min: 0, max: 1 };
  return want;
}

/** Pure arithmetic over orders, workflow summaries and the effects file. */
export function tally(
  orders: OrderRecord[],
  workflows: Map<string, WorkflowSummary | undefined>,
  effects: EffectsReport,
): VerifyReport {
  // How many times each effect happened for each order, whatever its key:
  // a second charge under a different key is still a second charge.
  const counts = new Map<string, Map<string, number>>();
  for (const e of effects.effects) {
    const perOrder = counts.get(e.orderId) ?? new Map<string, number>();
    perOrder.set(e.effect, (perOrder.get(e.effect) ?? 0) + 1);
    counts.set(e.orderId, perOrder);
  }
  const r: VerifyReport = {
    submitted: orders.length,
    completed: 0,
    compensated: 0,
    lost: 0,
    duplicated: 0,
    unfinished: 0,
    failed: 0,
    missingWorkflows: 0,
    missingEffects: 0,
    extraEffects: 0,
    strayEffects: 0,
    redeliveries: 0,
    badLines: effects.badLines,
  };
  const known = new Set(orders.map((o) => o.orderId));
  for (const [orderId, perOrder] of counts) {
    if (!known.has(orderId)) for (const n of perOrder.values()) r.strayEffects += n;
  }

  for (const o of orders) {
    const have = counts.get(o.orderId) ?? new Map<string, number>();
    const w = workflows.get(o.workflowId);
    const want = w === undefined ? undefined : expectedCounts(w.status, have);

    if (w === undefined || want === undefined) {
      // Not finished (or unknown): which effects belong is not settled yet,
      // but the same effect twice is a duplicate either way.
      for (const n of have.values()) r.duplicated += n - 1;
      if (w === undefined) r.missingWorkflows++;
      else if (w.status === "failed") r.failed++;
      else r.unfinished++;
      r.redeliveries += w?.lease_expired ?? 0;
      continue;
    }
    r.redeliveries += w.lease_expired;

    let missing = 0;
    let extra = 0;
    for (const [name, range] of Object.entries(want)) if ((have.get(name) ?? 0) < range.min) missing++;
    for (const [name, n] of have) extra += Math.max(0, n - (want[name]?.max ?? 0));
    r.duplicated += extra;
    if (missing > 0) r.missingEffects++;
    else if (extra > 0) r.extraEffects++;
    else if (w.status === "completed") r.completed++;
    else r.compensated++;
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
      const s = await fetchSummary((id) => client.getWorkflow(id), o.workflowId);
      // A fetch that still failed must not wipe a status already seen.
      if (s !== undefined || !workflows.has(o.workflowId)) workflows.set(o.workflowId, s);
    });
    const stillOpen = orders.some((o) => !final.has(workflows.get(o.workflowId)?.status ?? ""));
    if (!stillOpen || Date.now() >= deadline) break;
    await new Promise((r) => setTimeout(r, 250));
  }
  return tally(orders, workflows, readEffects(effectsPath));
}

/**
 * One workflow's summary, or undefined when the node does not know it. A
 * passing failure (a dropped connection, a node restarting) is retried a
 * few times first, so it is not counted as a lost order; only a "not
 * found", or failing every try, answers undefined.
 */
export async function fetchSummary(
  get: (id: string) => Promise<Workflow>,
  id: string,
  opts: { tries: number; gapMs: number } = { tries: 3, gapMs: 200 },
): Promise<WorkflowSummary | undefined> {
  for (let attempt = 1; ; attempt++) {
    try {
      return summarize(await get(id));
    } catch (err) {
      if (err instanceof KeelError && err.code === "not_found") return undefined;
      if (attempt >= opts.tries) return undefined;
      await new Promise((r) => setTimeout(r, opts.gapMs * attempt));
    }
  }
}

/** Runs fn over items, at most limit at a time. */
async function mapLimit<T>(items: T[], limit: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  const run = async (): Promise<void> => {
    while (next < items.length) await fn(items[next++]!);
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, run));
}
