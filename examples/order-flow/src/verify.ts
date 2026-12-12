// The checker: compares what was ordered with what the workflows say and
// with the side effects in the effects file.

import { KeelError, type KeelClient, type Workflow } from "@keel/sdk";
import { readEffects, type EffectsReport } from "./effects.js";
import { EXPECTED_EFFECTS, orderWorkflow } from "./order.js";
import type { OrderRecord } from "./orders.js";

export interface VerifyReport {
  /** Orders the shop wrote down (each before its first start attempt). */
  placed: number;
  /**
   * Placed orders whose workflow exists on the node: confirmed by the
   * start's answer, or found by idempotency key when the answer was lost.
   * The counts below are about these.
   */
  submitted: number;
  /**
   * Placed orders whose start never reached the log: no answer within the
   * retry window, and no workflow under their key when the checker ran.
   * The customer was told the order failed; nothing ran. Not lost.
   */
  failedSubmits: number;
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
  /** Effect lines for an order id that is not in the orders file, or whose start never happened. */
  strayEffects: number;
  /** Leases that expired before their worker acked (a worker died or stalled). */
  redeliveries: number;
  /** Lines in the effects file that are not a whole effect. */
  badLines: number;
  /**
   * Orders refunded (workflow compensated) that were not placed out of
   * stock. Not lost: a step that exhausts its attempts (workers killed
   * mid-step, say) fails for good and the order is refunded, which is the
   * engine doing its job. But an in-stock order was not delivered, so a
   * run reports it rather than hiding it among the out-of-stock refunds.
   */
  unexpectedRefunds: number;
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
  /** Unconfirmed orders whose lookup by key kept failing: unknown, so counted as missing (lost), never dropped. */
  lookupFailed: ReadonlySet<string> = new Set(),
): VerifyReport {
  // How many times each effect happened for each order, whatever its key:
  // a second charge under a different key is still a second charge.
  const counts = new Map<string, Map<string, number>>();
  for (const e of effects.effects) {
    const perOrder = counts.get(e.orderId) ?? new Map<string, number>();
    perOrder.set(e.effect, (perOrder.get(e.effect) ?? 0) + 1);
    counts.set(e.orderId, perOrder);
  }
  const started = orders.filter((o) => o.workflowId !== undefined || lookupFailed.has(o.orderId));
  const r: VerifyReport = {
    placed: orders.length,
    submitted: started.length,
    failedSubmits: orders.length - started.length,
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
    unexpectedRefunds: 0,
  };
  const known = new Set(started.map((o) => o.orderId));
  for (const [orderId, perOrder] of counts) {
    if (!known.has(orderId)) for (const n of perOrder.values()) r.strayEffects += n;
  }

  for (const o of started) {
    const have = counts.get(o.orderId) ?? new Map<string, number>();
    const w = o.workflowId === undefined ? undefined : workflows.get(o.workflowId);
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
    if (w.status === "compensated" && !o.outOfStock) r.unexpectedRefunds++;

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

/** What the checker needs from a client (tests pass a fake node). */
export type CheckClient = Pick<KeelClient, "getWorkflow" | "findWorkflow">;

/**
 * Looks up, by idempotency key, the workflow of every order whose start
 * was never answered; then waits up to waitMs for every submitted order's
 * workflow to finish, and tallies. Workflows already finished are not
 * fetched again.
 */
export async function verify(client: CheckClient, placed: OrderRecord[], effectsPath: string, waitMs: number): Promise<VerifyReport> {
  const deadline = Date.now() + waitMs;
  const { orders, lookupFailed } = await resolveUnconfirmed((key) => client.findWorkflow(orderWorkflow.name, key), placed);
  const ids = orders.flatMap((o) => (o.workflowId === undefined ? [] : [o.workflowId]));
  const workflows = new Map<string, WorkflowSummary | undefined>();
  const final = new Set(["completed", "compensated", "failed"]);
  for (;;) {
    const open = ids.filter((id) => !final.has(workflows.get(id)?.status ?? ""));
    await mapLimit(open, 16, async (id) => {
      const s = await fetchSummary((id) => client.getWorkflow(id), id);
      // A fetch that still failed must not wipe a status already seen.
      if (s !== undefined || !workflows.has(id)) workflows.set(id, s);
    });
    const stillOpen = ids.some((id) => !final.has(workflows.get(id)?.status ?? ""));
    if (!stillOpen || Date.now() >= deadline) break;
    await new Promise((r) => setTimeout(r, 250));
  }
  return tally(orders, workflows, readEffects(effectsPath), lookupFailed);
}

/**
 * Fills in the workflow id of orders whose start was never answered, by
 * looking the workflow up under the order id (its idempotency key). One
 * that is not found stays without a workflow: a failed submit. One whose
 * lookup keeps failing is reported in lookupFailed.
 */
export async function resolveUnconfirmed(
  find: (key: string) => Promise<Workflow | undefined>,
  orders: OrderRecord[],
  opts: { tries: number; gapMs: number } = { tries: 3, gapMs: 200 },
): Promise<{ orders: OrderRecord[]; lookupFailed: Set<string> }> {
  const out = orders.map((o) => ({ ...o }));
  const lookupFailed = new Set<string>();
  await mapLimit(
    out.filter((o) => o.workflowId === undefined),
    16,
    async (o) => {
      for (let attempt = 1; ; attempt++) {
        try {
          const w = await find(o.orderId);
          if (w !== undefined) o.workflowId = w.id;
          return;
        } catch {
          if (attempt >= opts.tries) {
            lookupFailed.add(o.orderId);
            return;
          }
          await new Promise((r) => setTimeout(r, opts.gapMs * attempt));
        }
      }
    },
  );
  return { orders: out, lookupFailed };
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
