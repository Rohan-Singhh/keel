// Placing an order = starting one order workflow.

import { randomBytes } from "node:crypto";
import { KeelError, type KeelClient } from "@keel/sdk";
import { orderWorkflow, type OrderInput } from "./order.js";
import type { OrderRecord, OrdersLog } from "./orders.js";

/** What placeOrder needs from a client (tests pass a fake node). */
export type StartClient = Pick<KeelClient, "startWorkflow">;

export interface PlaceOptions {
  outOfStock?: boolean;
  /**
   * How long to keep retrying a start that got no answer, or no leader.
   * Default 15 s: a failover takes about a second, and losing a majority
   * for a few seconds should not lose an order either.
   */
  retryForMs?: number;
  /** For tests: a clock and a sleep, so retries run in virtual time. */
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

export const PLACE_RETRY_MS = 15_000;

/**
 * No start attempt got an answer in time. The order is on record but
 * unconfirmed: its workflow may or may not exist.
 */
export class UnconfirmedOrderError extends Error {
  constructor(
    readonly orderId: string,
    cause: unknown,
  ) {
    super(`order ${orderId} not confirmed: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
    this.name = "UnconfirmedOrderError";
  }
}

const BACKOFF_FIRST_MS = 100;
const BACKOFF_MAX_MS = 2_000;

/**
 * Places one order: writes it down first, then starts its workflow and
 * confirms it. The order id is the workflow's idempotency key, so every
 * retry asks for the same workflow; a start that committed but lost its
 * answer returns the first workflow, never a second one.
 *
 * If no attempt gets an answer within retryForMs, it throws
 * UnconfirmedOrderError, and the order stays on record unconfirmed: the
 * start may still have happened (the outcome is unknown). The checker finds out by looking the workflow
 * up by key. (Stage 5 bug: the order was recorded only after an answer,
 * with three tries over 0.6 s, so a start whose answers were all lost ran
 * with no order on record.)
 */
export async function placeOrder(client: StartClient, log: OrdersLog, opts: PlaceOptions = {}): Promise<OrderRecord> {
  const now = opts.now ?? Date.now;
  const sleep = opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const orderId = `o-${Date.now().toString(36)}-${randomBytes(3).toString("hex")}`;
  const input: OrderInput = { orderId, item: "Keel mug", amount: 1800 };
  const rec: OrderRecord = { orderId, at: now() };
  if (opts.outOfStock) {
    input.outOfStock = true;
    rec.outOfStock = true;
  }
  log.intend(rec); // from here on the order exists, whatever the node answers

  const deadline = now() + (opts.retryForMs ?? PLACE_RETRY_MS);
  for (let attempt = 0; ; attempt++) {
    try {
      const { workflow } = await client.startWorkflow(orderWorkflow, input, { idempotencyKey: orderId });
      log.confirm(orderId, workflow.id);
      return { ...rec, workflowId: workflow.id };
    } catch (err) {
      if (!worthRetrying(err)) throw err;
      const wait = Math.min(BACKOFF_MAX_MS, BACKOFF_FIRST_MS * 2 ** attempt);
      if (now() + wait > deadline) throw new UnconfirmedOrderError(orderId, err);
      await sleep(wait);
    }
  }
}

/**
 * A network error, no leader, or an unknown outcome may go away; a request
 * the node rejected (400, for example) will not.
 */
function worthRetrying(err: unknown): boolean {
  if (!(err instanceof KeelError)) return true;
  return err.status >= 500 || err.status === 421;
}
