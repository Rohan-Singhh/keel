// What each step does. A handler records its side effect in the effects
// file under the delivery's idempotency key, then returns a result. A
// redelivery (the worker died before its ack landed) finds the key and
// skips the effect, but returns the same result, so the workflow carries on
// exactly as if the first delivery had been acked.

import type { Delivery } from "@keel/sdk";
import type { EffectsLedger } from "./effects.js";
import { QUEUES, type OrderInput } from "./order.js";

export interface HandlerOptions {
  /**
   * Pretend each step takes this long after its side effect (writing the
   * receipt, say), so the shop page can show it moving. The pause comes
   * after the effect on purpose: a worker killed mid-step has then usually
   * done the effect but not acked, which is exactly the case the
   * idempotency key exists for, and what the end-to-end test needs to hit.
   */
  workMs: number;
}

/** What every order step receives: the order plus earlier steps' results. */
export type Payload = OrderInput & Record<string, unknown>;
export type OrderHandler = (d: Delivery<Payload>) => Promise<unknown>;

type QueueName = (typeof QUEUES)[keyof typeof QUEUES];

/** One handler per queue of the order workflow. */
export function makeHandlers(ledger: EffectsLedger, opts: HandlerOptions): Record<QueueName, OrderHandler> {
  const step =
    (effect: string, result: (o: Payload) => unknown, check?: (o: Payload) => void): OrderHandler =>
    async (d) => {
      check?.(d.payload);
      ledger.apply({ key: d.idempotencyKey, effect, orderId: d.payload.orderId });
      if (opts.workMs > 0) await new Promise((r) => setTimeout(r, opts.workMs));
      return result(d.payload);
    };

  // An undo job runs for a failed charge step too: "failed" means the
  // charge was never acked, not that it never happened. So the refund
  // looks for the charge's effect first (its key is the refund's key
  // without ":compensate") and refunds only what was charged.
  const refundEffect = step("refund", (o) => ({ refundId: `rf_${o.orderId}` }));
  const refund: OrderHandler = async (d) => {
    const chargeKey = d.idempotencyKey.replace(/:compensate$/, "");
    if (!ledger.has(chargeKey)) return { refunded: false };
    return refundEffect(d);
  };

  return {
    [QUEUES.charge]: step("charge", (o) => ({ chargeId: `ch_${o.orderId}` })),
    [QUEUES.reserve]: step(
      "reserve",
      (o) => ({ reservationId: `rs_${o.orderId}` }),
      (o) => {
        if (o.outOfStock) throw new Error("out of stock");
      },
    ),
    [QUEUES.email]: step("email", () => ({ emailed: true })),
    [QUEUES.courier]: step("courier", (o) => ({ trackingId: `tr_${o.orderId}` })),
    [QUEUES.refund]: refund,
  };
}
