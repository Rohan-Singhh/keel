// Placing an order = starting one order workflow.

import { randomBytes } from "node:crypto";
import type { KeelClient } from "@keel/sdk";
import { orderWorkflow, type OrderInput } from "./order.js";
import type { OrderRecord, OrdersLog } from "./orders.js";

/**
 * Starts an order workflow and records the order as submitted. The order id
 * is the workflow's idempotency key, so retrying a start whose answer was
 * lost cannot create a second workflow: the node returns the first one.
 */
export async function placeOrder(client: KeelClient, log: OrdersLog, opts: { outOfStock?: boolean } = {}): Promise<OrderRecord> {
  const orderId = `o-${Date.now().toString(36)}-${randomBytes(3).toString("hex")}`;
  const input: OrderInput = { orderId, item: "Keel mug", amount: 1800 };
  if (opts.outOfStock) input.outOfStock = true;
  let lastError: unknown;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const { workflow } = await client.startWorkflow(orderWorkflow, input, { idempotencyKey: orderId });
      const rec: OrderRecord = { orderId, workflowId: workflow.id, at: Date.now() };
      if (opts.outOfStock) rec.outOfStock = true;
      log.add(rec);
      return rec;
    } catch (err) {
      lastError = err;
      await new Promise((r) => setTimeout(r, 100 * attempt));
    }
  }
  throw lastError;
}
