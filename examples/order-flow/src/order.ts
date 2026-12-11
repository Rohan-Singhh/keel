// The order workflow: charge, reserve stock, send the email, book the
// courier. If a step fails for good, the charge is refunded.

import { defineWorkflow } from "@keel/sdk";

/** Queue names, one per step plus the refund. */
export const QUEUES = {
  charge: "order.charge",
  reserve: "order.reserve",
  email: "order.email",
  courier: "order.courier",
  refund: "order.refund",
} as const;

export const orderWorkflow = defineWorkflow("order", [
  { kind: "task", name: "charge", queue: QUEUES.charge, maxAttempts: 5, compensateQueue: QUEUES.refund },
  // Few attempts: "out of stock" will not fix itself, and the demo should
  // show the refund within seconds.
  { kind: "task", name: "reserve", queue: QUEUES.reserve, maxAttempts: 3 },
  { kind: "task", name: "email", queue: QUEUES.email, maxAttempts: 5 },
  { kind: "task", name: "courier", queue: QUEUES.courier, maxAttempts: 5 },
]);

/** The workflow input. Each step also receives every earlier step's result. */
export interface OrderInput {
  orderId: string;
  item: string;
  amount: number; // cents
  /** Make the reserve step fail, to show the refund. */
  outOfStock?: boolean;
}

/** The effects every finished order must have left in the effects file. */
export const EXPECTED_EFFECTS = {
  completed: ["charge", "reserve", "email", "courier"],
  compensated: ["charge", "refund"],
} as const;
