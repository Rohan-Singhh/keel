import { describe, expect, it } from "vitest";
import type { Effect } from "../src/effects.js";
import { tally } from "../src/verify.js";

const eff = (orderId: string, ...effects: string[]): Effect[] =>
  effects.map((effect, i) => ({ key: `${orderId}:${i}`, effect, orderId, at: 0 }));

describe("tally", () => {
  it("counts completed, compensated, lost and duplicated", () => {
    const orders = ["a", "b", "c", "d", "e", "f"].map((id) => ({ orderId: id, workflowId: `w-${id}`, at: 0 }));
    const statuses = new Map<string, { status: string; lease_expired: number } | undefined>([
      ["w-a", { status: "completed", lease_expired: 1 }],
      ["w-b", { status: "compensated", lease_expired: 0 }],
      ["w-c", { status: "running", lease_expired: 0 }],
      ["w-d", { status: "failed", lease_expired: 0 }],
      ["w-e", { status: "completed", lease_expired: 2 }], // but an effect is missing
      ["w-f", undefined], // the node does not know it
    ]);
    const effects = [
      ...eff("a", "charge", "reserve", "email", "courier"),
      ...eff("b", "charge", "refund"),
      ...eff("e", "charge", "reserve", "email"),
    ];
    const report = tally(orders, statuses, { effects, duplicatedKeys: ["x:0"], badLines: 0 });
    expect(report).toEqual({
      submitted: 6,
      completed: 1,
      compensated: 1,
      lost: 4,
      duplicated: 1,
      unfinished: 1,
      failed: 1,
      missingWorkflows: 1,
      missingEffects: 1,
      redeliveries: 3,
      badLines: 0,
    });
  });
});
