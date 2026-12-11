import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { EffectsLedger, readEffects } from "../src/effects.js";
import { makeHandlers, type Payload } from "../src/handlers.js";
import { QUEUES, type OrderInput } from "../src/order.js";

function setup() {
  const path = join(mkdtempSync(join(tmpdir(), "order-flow-handlers-")), "effects.jsonl");
  return { path, handlers: makeHandlers(new EffectsLedger(path), { workMs: 0 }) };
}

const order: OrderInput = { orderId: "o1", item: "Keel mug", amount: 1800 };
const delivery = (key: string, payload: Payload = order as Payload) => ({ id: "j", queue: "q", attempt: 1, idempotencyKey: key, payload });

describe("order handlers", () => {
  it("record one effect per step and return results the next steps use", async () => {
    const { path, handlers } = setup();
    expect(await handlers[QUEUES.charge](delivery("w:0"))).toEqual({ chargeId: "ch_o1" });
    expect(await handlers[QUEUES.reserve](delivery("w:1"))).toEqual({ reservationId: "rs_o1" });
    expect(await handlers[QUEUES.email](delivery("w:2"))).toEqual({ emailed: true });
    expect(await handlers[QUEUES.courier](delivery("w:3"))).toEqual({ trackingId: "tr_o1" });
    // A redelivery of the charge does not charge again, and answers the same.
    expect(await handlers[QUEUES.charge](delivery("w:0"))).toEqual({ chargeId: "ch_o1" });
    const r = readEffects(path);
    expect(r.effects.map((e) => e.effect)).toEqual(["charge", "reserve", "email", "courier"]);
    expect(r.duplicatedKeys).toEqual([]);
  });

  it("fail the reservation when the item is out of stock, and refund", async () => {
    const { path, handlers } = setup();
    await handlers[QUEUES.charge](delivery("w:0"));
    await expect(handlers[QUEUES.reserve](delivery("w:1", { ...order, outOfStock: true } as Payload))).rejects.toThrow("out of stock");
    expect(await handlers[QUEUES.refund](delivery("w:0:compensate", { ...order, chargeId: "ch_o1" } as Payload))).toEqual({ refundId: "rf_o1" });
    expect(readEffects(path).effects.map((e) => e.effect)).toEqual(["charge", "refund"]);
  });

  it("refund nothing when the charge never happened", async () => {
    // The charge step itself failed for good before charging; the engine
    // still runs its undo job, because it cannot know whether it charged.
    const { path, handlers } = setup();
    expect(await handlers[QUEUES.refund](delivery("w:0:compensate"))).toEqual({ refunded: false });
    expect(readEffects(path).effects).toEqual([]);
  });
});
