import { KeelError, type Workflow } from "@keel/sdk";
import { describe, expect, it } from "vitest";
import type { Effect } from "../src/effects.js";
import { fetchSummary, tally, type WorkflowSummary } from "../src/verify.js";

// Effects with the keys a real run would give: "<workflow>:<step>" and
// "<workflow>:0:compensate" for the refund.
const keyOf: Record<string, string> = { charge: "0", reserve: "1", email: "2", courier: "3", refund: "0:compensate" };
const eff = (orderId: string, ...effects: string[]): Effect[] =>
  effects.map((effect) => ({ key: `w-${orderId}:${keyOf[effect]}`, effect, orderId, at: 0 }));

const order = (id: string) => ({ orderId: id, workflowId: `w-${id}`, at: 0 });
const done = (status: string, lease_expired = 0): WorkflowSummary => ({ status, lease_expired });
const noEffects = { effects: [], duplicatedKeys: [], badLines: 0 };

describe("tally", () => {
  it("counts completed, compensated, lost and duplicated", () => {
    const orders = ["a", "b", "c", "d", "e", "f"].map(order);
    const statuses = new Map<string, WorkflowSummary | undefined>([
      ["w-a", done("completed", 1)],
      ["w-b", done("compensated")],
      ["w-c", done("running")],
      ["w-d", done("failed")],
      ["w-e", done("completed", 2)], // but an effect is missing
      ["w-f", undefined], // the node does not know it
    ]);
    const effects = [
      ...eff("a", "charge", "reserve", "email", "courier"),
      ...eff("b", "charge", "refund"),
      ...eff("e", "charge", "reserve", "email"),
    ];
    const report = tally(orders, statuses, { ...noEffects, effects });
    expect(report).toEqual({
      placed: 6,
      submitted: 6,
      failedSubmits: 0,
      completed: 1,
      compensated: 1,
      lost: 4,
      duplicated: 0,
      unfinished: 1,
      failed: 1,
      missingWorkflows: 1,
      missingEffects: 1,
      extraEffects: 0,
      strayEffects: 0,
      redeliveries: 3,
      badLines: 0,
      unexpectedRefunds: 1, // b was refunded but never marked out of stock
    });
  });

  // An order in stock can still be refunded: a step that exhausts its
  // attempts (workers killed mid-step, say) fails for good and compensates.
  // Legitimate, but the run should say so instead of hiding it among the
  // out-of-stock refunds.
  it("counts refunds of orders that were not out of stock", () => {
    const orders = [
      { ...order("a"), outOfStock: true },
      { ...order("b"), outOfStock: false },
      order("c"), // placed before outOfStock was recorded: treated as in stock
      { ...order("d"), outOfStock: true },
    ];
    const statuses = new Map<string, WorkflowSummary | undefined>([
      ["w-a", done("compensated")],
      ["w-b", done("compensated")],
      ["w-c", done("compensated")],
      ["w-d", done("running")],
    ]);
    const effects = [...eff("a", "charge", "refund"), ...eff("b", "charge", "refund"), ...eff("c", "charge", "refund")];
    const r = tally(orders, statuses, { ...noEffects, effects });
    expect(r).toMatchObject({ compensated: 3, unexpectedRefunds: 2, lost: 1 });
  });

  it("counts the same key applied twice as a duplicate", () => {
    const effects = eff("a", "charge", "charge", "reserve", "email", "courier");
    const r = tally([order("a")], new Map([["w-a", done("completed")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ completed: 0, duplicated: 1, extraEffects: 1, lost: 0 });
  });

  it("catches a second charge under another key, and a refund on a completed order", () => {
    // The reviewer's case: keys differ, so a per-key check sees nothing.
    const effects = [
      ...eff("a", "charge", "reserve", "email", "courier", "refund"),
      { key: "W0:0", effect: "charge", orderId: "a", at: 0 },
    ];
    const r = tally([order("a")], new Map([["w-a", done("completed")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ completed: 0, duplicated: 2, extraEffects: 1, lost: 0 });
  });

  // Review fix (stage 4): reserve and email have no undo. A step that did
  // its effect and then lost every lease goes dead, and the order is
  // compensated with that effect still recorded. That is a legitimate end.
  it("accepts a compensated order whose later steps did their effect before failing", () => {
    const effects = eff("b", "charge", "reserve", "email", "refund");
    const r = tally([order("b")], new Map([["w-b", done("compensated", 4)]]), { ...noEffects, effects });
    expect(r).toMatchObject({ compensated: 1, duplicated: 0, extraEffects: 0, lost: 0 });
  });

  it("still counts a step effect twice on a compensated order as a duplicate", () => {
    const effects = eff("b", "charge", "reserve", "reserve", "refund");
    const r = tally([order("b")], new Map([["w-b", done("compensated")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ compensated: 0, duplicated: 1, extraEffects: 1, lost: 0 });
  });

  it("still requires exactly one refund for a charged, compensated order", () => {
    const effects = eff("b", "charge", "reserve", "refund", "refund");
    const r = tally([order("b")], new Map([["w-b", done("compensated")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ compensated: 0, duplicated: 1, extraEffects: 1 });
  });

  it("accepts a compensated order whose charge never happened (nothing to refund)", () => {
    const r = tally([order("b")], new Map([["w-b", done("compensated")]]), noEffects);
    expect(r).toMatchObject({ compensated: 1, lost: 0, duplicated: 0 });
  });

  it("counts a charge that was never refunded as lost", () => {
    const effects = eff("b", "charge");
    const r = tally([order("b")], new Map([["w-b", done("compensated")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ compensated: 0, missingEffects: 1, lost: 1 });
  });

  it("counts repeated effects of unfinished orders as duplicates too", () => {
    const effects = [...eff("c", "charge"), { key: "other", effect: "charge", orderId: "c", at: 0 }];
    const r = tally([order("c")], new Map([["w-c", done("running")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ unfinished: 1, duplicated: 1 });
  });

  it("reports an order whose start never reached the node as a failed submit, not lost", () => {
    const intent = { orderId: "x", at: 0 }; // no workflow: the start was never answered, and none exists
    const r = tally([order("a"), intent], new Map([["w-a", done("completed")]]), {
      ...noEffects,
      effects: eff("a", "charge", "reserve", "email", "courier"),
    });
    expect(r).toMatchObject({ placed: 2, submitted: 1, failedSubmits: 1, completed: 1, lost: 0, missingWorkflows: 0 });
  });

  it("counts effects of a failed submit as stray: nothing should have run", () => {
    const intent = { orderId: "x", at: 0 };
    const r = tally([intent], new Map(), { ...noEffects, effects: eff("x", "charge") });
    expect(r).toMatchObject({ failedSubmits: 1, strayEffects: 1, lost: 0 });
  });

  it("flags effects for orders that were never submitted", () => {
    const effects = [...eff("a", "charge", "reserve", "email", "courier"), ...eff("zz", "charge")];
    const r = tally([order("a")], new Map([["w-a", done("completed")]]), { ...noEffects, effects });
    expect(r).toMatchObject({ completed: 1, strayEffects: 1, duplicated: 0 });
  });
});

describe("fetchSummary", () => {
  const wf = { status: "completed", history: [] } as unknown as Workflow;

  it("retries a passing error instead of counting the order as missing", async () => {
    let calls = 0;
    const get = async () => {
      if (++calls < 3) throw new Error("fetch failed");
      return wf;
    };
    expect(await fetchSummary(get, "w", { tries: 3, gapMs: 0 })).toEqual({ status: "completed", lease_expired: 0 });
    expect(calls).toBe(3);
  });

  it("answers missing at once when the node does not know the workflow", async () => {
    let calls = 0;
    const get = async (): Promise<Workflow> => {
      calls++;
      throw new KeelError(404, "not_found", "workflow not found");
    };
    expect(await fetchSummary(get, "w", { tries: 3, gapMs: 0 })).toBeUndefined();
    expect(calls).toBe(1);
  });

  it("gives up after the last try", async () => {
    let calls = 0;
    const get = async (): Promise<Workflow> => {
      calls++;
      throw new Error("connection refused");
    };
    expect(await fetchSummary(get, "w", { tries: 3, gapMs: 0 })).toBeUndefined();
    expect(calls).toBe(3);
  });
});
