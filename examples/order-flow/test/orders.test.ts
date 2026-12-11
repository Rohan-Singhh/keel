import { appendFileSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { OrdersLog } from "../src/orders.js";

const tempFile = () => join(mkdtempSync(join(tmpdir(), "order-flow-orders-")), "orders.jsonl");

describe("OrdersLog", () => {
  it("records an order before its workflow is known, then confirms it", () => {
    const path = tempFile();
    const log = new OrdersLog(path);
    log.intend({ orderId: "o1", at: 1 });
    expect(log.all()).toEqual([{ orderId: "o1", at: 1 }]);
    log.confirm("o1", "wf-1");
    expect(log.all()).toEqual([{ orderId: "o1", at: 1, workflowId: "wf-1" }]);
    // Two lines on disk: the intent, then the confirmation.
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(2);
  });

  it("reads intents and confirmations back as one order each", () => {
    const path = tempFile();
    const log = new OrdersLog(path);
    log.intend({ orderId: "o1", at: 1, outOfStock: true });
    log.intend({ orderId: "o2", at: 2 });
    log.confirm("o1", "wf-1");
    const again = new OrdersLog(path);
    expect(again.all()).toEqual([
      { orderId: "o1", at: 1, outOfStock: true, workflowId: "wf-1" },
      { orderId: "o2", at: 2 },
    ]);
    expect(again.recent(1)).toEqual([{ orderId: "o2", at: 2 }]);
  });

  it("still reads files written before intents existed (one whole line per order)", () => {
    const path = tempFile();
    appendFileSync(path, JSON.stringify({ orderId: "o1", workflowId: "wf-1", at: 1 }) + "\n");
    appendFileSync(path, '{"orderId":"o2","wor'); // a torn last line from a crash
    expect(new OrdersLog(path).all()).toEqual([{ orderId: "o1", workflowId: "wf-1", at: 1 }]);
  });
});
