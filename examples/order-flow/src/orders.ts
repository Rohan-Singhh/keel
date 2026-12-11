// The orders file: every order the shop placed. An order is written down
// BEFORE its workflow is started (an intent line), and confirmed with its
// workflow id once the node answers (a second line). These are the orders
// the checker accounts for.
//
// Why two lines: a start can commit on the node while its answer is lost
// (the leader died mid-request). If the order were written only after the
// answer, such a workflow would run with no order on record, and its side
// effects would look like effects of an order nobody placed (the stage 5
// demo found 8). With the intent written first, every workflow the shop
// could have started has an order line; the checker looks up the ones
// never confirmed by their idempotency key (the order id).

import { appendFileSync, mkdirSync, readFileSync } from "node:fs";
import { dirname } from "node:path";

export interface OrderRecord {
  orderId: string;
  /** Unset until the node confirmed the start (it may never). */
  workflowId?: string;
  outOfStock?: boolean;
  at: number;
}

export class OrdersLog {
  private readonly orders: OrderRecord[] = [];
  private readonly byId = new Map<string, OrderRecord>();

  /** Opens the file, reading orders from earlier runs of the app. */
  constructor(readonly path: string) {
    mkdirSync(dirname(path), { recursive: true });
    let text = "";
    try {
      text = readFileSync(path, "utf8");
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
    }
    for (const line of text.split("\n")) {
      let rec: OrderRecord;
      try {
        if (line === "") continue;
        rec = JSON.parse(line) as OrderRecord;
      } catch {
        continue; // a torn last line from a crash
      }
      const known = this.byId.get(rec.orderId);
      if (known === undefined) this.remember(rec);
      else if (rec.workflowId !== undefined) known.workflowId = rec.workflowId;
    }
  }

  /** Writes the order down before its workflow is started. */
  intend(o: Omit<OrderRecord, "workflowId">): void {
    appendFileSync(this.path, JSON.stringify(o) + "\n");
    this.remember({ ...o });
  }

  /** Records the workflow the node started for the order. */
  confirm(orderId: string, workflowId: string): void {
    const o = this.byId.get(orderId);
    if (o === undefined) throw new Error(`orders: no order ${orderId} to confirm`);
    appendFileSync(this.path, JSON.stringify({ orderId, workflowId, at: Date.now() }) + "\n");
    o.workflowId = workflowId;
  }

  all(): OrderRecord[] {
    return this.orders.map((o) => ({ ...o }));
  }

  /** The newest n orders, newest first. */
  recent(n: number): OrderRecord[] {
    return this.orders
      .slice(-n)
      .reverse()
      .map((o) => ({ ...o }));
  }

  private remember(o: OrderRecord): void {
    this.orders.push(o);
    this.byId.set(o.orderId, o);
  }
}
