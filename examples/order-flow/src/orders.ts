// The orders file: one line per order whose workflow was started. These are
// the "submitted" orders the checker accounts for.

import { appendFileSync, mkdirSync, readFileSync } from "node:fs";
import { dirname } from "node:path";

export interface OrderRecord {
  orderId: string;
  workflowId: string;
  outOfStock?: boolean;
  at: number;
}

export class OrdersLog {
  private readonly orders: OrderRecord[] = [];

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
      try {
        if (line !== "") this.orders.push(JSON.parse(line) as OrderRecord);
      } catch {
        // a torn last line from a crash: that order was never confirmed
      }
    }
  }

  add(o: OrderRecord): void {
    appendFileSync(this.path, JSON.stringify(o) + "\n");
    this.orders.push(o);
  }

  all(): OrderRecord[] {
    return [...this.orders];
  }

  /** The newest n orders, newest first. */
  recent(n: number): OrderRecord[] {
    return this.orders.slice(-n).reverse();
  }
}
