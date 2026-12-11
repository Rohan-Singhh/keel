// The load generator: places orders at a steady rate in the background.

export interface LoadStatus {
  running: boolean;
  /** Orders placed in the current (or last) run. */
  submitted: number;
  /** Placements with no answer within the retry window (15 s), or refused. Each is still in the orders file; the checker decides what became of it. */
  failed: number;
  total: number;
  perSecond: number;
  /** Every nth order is placed out of stock (its charge is refunded); 0: none. */
  outOfStockEvery: number;
}

/** What one placement is asked to do. */
export interface Placement {
  outOfStock: boolean;
}

export class LoadGenerator {
  private status_: LoadStatus = { running: false, submitted: 0, failed: 0, total: 0, perSecond: 0, outOfStockEvery: 0 };
  private loop: Promise<void> | undefined;

  constructor(private readonly place: (p: Placement) => Promise<unknown>) {}

  /**
   * Starts placing `total` orders, `perSecond` per second, every
   * `outOfStockEvery`th one out of stock (0: none). Does nothing if
   * already running.
   */
  start(total: number, perSecond: number, outOfStockEvery = 0): void {
    if (this.status_.running) return;
    this.status_ = { running: true, submitted: 0, failed: 0, total, perSecond, outOfStockEvery };
    this.loop = this.run(total, perSecond, outOfStockEvery);
  }

  /** Stops placing orders and waits for placements in flight. */
  async stop(): Promise<void> {
    this.status_.running = false;
    await this.loop;
  }

  status(): LoadStatus {
    return { ...this.status_ };
  }

  private async run(total: number, perSecond: number, outOfStockEvery: number): Promise<void> {
    const gap = 1000 / perSecond;
    const begin = Date.now();
    const inFlight = new Set<Promise<void>>();
    for (let started = 0; started < total && this.status_.running; started++) {
      const wait = begin + started * gap - Date.now();
      if (wait > 0) await new Promise((r) => setTimeout(r, wait));
      if (!this.status_.running) break;
      const outOfStock = outOfStockEvery > 0 && started % outOfStockEvery === outOfStockEvery - 1;
      const p: Promise<void> = this.place({ outOfStock }).then(
        () => void this.status_.submitted++,
        () => void this.status_.failed++,
      );
      const tracked = p.finally(() => inFlight.delete(tracked));
      inFlight.add(tracked);
      if (inFlight.size >= 32) await Promise.race(inFlight); // a slow node slows the load, not memory
    }
    await Promise.all(inFlight);
    this.status_.running = false;
  }
}
