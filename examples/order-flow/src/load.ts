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

/**
 * Caps on one run, for the public demo (keellab demo -public sets them), so
 * a stranger cannot leave load running all day or ask for 500 a second on
 * a small machine. 0 means no cap, the default.
 */
export interface LoadLimits {
  /** A run stops placing orders after this many seconds. */
  maxSeconds: number;
  /** A faster rate is lowered to this. */
  maxPerSecond: number;
}

export class LoadGenerator {
  private status_: LoadStatus = { running: false, submitted: 0, failed: 0, total: 0, perSecond: 0, outOfStockEvery: 0 };
  private loop: Promise<void> | undefined;

  constructor(
    private readonly place: (p: Placement) => Promise<unknown>,
    private readonly limits: LoadLimits = { maxSeconds: 0, maxPerSecond: 0 },
  ) {}

  /**
   * Starts placing `total` orders, `perSecond` per second, every
   * `outOfStockEvery`th one out of stock (0: none). Does nothing if
   * already running. Under limits the rate is lowered rather than refused,
   * and total shrinks to what fits in the time cap, so the status says
   * what will really happen and the control room needs no change.
   */
  start(total: number, perSecond: number, outOfStockEvery = 0): void {
    if (this.status_.running) return;
    const { maxSeconds, maxPerSecond } = this.limits;
    if (maxPerSecond > 0) perSecond = Math.min(perSecond, maxPerSecond);
    if (maxSeconds > 0) total = Math.min(total, Math.ceil(perSecond * maxSeconds));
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
    // The total alone does not bound the time: a slow cluster slows the
    // loop down (see the in-flight cap below). The deadline does.
    const deadline = this.limits.maxSeconds > 0 ? begin + this.limits.maxSeconds * 1000 : Infinity;
    const inFlight = new Set<Promise<void>>();
    for (let started = 0; started < total && this.status_.running; started++) {
      const wait = begin + started * gap - Date.now();
      if (wait > 0) await new Promise((r) => setTimeout(r, wait));
      if (!this.status_.running || Date.now() >= deadline) break;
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
