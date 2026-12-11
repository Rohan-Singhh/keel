// The load generator: places orders at a steady rate in the background.

export interface LoadStatus {
  running: boolean;
  /** Orders placed in the current (or last) run. */
  submitted: number;
  /** Placements with no answer within the retry window (15 s), or refused. Each is still in the orders file; the checker decides what became of it. */
  failed: number;
  total: number;
  perSecond: number;
}

export class LoadGenerator {
  private status_: LoadStatus = { running: false, submitted: 0, failed: 0, total: 0, perSecond: 0 };
  private loop: Promise<void> | undefined;

  constructor(private readonly place: () => Promise<unknown>) {}

  /** Starts placing `total` orders, `perSecond` per second. Does nothing if already running. */
  start(total: number, perSecond: number): void {
    if (this.status_.running) return;
    this.status_ = { running: true, submitted: 0, failed: 0, total, perSecond };
    this.loop = this.run(total, perSecond);
  }

  /** Stops placing orders and waits for placements in flight. */
  async stop(): Promise<void> {
    this.status_.running = false;
    await this.loop;
  }

  status(): LoadStatus {
    return { ...this.status_ };
  }

  private async run(total: number, perSecond: number): Promise<void> {
    const gap = 1000 / perSecond;
    const begin = Date.now();
    const inFlight = new Set<Promise<void>>();
    for (let started = 0; started < total && this.status_.running; started++) {
      const wait = begin + started * gap - Date.now();
      if (wait > 0) await new Promise((r) => setTimeout(r, wait));
      if (!this.status_.running) break;
      const p: Promise<void> = this.place().then(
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
