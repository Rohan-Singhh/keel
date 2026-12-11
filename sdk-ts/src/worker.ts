import type { KeelClient } from "./client.js";
import { sleep } from "./sleep.js";
import type { Job } from "./types.js";

/** What a handler gets for one delivery of a job. */
export interface Delivery<P = unknown> {
  id: string;
  queue: string;
  payload: P;
  /** 1 on the first try, 2 on the first retry, and so on. */
  attempt: number;
  /**
   * Use this to make side effects happen once: record it with the effect
   * and skip the effect if it is already recorded. It is the key given at
   * submit, or the job id when there was none. Both stay the same across
   * every redelivery of the job.
   */
  idempotencyKey: string;
}

/** Returns the job's result (anything JSON), or throws to fail this attempt. */
export type Handler<P = unknown> = (job: Delivery<P>) => unknown;

export interface WorkerOptions {
  queue: string;
  /** Jobs handled at once. Default 1. */
  concurrency?: number;
  /** Lease length. The worker heartbeats every leaseMs / 3. Default 30 000. */
  leaseMs?: number;
  /** How long each lease request waits on the node for a job. Default 10 000 (max 30 000). */
  waitMs?: number;
  /** Name shown on leased jobs. Default: a random one. */
  workerId?: string;
  /** Called with errors the worker cannot hand to anyone else. Default: console.error. */
  onError?: (err: unknown) => void;
}

/**
 * Leases jobs from one queue and runs a handler on each. Lease, heartbeat,
 * ack and nack are handled here; the handler only does the work.
 *
 * Delivery is at-least-once: a job can run again if the worker dies (or
 * loses its lease) after doing the work but before the ack lands. Use
 * `idempotencyKey` to make the effect happen once.
 */
export class Worker<P = unknown> {
  readonly id: string;
  private readonly client: KeelClient;
  private readonly queue: string;
  private readonly concurrency: number;
  private readonly leaseMs: number;
  private readonly waitMs: number;
  private readonly onError: (err: unknown) => void;
  private handler: Handler<P> | undefined;
  private running = false;
  private abort: AbortController | undefined;
  private loop: Promise<void> | undefined;
  private readonly inFlight = new Set<Promise<void>>();

  constructor(client: KeelClient, opts: WorkerOptions) {
    this.client = client;
    this.queue = opts.queue;
    this.concurrency = opts.concurrency ?? 1;
    this.leaseMs = opts.leaseMs ?? 30_000;
    this.waitMs = opts.waitMs ?? 10_000;
    this.id = opts.workerId ?? `worker-${crypto.randomUUID().slice(0, 8)}`;
    this.onError = opts.onError ?? ((err) => console.error(`keel worker ${this.id}:`, err));
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new Error("concurrency must be a whole number of at least 1");
    }
  }

  /** Sets the function that runs each job. Returns the worker for chaining. */
  handle(fn: Handler<P>): this {
    this.handler = fn;
    return this;
  }

  /** Starts leasing. Returns at once; jobs are handled in the background. */
  start(): void {
    if (this.handler === undefined) throw new Error("call handle(fn) before start()");
    if (this.running) return;
    this.running = true;
    this.abort = new AbortController();
    this.loop = this.run(this.abort.signal);
  }

  /**
   * Stops leasing and waits for jobs already running to finish and report.
   * A lease request cut off mid-flight may have leased jobs this worker
   * never sees; their leases expire and other workers get them.
   */
  async stop(): Promise<void> {
    this.running = false;
    this.abort?.abort();
    await this.loop;
    await Promise.allSettled([...this.inFlight]);
  }

  /**
   * The lease loop. It watches its own run's signal, not `this.running`:
   * after stop() and an immediate start(), `running` is true again, and a
   * loop watching it would keep going on its aborted signal (each lease
   * failing at once) next to the new loop, forever.
   */
  private async run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      const free = this.concurrency - this.inFlight.size;
      if (free === 0) {
        await Promise.race(this.inFlight); // wait for a slot
        continue;
      }
      let jobs: Job<P>[];
      try {
        jobs = await this.client.lease<P>(this.queue, {
          worker: this.id,
          max: free,
          leaseMs: this.leaseMs,
          waitMs: this.waitMs,
          signal,
        });
      } catch (err) {
        if (signal.aborted) return; // stop() aborted the long poll
        this.onError(err);
        await sleep(1000, signal); // node down or overloaded: do not spin
        continue;
      }
      for (const job of jobs) {
        const p: Promise<void> = this.process(job).finally(() => this.inFlight.delete(p));
        this.inFlight.add(p);
      }
    }
  }

  /** Runs the handler for one job with heartbeats, then acks or nacks. */
  private async process(job: Job<P>): Promise<void> {
    let finished = false;
    const beat = setInterval(() => {
      this.client.heartbeat(job.id, job.attempt).catch((err: unknown) => {
        // After the ack, a heartbeat still in flight fails harmlessly.
        if (!finished) this.onError(err);
      });
    }, Math.max(1, Math.floor(this.leaseMs / 3)));

    try {
      let result: unknown;
      let failure: unknown;
      let failed = false;
      try {
        result = await this.handler!({
          id: job.id,
          queue: job.queue,
          payload: job.payload,
          attempt: job.attempt,
          idempotencyKey: job.idempotencyKey ?? job.id,
        });
      } catch (err) {
        failed = true;
        failure = err;
      }
      clearInterval(beat);
      finished = true;
      if (failed) {
        await this.client.nack(job.id, job.attempt, errorMessage(failure));
      } else {
        await this.client.ack(job.id, job.attempt, result);
      }
    } catch (err) {
      // Usually KeelError lease_lost: the lease expired while the handler
      // ran and another worker may have the job now. Nothing to undo here;
      // that is what the idempotency key is for.
      this.onError(err);
    } finally {
      clearInterval(beat);
      finished = true;
    }
  }
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
