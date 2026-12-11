import type { Job, LeaseOptions, Stats, SubmitOptions, SubmitResult } from "./types.js";
import { toJob, toStats, type WireJob, type WireStats } from "./wire.js";

/**
 * An error answer from the node: `status` is the HTTP status, `code` the
 * node's error code (`bad_request`, `not_found`, `lease_lost`, `not_dead`,
 * `commit_failed`).
 */
export class KeelError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "KeelError";
    this.status = status;
    this.code = code;
  }
}

export interface ClientOptions {
  /**
   * Node URLs. Stage 2 has one node and uses only the first; leader
   * following across several arrives with the cluster (stage 5).
   */
  urls: string[];
}

/** A thin client for the node's HTTP API. One method per endpoint. */
export class KeelClient {
  readonly url: string;

  constructor(opts: ClientOptions) {
    const first = opts.urls[0];
    if (first === undefined) throw new Error("KeelClient needs at least one URL");
    this.url = first.replace(/\/+$/, "");
  }

  /** Adds a job. With an idempotency key already used in the queue, returns the first job. */
  async submit<P>(queue: string, payload: P, opts: SubmitOptions = {}): Promise<SubmitResult<P>> {
    const res = await this.request<{ job: WireJob; duplicate: boolean }>("POST", "/v1/jobs", {
      queue,
      payload,
      idempotency_key: opts.idempotencyKey,
      max_attempts: opts.maxAttempts,
      delay_ms: opts.delayMs,
    });
    return { job: toJob<P>(res.job), duplicate: res.duplicate };
  }

  async get<P = unknown>(id: string): Promise<Job<P>> {
    const res = await this.request<{ job: WireJob }>("GET", `/v1/jobs/${encodeURIComponent(id)}`);
    return toJob<P>(res.job);
  }

  /** Asks for jobs. Most callers want a Worker, which does this in a loop. */
  async lease<P = unknown>(queue: string, opts: LeaseOptions): Promise<Job<P>[]> {
    const res = await this.request<{ jobs: WireJob[] }>(
      "POST",
      `/v1/queues/${encodeURIComponent(queue)}/lease`,
      { worker: opts.worker, max: opts.max, lease_ms: opts.leaseMs, wait_ms: opts.waitMs },
      opts.signal,
    );
    return res.jobs.map((j) => toJob<P>(j));
  }

  /** Reports success for lease `attempt`. Throws KeelError `lease_lost` if the lease is gone. */
  async ack(id: string, attempt: number, result?: unknown): Promise<Job> {
    return this.jobCall(id, "ack", { attempt, result });
  }

  /** Reports failure for lease `attempt`. The node retries later or moves the job to dead. */
  async nack(id: string, attempt: number, error: string): Promise<Job> {
    return this.jobCall(id, "nack", { attempt, error });
  }

  /** Extends lease `attempt` (by its original length unless `leaseMs` is given). */
  async heartbeat(id: string, attempt: number, leaseMs?: number): Promise<Job> {
    return this.jobCall(id, "heartbeat", { attempt, lease_ms: leaseMs });
  }

  /** Moves a dead job back to pending with a fresh set of attempts. */
  async requeue(id: string): Promise<Job> {
    return this.jobCall(id, "requeue");
  }

  /** Up to 100 dead jobs of a queue, oldest first. */
  async dead(queue: string): Promise<Job[]> {
    const res = await this.request<{ jobs: WireJob[] }>("GET", `/v1/queues/${encodeURIComponent(queue)}/dead`);
    return res.jobs.map((j) => toJob(j));
  }

  async stats(): Promise<Stats> {
    return toStats(await this.request<WireStats>("GET", "/v1/stats"));
  }

  private async jobCall(id: string, action: string, body?: object): Promise<Job> {
    const res = await this.request<{ job: WireJob }>("POST", `/v1/jobs/${encodeURIComponent(id)}/${action}`, body);
    return toJob(res.job);
  }

  /**
   * Sends one request. JSON.stringify drops undefined fields, so options the
   * caller left out are not sent and the node applies its defaults. A
   * network error (node down) is thrown as is; stage 5 adds retry and
   * failover.
   */
  private async request<T>(method: string, path: string, body?: object, signal?: AbortSignal): Promise<T> {
    const init: RequestInit = { method };
    if (body !== undefined) {
      init.body = JSON.stringify(body);
      init.headers = { "content-type": "application/json" };
    }
    if (signal !== undefined) init.signal = signal;
    const res = await fetch(this.url + path, init);
    const text = await res.text();
    let data: unknown;
    try {
      data = text === "" ? {} : JSON.parse(text);
    } catch {
      throw new KeelError(res.status, "bad_response", `node answered with non-JSON: ${text.slice(0, 200)}`);
    }
    if (!res.ok) {
      const e = data as { error?: string; code?: string };
      throw new KeelError(res.status, e.code ?? "http_error", e.error ?? res.statusText);
    }
    return data as T;
  }
}
