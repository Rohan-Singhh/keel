import type {
  Job,
  LeaseOptions,
  StartWorkflowOptions,
  StartWorkflowResult,
  Stats,
  SubmitOptions,
  SubmitResult,
  Workflow,
  WorkflowDef,
} from "./types.js";
import { stepToWire, toJob, toStats, toWorkflow, type WireJob, type WireStats, type WireWorkflow } from "./wire.js";
import { sleep } from "./sleep.js";

/**
 * An error answer from the node: `status` is the HTTP status, `code` the
 * node's error code (`bad_request`, `not_found`, `lease_lost`, `not_dead`,
 * `commit_failed`, `not_leader`, `no_leader`), or `bad_response` when the
 * answer is not what the API promises.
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
   * Node URLs: one for a single node, every node for a cluster. Requests
   * go to the first until a node names the leader or stops answering.
   */
  urls: string[];
  /**
   * How long one call keeps trying while there is no leader or nodes are
   * down, before it throws the last error. Default 10 000 ms.
   */
  retryForMs?: number;
}

/**
 * Whether a request may be sent again when its outcome is unknown (the
 * connection dropped after it was sent, or `500 commit_failed`). Safe:
 * reads, ack, nack, heartbeat (a repeat gets a lease or state error, never
 * a second effect), requeue with the attempt the job died at (a repeat
 * changes nothing), and submit / startWorkflow with an idempotency key.
 * Not safe: submit / startWorkflow without a key (a second job), lease
 * (jobs handed to nobody), requeue without an attempt (if the job ran and
 * died again in between, a repeat would requeue it a second time).
 */
type Repeat = "safe" | "unsafe";

const BACKOFF_FIRST_MS = 50;
const BACKOFF_MAX_MS = 1000;

/** Backoff n (0, 1, ...): 50 ms doubling to 1 s, times a jitter in [0.5, 1). */
function backoff(n: number): number {
  return Math.min(BACKOFF_MAX_MS, BACKOFF_FIRST_MS * 2 ** n) * (0.5 + Math.random() / 2);
}

/**
 * True when fetch failed before the request reached a node (connection
 * refused, unknown host): the node did not run it, so it is safe to send
 * anywhere. Anything else (reset, timeout) may have happened after the
 * node read it.
 */
function neverSent(err: unknown): boolean {
  const notSent = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "EHOSTUNREACH", "ENETUNREACH"]);
  const cause = (err as { cause?: { code?: string; errors?: { code?: string }[] } }).cause;
  if (cause === undefined) return false;
  if (cause.code !== undefined) return notSent.has(cause.code);
  // Several addresses tried (happy eyeballs): never sent if none connected.
  return Array.isArray(cause.errors) && cause.errors.length > 0 && cause.errors.every((e) => notSent.has(e.code ?? ""));
}

/**
 * Reads `{"jobs": [...]}`. An answer without the list is the node's fault
 * (stage 2's keeld sent an empty 200 to a long poll at shutdown); it is
 * reported as an error rather than read as "no jobs".
 */
function jobList<P>(res: { jobs?: WireJob[] }): Job<P>[] {
  if (!Array.isArray(res.jobs)) {
    throw new KeelError(200, "bad_response", "node answered without a jobs list");
  }
  return res.jobs.map((j) => toJob<P>(j));
}

/**
 * A thin client for the node's HTTP API, one method per endpoint, that
 * follows the leader of a cluster: a `421` names the leader and the call
 * goes there; a `503` (no leader yet) or a node that does not answer sends
 * it to the next URL after a backoff. See docs/design/05-cluster.md.
 */
export class KeelClient {
  private readonly urls: string[];
  private current = 0; // index into urls, or -1 when leaderURL is set
  private leaderURL = "";
  private readonly retryForMs: number;

  constructor(opts: ClientOptions) {
    if (opts.urls.length === 0) throw new Error("KeelClient needs at least one URL");
    this.urls = opts.urls.map(trimURL);
    this.retryForMs = opts.retryForMs ?? 10_000;
  }

  /** The URL requests go to now: the last leader named, or a listed URL. */
  get url(): string {
    return this.current === -1 ? this.leaderURL : (this.urls[this.current] ?? "");
  }

  private follow(leader: string): void {
    const u = trimURL(leader);
    const i = this.urls.indexOf(u);
    if (i >= 0) {
      this.current = i;
    } else {
      this.current = -1; // a leader address not in the list: use it as given
      this.leaderURL = u;
    }
  }

  private moveOn(): void {
    this.current = this.current === -1 ? 0 : (this.current + 1) % this.urls.length;
  }

  /** Adds a job. With an idempotency key already used in the queue, returns the first job. */
  async submit<P>(queue: string, payload: P, opts: SubmitOptions = {}): Promise<SubmitResult<P>> {
    const body = {
      queue,
      payload,
      idempotency_key: opts.idempotencyKey,
      max_attempts: opts.maxAttempts,
      delay_ms: opts.delayMs,
    };
    const repeat = opts.idempotencyKey ? "safe" : "unsafe";
    const res = await this.request<{ job: WireJob; duplicate: boolean }>("POST", "/v1/jobs", body, repeat);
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
      "unsafe",
      opts.signal,
    );
    return jobList<P>(res);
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

  /**
   * Moves a dead job back to pending with a fresh set of attempts. Pass the
   * attempt the job died at (`job.attempt` from {@link dead}): then the call
   * is retried safely after an unknown outcome, and a repeat changes
   * nothing. Without it, an unknown outcome is thrown, not retried.
   */
  async requeue(id: string, attempt?: number): Promise<Job> {
    if (attempt === undefined) {
      return this.jobCall(id, "requeue", undefined, "unsafe");
    }
    return this.jobCall(id, "requeue", { attempt });
  }

  /** Up to 100 dead jobs of a queue, oldest first. */
  async dead(queue: string): Promise<Job[]> {
    const res = await this.request<{ jobs: WireJob[] }>("GET", `/v1/queues/${encodeURIComponent(queue)}/dead`);
    return jobList(res);
  }

  /**
   * Starts a workflow: its steps run one after another as jobs (and
   * timers). `input` must be a plain object; each step receives it merged
   * with every earlier step's result. With an idempotency key already used
   * for this workflow name, returns the first workflow instead.
   */
  async startWorkflow<I extends object>(
    def: WorkflowDef,
    input: I,
    opts: StartWorkflowOptions = {},
  ): Promise<StartWorkflowResult<I>> {
    const body = { name: def.name, steps: def.steps.map(stepToWire), input, idempotency_key: opts.idempotencyKey };
    const repeat = opts.idempotencyKey ? "safe" : "unsafe";
    const res = await this.request<{ workflow: WireWorkflow; duplicate: boolean }>("POST", "/v1/workflows", body, repeat);
    return { workflow: toWorkflow<I>(res.workflow), duplicate: res.duplicate };
  }

  /** A workflow with its steps and full history. */
  async getWorkflow<I = unknown>(id: string): Promise<Workflow<I>> {
    const res = await this.request<{ workflow: WireWorkflow }>("GET", `/v1/workflows/${encodeURIComponent(id)}`);
    return toWorkflow<I>(res.workflow);
  }

  /**
   * The workflow started under this name with this idempotency key, or
   * undefined if there is none. Answers "did my start happen?" after a
   * startWorkflow whose outcome was unknown (it threw after the node may
   * have committed it).
   */
  async findWorkflow<I = unknown>(name: string, idempotencyKey: string): Promise<Workflow<I> | undefined> {
    const q = new URLSearchParams({ name, idempotency_key: idempotencyKey });
    try {
      const res = await this.request<{ workflow: WireWorkflow }>("GET", `/v1/workflows?${q}`);
      return toWorkflow<I>(res.workflow);
    } catch (err) {
      if (err instanceof KeelError && err.code === "not_found") return undefined;
      throw err;
    }
  }

  async stats(): Promise<Stats> {
    return toStats(await this.request<WireStats>("GET", "/v1/stats"));
  }

  private async jobCall(id: string, action: string, body?: object, repeat: Repeat = "safe"): Promise<Job> {
    const res = await this.request<{ job: WireJob }>("POST", `/v1/jobs/${encodeURIComponent(id)}/${action}`, body, repeat);
    return toJob(res.job);
  }

  /**
   * Sends one request, following the leader (see the class comment) for up
   * to retryForMs. JSON.stringify drops undefined fields, so options the
   * caller left out are not sent and the node applies its defaults.
   *
   * Sent again: after 421 and 503 (the node did not run it) and after a
   * connection refused, always; after an unknown outcome (connection lost
   * once sent, 500 commit_failed) only if `repeat` is "safe". Any other
   * error answer is thrown at once.
   */
  private async request<T>(method: string, path: string, body?: object, repeat: Repeat = "safe", signal?: AbortSignal): Promise<T> {
    const init: RequestInit = { method };
    if (body !== undefined) {
      init.body = JSON.stringify(body);
      init.headers = { "content-type": "application/json" };
    }
    if (signal !== undefined) init.signal = signal;
    const deadline = Date.now() + this.retryForMs;
    let tries = 0; // backoffs taken so far
    let redirects = 0; // 421s in a row

    for (;;) {
      let lastErr: unknown;
      try {
        return await this.send<T>(this.url + path, init);
      } catch (err) {
        if (signal?.aborted) throw err;
        lastErr = err;
        if (err instanceof KeelError) {
          const leader = (err as KeelError & { leader?: string }).leader;
          if (err.status === 421 && err.code === "not_leader" && leader) {
            this.follow(leader);
            // The first redirect goes at once; more in a row mean the nodes
            // disagree (an election is under way), so back off.
            if (redirects++ === 0) continue;
          } else if (err.status === 503 && err.code === "no_leader") {
            this.moveOn();
          } else if (err.status === 500 && err.code === "commit_failed" && repeat === "safe") {
            // Stay: if this node is no longer leader it will say so.
          } else {
            throw err;
          }
        } else if (neverSent(err)) {
          this.moveOn();
        } else if (repeat === "safe") {
          this.moveOn();
        } else {
          this.moveOn(); // that node is likely gone; the next call starts elsewhere
          throw err;
        }
      }
      if (lastErr instanceof KeelError && lastErr.status !== 421) redirects = 0;
      const wait = backoff(tries++);
      if (Date.now() + wait > deadline) throw lastErr;
      await sleep(wait, signal ?? new AbortController().signal);
      if (signal?.aborted) throw signal.reason;
    }
  }

  /** One HTTP exchange; an error answer becomes a KeelError (with `leader` on a 421). */
  private async send<T>(url: string, init: RequestInit): Promise<T> {
    const res = await fetch(url, init);
    const text = await res.text();
    let data: unknown;
    try {
      data = text === "" ? {} : JSON.parse(text);
    } catch {
      throw new KeelError(res.status, "bad_response", `node answered with non-JSON: ${text.slice(0, 200)}`);
    }
    if (!res.ok) {
      const e = data as { error?: string; code?: string; leader?: string };
      const err = new KeelError(res.status, e.code ?? "http_error", e.error ?? res.statusText);
      if (e.leader !== undefined) Object.assign(err, { leader: e.leader });
      throw err;
    }
    return data as T;
  }
}

function trimURL(u: string): string {
  return u.replace(/\/+$/, "");
}
