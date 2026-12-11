// The HTTP calls the page makes. All paths are on the page's own origin in
// the browser (/v1 goes to keeld, /shop to the order app, through the Vite
// proxy); tests pass a full base URL instead.

import type { ClusterView, LoadStatus, OrderSummary, StatsView, VerifyReport, WorkflowView } from "./types.ts";

/** An answer that was not 2xx. `message` is the server's own error text when it sent one. */
export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "HttpError";
  }
}

export async function call<T>(method: "GET" | "POST", url: string, body?: object, signal?: AbortSignal): Promise<T> {
  const init: RequestInit = { method };
  if (body !== undefined) {
    init.headers = { "content-type": "application/json" };
    init.body = JSON.stringify(body);
  }
  if (signal !== undefined) init.signal = signal;
  const res = await fetch(url, init);
  const text = await res.text();
  let data: unknown;
  try {
    data = JSON.parse(text);
  } catch {
    // Not JSON: a proxy error page, say. Report it as it came.
    throw new HttpError(res.status, `HTTP ${res.status}: ${text.slice(0, 120)}`);
  }
  if (!res.ok) {
    const msg = (data as { error?: unknown }).error;
    throw new HttpError(res.status, typeof msg === "string" ? msg : `HTTP ${res.status}`);
  }
  return data as T;
}

/** keeld's API. */
export function keelApi(base = "") {
  return {
    eventsUrl: `${base}/v1/events`,
    cluster: (signal?: AbortSignal) => call<ClusterView>("GET", `${base}/v1/cluster`, undefined, signal),
    stats: (signal?: AbortSignal) => call<StatsView>("GET", `${base}/v1/stats`, undefined, signal),
    workflow: (id: string, signal?: AbortSignal) =>
      call<{ workflow: WorkflowView }>("GET", `${base}/v1/workflows/${encodeURIComponent(id)}`, undefined, signal).then((r) => r.workflow),
  };
}

/** The order app's orders and load API (examples/order-flow/src/server.ts). */
export function shopApi(base = "/shop") {
  return {
    orders: (signal?: AbortSignal) => call<{ orders: OrderSummary[] }>("GET", `${base}/orders`, undefined, signal).then((r) => r.orders),
    load: (signal?: AbortSignal) => call<LoadStatus>("GET", `${base}/load`, undefined, signal),
    startLoad: (total: number, perSecond: number) => call<LoadStatus>("POST", `${base}/load/start`, { total, perSecond }),
    stopLoad: () => call<LoadStatus>("POST", `${base}/load/stop`, {}),
    verify: (waitMs: number) => call<VerifyReport>("POST", `${base}/load/verify`, { waitMs }),
  };
}

export type KeelApi = ReturnType<typeof keelApi>;
export type ShopApi = ReturnType<typeof shopApi>;
