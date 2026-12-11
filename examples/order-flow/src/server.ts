// The app's HTTP server: the shop page, the orders API and the load API.
// Node's http module only; no framework.

import { readFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { join } from "node:path";
import type { KeelClient } from "@keel/sdk";
import type { LoadGenerator } from "./load.js";
import type { OrdersLog } from "./orders.js";
import { placeOrder, UnconfirmedOrderError } from "./shop.js";
import { verify } from "./verify.js";

export interface AppDeps {
  client: KeelClient;
  orders: OrdersLog;
  load: LoadGenerator;
  effectsPath: string;
  publicDir: string;
}

const pages: Record<string, string> = {
  "/": "index.html",
  "/shop.css": "shop.css",
  "/shop.js": "shop.js",
};
const types: Record<string, string> = {
  html: "text/html; charset=utf-8",
  css: "text/css; charset=utf-8",
  js: "text/javascript; charset=utf-8",
};

class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export function createApp(deps: AppDeps): Server {
  // Read once: the page is three small files.
  const files = new Map(Object.entries(pages).map(([route, file]) => [route, readFileSync(join(deps.publicDir, file))]));

  return createServer((req, res) => {
    route(deps, files, req, res).catch((err: unknown) => {
      const status = err instanceof HttpError ? err.status : 500;
      sendJSON(res, status, { error: err instanceof Error ? err.message : String(err) });
    });
  });
}

async function route(deps: AppDeps, files: Map<string, Buffer>, req: IncomingMessage, res: ServerResponse): Promise<void> {
  const path = new URL(req.url ?? "/", "http://x").pathname;
  const key = `${req.method} ${path}`;

  const file = req.method === "GET" ? files.get(path) : undefined;
  if (file !== undefined) {
    const ext = pages[path]!.split(".").pop()!;
    res.writeHead(200, { "content-type": types[ext]!, "cache-control": "no-cache" });
    res.end(file);
    return;
  }

  switch (key) {
    case "POST /orders": {
      const body = await readBody(req);
      try {
        const order = await placeOrder(deps.client, deps.orders, { outOfStock: body.outOfStock === true });
        return sendJSON(res, 201, { order });
      } catch (err) {
        // On record, but the cluster never answered: it may still go
        // through. The page says so instead of "failed".
        if (err instanceof UnconfirmedOrderError) {
          return sendJSON(res, 503, { error: err.message, code: "unconfirmed", orderId: err.orderId });
        }
        throw err;
      }
    }
    case "GET /orders":
      return sendJSON(res, 200, { orders: await recentOrders(deps) });
    case "POST /load/start": {
      const body = await readBody(req);
      const total = int(body.total, 100, 1, 100_000, "total");
      const perSecond = int(body.perSecond, 20, 1, 500, "perSecond");
      const outOfStockEvery = int(body.outOfStockEvery, 0, 0, 100_000, "outOfStockEvery");
      deps.load.start(total, perSecond, outOfStockEvery);
      return sendJSON(res, 202, deps.load.status());
    }
    case "POST /load/stop":
      await deps.load.stop();
      return sendJSON(res, 200, deps.load.status());
    case "GET /load":
      return sendJSON(res, 200, deps.load.status());
    case "POST /load/verify": {
      const body = await readBody(req);
      const waitMs = int(body.waitMs, 10_000, 0, 120_000, "waitMs");
      return sendJSON(res, 200, await verify(deps.client, deps.orders.all(), deps.effectsPath, waitMs));
    }
  }
  throw new HttpError(404, `no route for ${key}`);
}

/**
 * The newest orders with their workflow's state, for the shop page. An
 * order whose start has not been answered yet shows as "submitting".
 */
async function recentOrders(deps: AppDeps) {
  return Promise.all(
    deps.orders.recent(20).map(async (o) => {
      if (o.workflowId === undefined) return { ...o, status: "submitting", steps: [] };
      try {
        const w = await deps.client.getWorkflow(o.workflowId);
        return {
          ...o,
          status: w.status,
          steps: w.steps.map((s) => ({ name: s.name ?? s.kind, status: s.status })),
        };
      } catch {
        return { ...o, status: "unknown", steps: [] };
      }
    }),
  );
}

async function readBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  let text = "";
  for await (const chunk of req) {
    text += chunk;
    if (text.length > 64 * 1024) throw new HttpError(413, "body too large");
  }
  if (text === "") return {};
  try {
    const v: unknown = JSON.parse(text);
    if (typeof v === "object" && v !== null && !Array.isArray(v)) return v as Record<string, unknown>;
  } catch {
    // fall through
  }
  throw new HttpError(400, "body must be a JSON object");
}

function int(v: unknown, dflt: number, min: number, max: number, name: string): number {
  if (v === undefined) return dflt;
  if (typeof v !== "number" || !Number.isInteger(v) || v < min || v > max) {
    throw new HttpError(400, `${name} must be a whole number from ${min} to ${max}`);
  }
  return v;
}

function sendJSON(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
}
