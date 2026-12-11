// The demo's promise, end to end: real keeld, real app, real worker
// process. Orders flow while the worker process is killed and restarted;
// the checker must find every order finished, nothing lost, nothing done
// twice.

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, inject, it } from "vitest";
import { startProc, type Proc } from "./procs.js";

const procs: Proc[] = [];
const dataDir = mkdtempSync(join(tmpdir(), "order-flow-e2e-"));
afterAll(async () => {
  await Promise.all(procs.map((p) => p.kill()));
  rmSync(dataDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
});

async function call(base: string, method: string, path: string, body?: object): Promise<any> {
  const res = await fetch(base + path, {
    method,
    ...(body ? { headers: { "content-type": "application/json" }, body: JSON.stringify(body) } : {}),
  });
  const json = await res.json();
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${JSON.stringify(json)}`);
  return json;
}

async function until(check: () => Promise<boolean>, what: string, timeoutMs = 60_000): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

describe("order-flow end to end", () => {
  it("loses and duplicates nothing when the workers are killed mid-run", async () => {
    const appDir = inject("appDir");
    const keeld = await startProc(
      inject("keeldPath"),
      ["-addr", "127.0.0.1:0", "-data", join(dataDir, "keel"), "-retry-base", "50ms", "-retry-cap", "200ms", "-timer-tick", "10ms"],
      {},
      /keeld listening on (\S+)/,
    );
    procs.push(keeld);
    const env = { KEEL_URL: keeld.ready, DATA_DIR: join(dataDir, "app"), PORT: "0", WORK_MS: "100", LEASE_MS: "800", CONCURRENCY: "4" };
    const app = await startProc(process.execPath, [join(appDir, "dist", "app.js")], env, /listening on (\S+)/);
    procs.push(app);
    const startWorkers = () => startProc(process.execPath, [join(appDir, "dist", "workers.js")], env, /workers running/);
    let workers = await startWorkers();
    procs.push(workers);
    const base = app.ready;

    // One order that cannot be reserved: its charge must be refunded.
    await call(base, "POST", "/orders", { outOfStock: true });

    const total = 80;
    await call(base, "POST", "/load/start", { total, perSecond: 40 });
    await until(async () => (await call(base, "GET", "/load")).submitted >= 25, "25 orders submitted");

    // Kill the worker process while its handlers are mid-step, then start
    // a new one. Jobs the dead process held come back when their leases
    // (800 ms) run out.
    await workers.kill();
    await new Promise((r) => setTimeout(r, 300));
    workers = await startWorkers();
    procs.push(workers);

    await until(async () => !(await call(base, "GET", "/load")).running, "load to finish");
    const load = await call(base, "GET", "/load");
    expect(load).toMatchObject({ submitted: total, failed: 0 });

    const report = await call(base, "POST", "/load/verify", { waitMs: 60_000 });
    console.log("verify:", JSON.stringify(report));
    expect(report).toMatchObject({
      submitted: total + 1,
      completed: total,
      compensated: 1,
      lost: 0,
      duplicated: 0,
      extraEffects: 0,
      strayEffects: 0,
      badLines: 0,
    });
    // The kill must really have cut work off mid-step, or this test proves
    // nothing about redelivery.
    expect(report.redeliveries).toBeGreaterThan(0);

    // The shop page and the orders list are served.
    const page = await fetch(base + "/");
    expect(page.headers.get("content-type")).toContain("text/html");
    expect(await page.text()).toContain("Place order");
    const { orders } = await call(base, "GET", "/orders");
    expect(orders).toHaveLength(20);
    expect(orders[0].steps.map((s: { name: string }) => s.name)).toEqual(["charge", "reserve", "email", "courier"]);
  });
});
