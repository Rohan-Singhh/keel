// The order workers: one Worker per queue of the order workflow, all in
// this process, all recording side effects in the same effects file.
//
//   KEEL_URL=http://127.0.0.1:7070 (or KEEL_URLS=url1,url2,url3 for a cluster) DATA_DIR=data/order-flow node dist/workers.js
//
// WORK_MS (default 200) is how long each step pretends to work;
// CONCURRENCY (default 8) is jobs at once per queue; LEASE_MS (default
// 5000) is the lease length, so a killed worker's jobs come back after it.

import { KeelClient, Worker } from "@keel/sdk";
import { config, envInt, watchParent } from "./config.js";
import { EffectsLedger } from "./effects.js";
import { makeHandlers, type Payload } from "./handlers.js";

const cfg = config();
const env = process.env;
const client = new KeelClient({ urls: cfg.keelUrls });
const handlers = makeHandlers(new EffectsLedger(cfg.effectsPath), { workMs: envInt(env, "WORK_MS", 200) });

const workers = Object.entries(handlers).map(([queue, handler]) =>
  new Worker<Payload>(client, {
    queue,
    concurrency: envInt(env, "CONCURRENCY", 8),
    leaseMs: envInt(env, "LEASE_MS", 5000),
    // Handler failures (like "out of stock") are nacked, not reported here;
    // this sees only failed leases, acks and nacks (the node is down, or a
    // lease was lost).
    onError: (err) => console.error(`worker ${queue}:`, err instanceof Error ? err.message : err),
  }).handle(handler),
);
for (const w of workers) w.start();
console.log(`order-flow workers running on ${workers.length} queues against ${cfg.keelUrls.join(", ")}`);

const shutdown = (): void => {
  void Promise.all(workers.map((w) => w.stop())).then(() => process.exit(0));
};
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, shutdown);
// PARENT_PID (set by keellab): stop when the program that started us is gone.
watchParent(process.env.PARENT_PID, () => process.exit(0));
