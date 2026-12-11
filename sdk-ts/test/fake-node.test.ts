// Tests against a fake node, for answers a real keeld should never give.

import { createServer, type Server } from "node:http";
import { once } from "node:events";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KeelClient, KeelError, Worker } from "../src/index.js";

let server: Server;
let client: KeelClient;
let answer = "{}";
let leaseDelayMs = 0;

beforeAll(async () => {
  server = createServer((_req, res) => {
    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(answer);
    }, leaseDelayMs);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const addr = server.address();
  if (addr === null || typeof addr === "string") throw new Error("no port");
  client = new KeelClient({ urls: [`http://127.0.0.1:${addr.port}`] });
});
afterAll(async () => {
  server.close();
  await once(server, "close");
});

describe("KeelClient with a misbehaving node", () => {
  // Review fix: an empty 200 to a lease (what keeld sent at shutdown) must
  // be an error, not a crash on `undefined.map`.
  it("rejects a lease answer without jobs", async () => {
    answer = "{}";
    const err = await client.lease("q", { worker: "w" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(KeelError);
    expect(err).toMatchObject({ code: "bad_response" });
  });

  it("rejects a dead-list answer without jobs", async () => {
    answer = "";
    const err = await client.dead("q").catch((e: unknown) => e);
    expect(err).toMatchObject({ code: "bad_response" });
  });
});

describe("Worker restart", () => {
  // Review fix: stop() then start() without awaiting stop() left the old
  // loop running on its aborted signal: every lease failed at once with an
  // AbortError, and the loop retried every second forever.
  it("ends the old loop when restarted without awaiting stop", async () => {
    answer = '{"jobs":[]}';
    leaseDelayMs = 50; // an empty long poll
    const errors: unknown[] = [];
    const worker = new Worker(client, { queue: "q", waitMs: 50, onError: (e) => errors.push(e) });
    worker.handle(() => null);
    worker.start();
    await new Promise((r) => setTimeout(r, 20));
    const stopping = worker.stop(); // not awaited on purpose
    worker.start();
    await new Promise((r) => setTimeout(r, 1200));
    await worker.stop();
    await stopping;
    leaseDelayMs = 0;
    expect(errors).toEqual([]);
  });
});
