// Leader following against fake nodes: each test scripts what every node
// answers, then checks where the client sent its requests.

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { once } from "node:events";
import { afterEach, describe, expect, it } from "vitest";
import { KeelClient, KeelError } from "../src/index.js";

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

interface FakeNode {
  url: string;
  hits: string[]; // "METHOD path" per request
  handle: Handler;
  server: Server;
}

const started: FakeNode[] = [];

async function fakeNode(handle: Handler): Promise<FakeNode> {
  const node = { url: "", hits: [] as string[], handle } as FakeNode;
  node.server = createServer((req, res) => {
    node.hits.push(`${req.method} ${req.url}`);
    req.resume();
    req.on("end", () => node.handle(req, res));
  });
  node.server.listen(0, "127.0.0.1");
  await once(node.server, "listening");
  const addr = node.server.address();
  if (addr === null || typeof addr === "string") throw new Error("no port");
  node.url = `http://127.0.0.1:${addr.port}`;
  started.push(node);
  return node;
}

/** A URL nothing listens on: connections are refused. */
async function deadURL(): Promise<string> {
  const n = await fakeNode(() => {});
  const url = n.url;
  n.server.close();
  await once(n.server, "close");
  return url;
}

afterEach(async () => {
  for (const n of started.splice(0)) {
    n.server.closeAllConnections();
    n.server.close();
  }
});

function json(res: ServerResponse, status: number, body: object): void {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
}

const job = { id: "j1", queue: "q", status: "pending", attempt: 0, max_attempts: 3, payload: 1 };
const created: Handler = (_req, res) => json(res, 201, { job, duplicate: false });
const notLeader =
  (leader: string): Handler =>
  (_req, res) =>
    json(res, 421, { error: "not the leader", code: "not_leader", leader });
const noLeader: Handler = (_req, res) => json(res, 503, { error: "no leader", code: "no_leader" });
const unknown: Handler = (_req, res) => json(res, 500, { error: "outcome unknown", code: "commit_failed" });

describe("leader following", () => {
  it("follows 421 to the named leader and stays there", async () => {
    const leader = await fakeNode(created);
    const follower = await fakeNode(notLeader(leader.url));
    const c = new KeelClient({ urls: [follower.url, leader.url] });
    const r = await c.submit("q", 1);
    expect(r.job.id).toBe("j1");
    expect(c.url).toBe(leader.url);
    // fetch itself resends a 421 once on a fresh connection (Fetch spec),
    // so the follower may count two hits for the first call. It runs
    // neither. What matters: the next call goes straight to the leader.
    const followerHits = follower.hits.length;
    await c.submit("q", 2);
    expect(follower.hits).toHaveLength(followerHits);
    expect(leader.hits).toHaveLength(2);
  });

  it("tries the next URL when a node refuses connections", async () => {
    const leader = await fakeNode(created);
    const c = new KeelClient({ urls: [await deadURL(), leader.url] });
    // Not sent at all, so even a submit without a key is safe to send again.
    await expect(c.submit("q", 1)).resolves.toMatchObject({ job: { id: "j1" } });
    expect(c.url).toBe(leader.url);
  });

  it("backs off and moves on while there is no leader", async () => {
    let calls = 0;
    const electing = await fakeNode((req, res) => (++calls < 3 ? noLeader(req, res) : created(req, res)));
    const c = new KeelClient({ urls: [electing.url] });
    const t0 = Date.now();
    await c.submit("q", 1);
    expect(calls).toBe(3);
    expect(Date.now() - t0).toBeGreaterThanOrEqual(40); // two backoffs of 25-50 ms and 50-100 ms
  });

  it("gives up after retryForMs with the last error", async () => {
    const electing = await fakeNode(noLeader);
    const c = new KeelClient({ urls: [electing.url], retryForMs: 300 });
    const t0 = Date.now();
    const err = await c.submit("q", 1).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(KeelError);
    expect(err).toMatchObject({ status: 503, code: "no_leader" });
    expect(Date.now() - t0).toBeLessThan(1500);
  });

  it("does not ping-pong between two nodes naming each other", async () => {
    const a = await fakeNode(() => {});
    const b = await fakeNode(notLeader(a.url));
    a.handle = notLeader(b.url);
    const c = new KeelClient({ urls: [a.url, b.url], retryForMs: 400 });
    const err = await c.submit("q", 1, { idempotencyKey: "k" }).catch((e: unknown) => e);
    expect(err).toMatchObject({ status: 421 });
    expect(a.hits.length + b.hits.length).toBeLessThan(20); // backed off, did not spin
  });
});

describe("retries after an unknown outcome", () => {
  it("retries a submit with an idempotency key after commit_failed", async () => {
    let calls = 0;
    const n = await fakeNode((req, res) => (++calls === 1 ? unknown(req, res) : created(req, res)));
    const c = new KeelClient({ urls: [n.url] });
    await c.submit("q", 1, { idempotencyKey: "order-1" });
    expect(calls).toBe(2);
  });

  it("does not retry a submit without a key after commit_failed", async () => {
    const n = await fakeNode(unknown);
    const c = new KeelClient({ urls: [n.url] });
    const err = await c.submit("q", 1).catch((e: unknown) => e);
    expect(err).toMatchObject({ status: 500, code: "commit_failed" });
    expect(n.hits).toHaveLength(1);
  });

  it("does not retry a lease when the connection drops after it was sent", async () => {
    const n = await fakeNode((req) => req.socket.destroy());
    const other = await fakeNode((_req, res) => json(res, 200, { jobs: [] }));
    const c = new KeelClient({ urls: [n.url, other.url] });
    await expect(c.lease("q", { worker: "w" })).rejects.toThrow();
    expect(n.hits).toHaveLength(1);
    expect(other.hits).toHaveLength(0); // could have handed out jobs nobody sees
  });

  it("retries an ack on the next node when the connection drops", async () => {
    const n = await fakeNode((req) => req.socket.destroy());
    const other = await fakeNode((_req, res) => json(res, 200, { job: { ...job, status: "done", attempt: 1 } }));
    const c = new KeelClient({ urls: [n.url, other.url] });
    await expect(c.ack("j1", 1)).resolves.toMatchObject({ status: "done" });
  });

  it("does not retry other errors", async () => {
    const n = await fakeNode((_req, res) => json(res, 409, { error: "lease lost", code: "lease_lost" }));
    const c = new KeelClient({ urls: [n.url] });
    await expect(c.ack("j1", 1)).rejects.toMatchObject({ code: "lease_lost" });
    expect(n.hits).toHaveLength(1);
  });

  it("stops at once when the caller aborts", async () => {
    const electing = await fakeNode(noLeader);
    const c = new KeelClient({ urls: [electing.url] });
    const ac = new AbortController();
    const p = c.lease("q", { worker: "w", signal: ac.signal });
    setTimeout(() => ac.abort(), 100);
    const t0 = Date.now();
    await expect(p).rejects.toThrow();
    expect(Date.now() - t0).toBeLessThan(1000);
  });
});
