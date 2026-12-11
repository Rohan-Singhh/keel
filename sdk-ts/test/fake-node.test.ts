// Tests against a fake node, for answers a real keeld should never give.

import { createServer, type Server } from "node:http";
import { once } from "node:events";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KeelClient, KeelError } from "../src/index.js";

let server: Server;
let client: KeelClient;
let answer = "{}";

beforeAll(async () => {
  server = createServer((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(answer);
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
