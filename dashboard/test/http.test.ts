import { afterEach, describe, expect, it, vi } from "vitest";
import { HttpError, keelApi, shopApi } from "../src/api/http.ts";
import { lab } from "../src/api/lab.ts";

function fakeFetch(status: number, body: string) {
  const calls: { url: string; init: RequestInit | undefined }[] = [];
  vi.stubGlobal("fetch", async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    return new Response(body, { status, headers: { "content-type": "application/json" } });
  });
  return calls;
}

afterEach(() => vi.unstubAllGlobals());

describe("http clients", () => {
  it("call the node and the shop on the given bases", async () => {
    const calls = fakeFetch(200, '{"workflow":{"id":"W"}}');
    expect(await keelApi("http://n1").workflow("W/1")).toEqual({ id: "W" });
    expect(calls[0]!.url).toBe("http://n1/v1/workflows/W%2F1");
    await shopApi("/shop").startLoad(500, 10);
    expect(calls[1]!.url).toBe("/shop/load/start");
    expect(calls[1]!.init?.method).toBe("POST");
    expect(JSON.parse(String(calls[1]!.init?.body))).toEqual({ total: 500, perSecond: 10 });
  });

  it("turn an error answer into an HttpError with the server's message", async () => {
    fakeFetch(404, '{"error":"workflow not found","code":"not_found"}');
    const err = await keelApi("").workflow("nope").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(HttpError);
    expect(err).toMatchObject({ status: 404, message: "workflow not found" });
  });

  it("say what came back when the answer is not JSON (a proxy error page)", async () => {
    fakeFetch(502, "Bad Gateway");
    await expect(shopApi("/shop").load()).rejects.toMatchObject({ status: 502, message: "HTTP 502: Bad Gateway" });
  });
});

describe("lab client (stage 4)", () => {
  it("is not available and says why", async () => {
    expect(lab.available).toBe(false);
    expect(lab.reason).toMatch(/3-node lab \(stage 5\)/);
    await expect(lab.kill("n1")).rejects.toThrow(lab.reason);
  });
});
