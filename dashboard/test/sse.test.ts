import { describe, expect, it } from "vitest";
import { SSEParser } from "../src/api/sse.ts";

describe("SSEParser", () => {
  it("reads data frames, named events and comments", () => {
    const p = new SSEParser();
    const out = p.push(': connected\n\ndata: {"index":1}\n\nevent: resync\ndata: {"index":9}\n\n: ping\n\n');
    expect(out).toEqual([
      { kind: "comment", text: "connected" },
      { kind: "event", event: "message", data: '{"index":1}' },
      { kind: "event", event: "resync", data: '{"index":9}' },
      { kind: "comment", text: "ping" },
    ]);
  });

  it("keeps a frame split across chunks until its blank line arrives", () => {
    const p = new SSEParser();
    expect(p.push('data: {"ind')).toEqual([]);
    expect(p.push('ex":2}\n')).toEqual([]);
    expect(p.push("\n")).toEqual([{ kind: "event", event: "message", data: '{"index":2}' }]);
  });

  it("accepts CRLF line ends and joins multi-line data with newlines", () => {
    const p = new SSEParser();
    expect(p.push("data: a\r\ndata: b\r\n\r\n")).toEqual([{ kind: "event", event: "message", data: "a\nb" }]);
  });

  it("ignores fields it does not use and blank frames", () => {
    const p = new SSEParser();
    expect(p.push("id: 4\nretry: 100\n\n\n\ndata:x\n\n")).toEqual([{ kind: "event", event: "message", data: "x" }]);
  });
});
