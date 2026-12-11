// Reading GET /v1/events (Server-Sent Events) with fetch instead of the
// browser's EventSource. EventSource reconnects on its own, silently; this
// page must know when the stream drops, because the frames it missed are
// gone and it has to re-read state. fetch also runs in Node, so the smoke
// test can use this exact code against a real keeld.

/** What the stream carries: a named event with its data, or a comment line. */
export type SSEMessage = { kind: "event"; event: string; data: string } | { kind: "comment"; text: string };

/**
 * An incremental SSE parser: push text as it arrives, in any chunking, and
 * get back the messages completed so far. A message ends at a blank line.
 * Only the parts keeld uses are handled: `data:`, `event:` and comments.
 */
export class SSEParser {
  private rest = ""; // text after the last complete line
  private event = "message";
  private data: string[] = [];
  private comment: string | undefined;

  push(chunk: string): SSEMessage[] {
    const out: SSEMessage[] = [];
    const lines = (this.rest + chunk).split(/\r?\n/);
    this.rest = lines.pop() ?? ""; // the last piece has no line end yet
    for (const line of lines) {
      if (line === "") {
        this.finish(out);
      } else if (line.startsWith(":")) {
        this.comment = line.slice(1).trim();
      } else {
        const colon = line.indexOf(":");
        const field = colon < 0 ? line : line.slice(0, colon);
        const value = colon < 0 ? "" : line.slice(colon + 1).replace(/^ /, "");
        if (field === "data") this.data.push(value);
        else if (field === "event") this.event = value;
        // id and retry are not used by keeld; ignore them.
      }
    }
    return out;
  }

  /** A blank line: whatever was collected is one message. */
  private finish(out: SSEMessage[]): void {
    if (this.data.length > 0) {
      out.push({ kind: "event", event: this.event, data: this.data.join("\n") });
    } else if (this.comment !== undefined) {
      out.push({ kind: "comment", text: this.comment });
    }
    this.event = "message";
    this.data = [];
    this.comment = undefined;
  }
}

/**
 * Opens an event stream and calls onMessage for each message until the
 * stream ends or signal aborts; both resolve. Rejects if the request or the
 * connection fails. Either way, once it settles the stream is over and the
 * caller must assume it missed events.
 */
export async function readEventStream(url: string, onMessage: (m: SSEMessage) => void, signal: AbortSignal): Promise<void> {
  const res = await fetch(url, { headers: { accept: "text/event-stream" }, signal });
  if (!res.ok || res.body === null) throw new Error(`event stream: HTTP ${res.status}`);
  const parser = new SSEParser();
  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      for (const m of parser.push(value)) onMessage(m);
    }
  } catch (err) {
    if (signal.aborted) return; // we closed it ourselves
    throw err;
  } finally {
    reader.releaseLock();
  }
}
