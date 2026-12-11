// Keeps one event stream open to the node and runs the reducer over it.
// Reconnects with backoff, and reads a snapshot after every (re)connect and
// every resync. See reducer.ts for why the order of those steps matters.

import { useEffect, useReducer } from "react";
import type { KeelApi, ShopApi } from "../api/http.ts";
import { readEventStream, type SSEMessage } from "../api/sse.ts";
import type { ChangeFrame } from "../api/types.ts";
import { initialState, reducer, type State } from "./reducer.ts";
import { loadSnapshot } from "./snapshot.ts";

const sleep = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    const t = setTimeout(resolve, ms);
    signal.addEventListener("abort", () => (clearTimeout(t), resolve()), { once: true });
  });

/** onResync is told when the page fell behind, so totals can be re-read at once too. */
export function useEventStream(keel: KeelApi, shop: ShopApi, onResync: () => void): State {
  const [state, dispatch] = useReducer(reducer, initialState);

  useEffect(() => {
    const stop = new AbortController();
    let generation = 0; // which snapshot is the current one

    // Reads a snapshot and hands it to the reducer, unless a newer snapshot
    // was asked for meanwhile (a resync during the read): applying the old
    // one would claim the page is live while frames are missing.
    const snapshot = async (stream: AbortController) => {
      const mine = ++generation;
      try {
        const snap = await loadSnapshot(keel, shop, stream.signal);
        if (mine === generation) dispatch({ type: "snapshot", ...snap });
      } catch {
        stream.abort(); // could not read state: drop this stream and start over
      }
    };

    const run = async () => {
      let delay = 1000;
      while (!stop.signal.aborted) {
        const stream = new AbortController();
        const abortStream = () => stream.abort();
        stop.signal.addEventListener("abort", abortStream, { once: true });
        const onMessage = (m: SSEMessage) => {
          if (m.kind === "comment") {
            // The node subscribes this stream before it writes ": connected",
            // so from here on nothing can be missed: now read the snapshot.
            if (m.text === "connected") {
              delay = 1000;
              dispatch({ type: "opened" });
              void snapshot(stream);
            }
            return;
          }
          if (m.event === "resync") {
            dispatch({ type: "resync", index: (JSON.parse(m.data) as { index: number }).index });
            onResync();
            void snapshot(stream);
            return;
          }
          dispatch({ type: "frame", frame: JSON.parse(m.data) as ChangeFrame });
        };
        await readEventStream(keel.eventsUrl, onMessage, stream.signal).catch(() => undefined);
        // The stream is over: abort its snapshot read too, so a late answer
        // cannot arrive for a stream that no longer exists.
        stream.abort();
        stop.signal.removeEventListener("abort", abortStream);
        if (stop.signal.aborted) return;
        dispatch({ type: "closed" });
        await sleep(delay, stop.signal);
        delay = Math.min(delay * 2, 5000);
      }
    };
    void run();
    return () => stop.abort();
  }, [keel, shop, onResync]);

  return state;
}
