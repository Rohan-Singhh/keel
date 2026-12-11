// Everything the page shows, in one place: the stream (live changes), the
// polled totals, and the load controls. Components only read from this.

import { useMemo } from "react";
import { keelApi, shopApi } from "../api/http.ts";
import { useEventStream } from "./useEventStream.ts";
import { useLoadControls } from "./useLoadControls.ts";
import { usePolling } from "./usePolling.ts";

export function useControlRoom() {
  // Same-origin paths; the Vite proxy (or keellab, in stage 5) forwards them.
  const keel = useMemo(() => keelApi(), []);
  const shop = useMemo(() => shopApi(), []);
  const polled = usePolling(keel, shop);
  const stream = useEventStream(keel, shop, polled.refresh);
  const controls = useLoadControls(shop, polled.refresh);
  return { keel, stream, polled, controls };
}
