// Everything the page shows, in one place: the stream (live changes), the
// polled totals, and the load controls. Components only read from this.

import { useMemo } from "react";
import { keelApi, shopApi } from "../api/http.ts";
import { labApi } from "../api/lab.ts";
import { useEventStream } from "./useEventStream.ts";
import { useLab } from "./useLab.ts";
import { useLoadControls } from "./useLoadControls.ts";
import { usePolling } from "./usePolling.ts";

export function useControlRoom() {
  // Same-origin paths; keellab (or the Vite proxy) forwards them.
  const keel = useMemo(() => keelApi(), []);
  const shop = useMemo(() => shopApi(), []);
  const labClient = useMemo(() => labApi(), []);
  const lab = useLab(labClient);
  const polled = usePolling(keel, shop);
  const stream = useEventStream(keel, shop, polled.refresh);
  const controls = useLoadControls(shop, polled.refresh);
  return { keel, stream, polled, controls, lab };
}
