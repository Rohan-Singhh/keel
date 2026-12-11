// Totals the stream cannot give (it only shows changes after the page
// connected): the node's cluster view and stats, and the order app's load
// status. Read once a second, skipped while the tab is hidden.

import { useCallback, useEffect, useState } from "react";
import type { KeelApi, ShopApi } from "../api/http.ts";
import type { ClusterView, LoadStatus, StatsView } from "../api/types.ts";

export interface Polled {
  /** undefined: the node did not answer the last read. */
  cluster: ClusterView | undefined;
  stats: StatsView | undefined;
  /** undefined: the order app did not answer the last read. */
  load: LoadStatus | undefined;
  /** Whether at least one read has finished (to tell "loading" from "down"). */
  ready: boolean;
}

export const POLL_MS = 1000;

export function usePolling(keel: KeelApi, shop: ShopApi): Polled & { refresh: () => void } {
  const [polled, setPolled] = useState<Polled>({ cluster: undefined, stats: undefined, load: undefined, ready: false });
  const [tick, setTick] = useState(0);
  const refresh = useCallback(() => setTick((t) => t + 1), []);

  useEffect(() => {
    const stop = new AbortController();
    const read = async () => {
      if (document.hidden) return;
      const [cluster, stats, load] = await Promise.allSettled([keel.cluster(stop.signal), keel.stats(stop.signal), shop.load(stop.signal)]);
      if (stop.signal.aborted) return;
      setPolled({
        cluster: cluster.status === "fulfilled" ? cluster.value : undefined,
        stats: stats.status === "fulfilled" ? stats.value : undefined,
        load: load.status === "fulfilled" ? load.value : undefined,
        ready: true,
      });
    };
    void read();
    const timer = setInterval(() => void read(), POLL_MS);
    return () => {
      stop.abort();
      clearInterval(timer);
    };
  }, [keel, shop, tick]);

  return { ...polled, refresh };
}
