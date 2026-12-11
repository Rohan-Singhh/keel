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

/**
 * Numbers reads in the order they start and takes an answer only if no
 * later-started read has been taken already. A slow read must not
 * overwrite a newer one (review fix, stage 4).
 */
export function latestOnly() {
  let started = 0;
  let taken = 0;
  return {
    begin: () => ++started,
    take(n: number): boolean {
      if (n < taken) return false;
      taken = n;
      return true;
    },
  };
}

export function usePolling(keel: KeelApi, shop: ShopApi): Polled & { refresh: () => void } {
  const [polled, setPolled] = useState<Polled>({ cluster: undefined, stats: undefined, load: undefined, ready: false });
  const [tick, setTick] = useState(0);
  const refresh = useCallback(() => setTick((t) => t + 1), []);

  useEffect(() => {
    const stop = new AbortController();
    const seq = latestOnly();
    const read = async () => {
      if (document.hidden) return;
      const mine = seq.begin();
      // Each read gives up after a poll interval or two, so reads do not pile up.
      const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(2 * POLL_MS)]);
      const [cluster, stats, load] = await Promise.allSettled([keel.cluster(signal), keel.stats(signal), shop.load(signal)]);
      if (stop.signal.aborted || !seq.take(mine)) return;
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
