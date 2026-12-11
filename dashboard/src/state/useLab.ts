// keellab's view of the cluster, read every 250 ms, plus the four buttons.
// `present` turns true at the first answer and stays true: from then on the
// page is in lab mode, and a later failure reads "Lab unreachable" rather
// than quietly falling back to the one-node view.

import { useCallback, useEffect, useRef, useState } from "react";
import type { LabApi } from "../api/lab.ts";
import type { LabCluster, RaftStatus } from "../api/types.ts";
import { latestOnly } from "./usePolling.ts";

export const LAB_POLL_MS = 250;

export type LabAction = "kill" | "restart" | "cut" | "heal";

export interface LabState {
  /** undefined: keellab did not answer the last read. */
  cluster: LabCluster | undefined;
  /** keellab has answered at least once. */
  present: boolean;
  /** Each node's last status seen, kept while it is down (shown dimmed). */
  lastKnown: Record<string, RaftStatus>;
  /** The button in flight per node, if any. */
  pending: Record<string, LabAction>;
  /** The last button error per node. */
  errors: Record<string, string>;
  press: (id: string, action: LabAction) => void;
}

export function useLab(api: LabApi): LabState {
  const [cluster, setCluster] = useState<LabCluster | undefined>(undefined);
  const [present, setPresent] = useState(false);
  const [pending, setPending] = useState<Record<string, LabAction>>({});
  const [errors, setErrors] = useState<Record<string, string>>({});
  const lastKnown = useRef<Record<string, RaftStatus>>({});
  const [kick, setKick] = useState(0);

  useEffect(() => {
    const stop = new AbortController();
    const seq = latestOnly();
    const read = async () => {
      if (document.hidden) return;
      const mine = seq.begin();
      const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(4 * LAB_POLL_MS)]);
      try {
        const c = await api.cluster(signal);
        if (stop.signal.aborted || !seq.take(mine)) return;
        for (const n of c.nodes) if (n.status !== undefined) lastKnown.current[n.id] = n.status;
        setCluster(c);
        setPresent(true);
      } catch {
        if (stop.signal.aborted || !seq.take(mine)) return;
        setCluster(undefined);
      }
    };
    void read();
    const timer = setInterval(() => void read(), LAB_POLL_MS);
    return () => {
      stop.abort();
      clearInterval(timer);
    };
  }, [api, kick]);

  const press = useCallback(
    (id: string, action: LabAction) => {
      setPending((p) => ({ ...p, [id]: action }));
      setErrors(({ [id]: _, ...rest }) => rest);
      api[action](id)
        .catch((err: unknown) => setErrors((e) => ({ ...e, [id]: err instanceof Error ? err.message : String(err) })))
        .finally(() => {
          setPending(({ [id]: _, ...rest }) => rest);
          setKick((k) => k + 1); // read the new state at once
        });
    },
    [api],
  );

  return { cluster, present, lastKnown: lastKnown.current, pending, errors, press };
}
