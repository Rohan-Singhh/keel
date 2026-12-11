// Start load, Stop load and Verify: the order app's load API.

import { useCallback, useState } from "react";
import type { ShopApi } from "../api/http.ts";
import type { VerifyReport } from "../api/types.ts";

/** Start load places up to this many orders, enough to run until Stop. */
export const LOAD = { total: 10_000 } as const;
/**
 * Rates on offer. 2 a second is the default: slow enough to watch one
 * order walk through its four steps; 50 shows the node under real load.
 */
export const RATES = [2, 10, 50] as const;
export type Rate = (typeof RATES)[number];
/** How long Verify lets running orders finish before counting them. */
export const VERIFY_WAIT_MS = 10_000;

export type Busy = "start" | "stop" | "verify" | undefined;

export interface Checked {
  report: VerifyReport;
  at: number;
}

export function useLoadControls(shop: ShopApi, afterChange: () => void) {
  const [busy, setBusy] = useState<Busy>(undefined);
  const [error, setError] = useState<string | undefined>(undefined);
  const [checked, setChecked] = useState<Checked | undefined>(undefined);
  const [rate, setRate] = useState<Rate>(2);

  // One action at a time; each re-reads the load status when done, so the
  // buttons do not wait a whole poll to show the change.
  const act = useCallback(
    async (which: Exclude<Busy, undefined>, fn: () => Promise<void>) => {
      setBusy(which);
      setError(undefined);
      try {
        await fn();
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        setBusy(undefined);
        afterChange();
      }
    },
    [afterChange],
  );

  const start = useCallback(() => act("start", async () => void (await shop.startLoad(LOAD.total, rate))), [act, shop, rate]);
  const stop = useCallback(() => act("stop", async () => void (await shop.stopLoad())), [act, shop]);
  const verify = useCallback(
    () =>
      act("verify", async () => {
        const report = await shop.verify(VERIFY_WAIT_MS);
        setChecked({ report, at: Date.now() });
      }),
    [act, shop],
  );

  return { busy, error, checked, rate, setRate, start, stop, verify };
}
