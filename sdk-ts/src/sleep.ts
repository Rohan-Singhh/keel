/**
 * Resolves after ms, or at once when signal aborts (or already has).
 *
 * The abort listener is removed whichever way the sleep ends. The worker
 * sleeps after every failed lease while the node is down, and listeners
 * left behind on its long-lived signal would pile up for as long as the
 * node stays down.
 */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = (): void => {
      clearTimeout(t);
      resolve();
    };
    const t = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
