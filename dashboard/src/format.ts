// Number, time and word formats shared by the components.

const numbers = new Intl.NumberFormat("en-US");
const clock = new Intl.DateTimeFormat("en-GB", { hour: "2-digit", minute: "2-digit", second: "2-digit" });

export const formatNumber = (n: number): string => numbers.format(n);
export const formatTime = (ms: number): string => clock.format(ms);

/** Step states as people say them. */
export const stepWords: Record<string, string> = {
  pending: "waiting",
  running: "running",
  sleeping: "sleeping",
  done: "done",
  failed: "failed",
  compensating: "undoing",
  compensated: "undone",
  compensation_failed: "undo failed",
};

/** Workflow states as people say them. */
export const workflowWords: Record<string, string> = {
  running: "running",
  completed: "completed",
  failed: "failed",
  compensating: "refunding",
  compensated: "refunded",
};

/** A node's address as host:port ("127.0.0.1:7070"); the URL as given if it does not parse. */
export function hostOf(url: string): string {
  try {
    return new URL(url).host || url;
  } catch {
    return url;
  }
}
