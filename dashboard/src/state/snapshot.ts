// Reading the state the stream cannot give: where things stand right now.
// Used when the page connects, reconnects or gets a resync.

import type { KeelApi, ShopApi } from "../api/http.ts";
import type { WorkflowView } from "../api/types.ts";

export interface Snapshot {
  /** The node's applied log index when the read began. */
  applied: number;
  workflows: WorkflowView[];
}

/**
 * Stats FIRST: its applied_index is a point at or before everything read
 * after it. The workflows read next may be a little newer than that index;
 * the reducer re-applies the buffered frames in between, which is harmless
 * because frames carry state, not increments.
 *
 * The node has no "list workflows" endpoint, so the order app's 20 newest
 * orders say which workflows to read. If the order app is down the page
 * still works; it just starts with an empty list.
 */
export async function loadSnapshot(keel: KeelApi, shop: ShopApi, signal: AbortSignal): Promise<Snapshot> {
  const stats = await keel.stats(signal);
  const orders = await shop.orders(signal).catch(() => []);
  const reads = await Promise.allSettled(orders.map((o) => keel.workflow(o.workflowId, signal)));
  const workflows = reads.flatMap((r) => (r.status === "fulfilled" ? [r.value] : []));
  return { applied: stats.applied_index, workflows };
}
