// The cluster status: the first thing a viewer reads.

import type { ClusterView } from "../api/types.ts";
import { clusterStatus } from "../state/cluster.ts";

export function StatusLine({ cluster, ready }: { cluster: ClusterView | undefined; ready: boolean }) {
  const status = ready ? clusterStatus(cluster) : { level: "wait", title: "Checking", detail: "Asking the node how it is." };
  return (
    <div className="status" data-level={status.level}>
      <h1 className="status-title">
        <span className="status-dot" aria-hidden="true" />
        {status.title}
      </h1>
      <p className="status-detail">{status.detail}</p>
    </div>
  );
}
