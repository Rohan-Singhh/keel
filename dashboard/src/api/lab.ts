// The lab client: everything the page can do TO the cluster (kill a node,
// restart it, cut its network, heal it), through keellab's lab API. A node
// cannot restart itself, so these need keellab (npm run demo).
//
// Whether the lab is there is decided at run time: if GET /lab/cluster
// answers, it is (useLab). Under plain Vite against one keeld it does not,
// and the buttons say how to get it.

import type { LabCluster } from "./types.ts";
import { call } from "./http.ts";

export function labApi(base = "") {
  const press = (id: string, action: string) => call<LabCluster>("POST", `${base}/lab/nodes/${encodeURIComponent(id)}/${action}`).then(() => undefined);
  return {
    cluster: (signal?: AbortSignal) => call<LabCluster>("GET", `${base}/lab/cluster`, undefined, signal),
    kill: (id: string) => press(id, "kill"),
    restart: (id: string) => press(id, "restart"),
    cut: (id: string) => press(id, "cut"),
    heal: (id: string) => press(id, "heal"),
  };
}

export type LabApi = ReturnType<typeof labApi>;

/** Shown next to the disabled buttons when keellab is not running. */
export const LAB_MISSING = "Start the 3-node lab to use these: npm run demo.";
