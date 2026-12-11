// The lab client: everything the page can do TO the cluster (kill a node,
// restart it, cut its network, heal it). Those need keellab, the three-node
// supervisor of stage 5: a node cannot restart itself.
//
// Stage 4 ships this stub so the buttons and their wiring exist now. Stage 5
// replaces the `lab` object with one that calls keellab's lab API; no
// component changes.

export interface LabClient {
  /** Whether the actions below can work right now. */
  readonly available: boolean;
  /** Why not, in words the page shows next to the buttons. */
  readonly reason: string;
  kill(nodeId: string): Promise<void>;
  restart(nodeId: string): Promise<void>;
  cut(nodeId: string): Promise<void>;
  heal(nodeId: string): Promise<void>;
}

const reason = "Needs the 3-node lab (stage 5).";
const unavailable = async (): Promise<void> => {
  throw new Error(reason);
};

export const lab: LabClient = {
  available: false,
  reason,
  kill: unavailable,
  restart: unavailable,
  cut: unavailable,
  heal: unavailable,
};
