// The node card without the lab: one keeld (plain Vite, npm run dev). The
// fault buttons are drawn disabled with how to get them; with keellab
// running the page shows LabNodeCards instead.

import type { ClusterView, NodeView } from "../api/types.ts";
import { LAB_MISSING } from "../api/lab.ts";
import { formatNumber } from "../format.ts";
import { Panel } from "./Panel.tsx";

export function NodeCards({ cluster }: { cluster: ClusterView | undefined }) {
  const many = (cluster?.nodes.length ?? 0) > 1;
  return (
    <Panel id="nodes" className="nodes" title={many ? "Nodes" : "Node"} meta={cluster ? (cluster.mode === "single" ? "Single node" : `${cluster.nodes.length} nodes`) : undefined}>
      {cluster === undefined ? (
        <div className="empty">
          <p className="empty-title">No answer from the node</p>
          <p>Its card comes back as soon as keeld answers on port 7070.</p>
        </div>
      ) : (
        <ul className="node-list">
          {cluster.nodes.map((n) => (
            <NodeCard key={n.id} node={n} />
          ))}
        </ul>
      )}
    </Panel>
  );
}

const roleWords: Record<string, string> = { leader: "Leader", follower: "Follower", candidate: "Candidate", unreachable: "Not answering" };

function NodeCard({ node }: { node: NodeView }) {
  const hint = `lab-hint-${node.id}`;
  return (
    <li className="node" data-role={node.role}>
      <div className="node-head">
        <h3 className="node-id">{node.id}</h3>
        {/* Keyed by role: when the role changes (a failover, in stage 5)
            the badge is a new element and plays its entrance once. */}
        <span key={node.role} className="role" data-role={node.role}>
          {roleWords[node.role] ?? node.role}
        </span>
      </div>
      <dl className="facts">
        <div>
          <dt>Term</dt>
          <dd>{formatNumber(node.term)}</dd>
        </div>
        <div>
          <dt>Committed</dt>
          <dd>{formatNumber(node.commit_index ?? node.last_index)}</dd>
        </div>
        <div>
          <dt>Applied</dt>
          <dd>{formatNumber(node.applied_index)}</dd>
        </div>
      </dl>
      <div className="faults">
        <div className="fault-buttons">
          <button type="button" className="fault" disabled aria-describedby={hint}>
            Kill
          </button>
          <button type="button" className="fault" disabled aria-describedby={hint}>
            Restart
          </button>
          <button type="button" className="fault" disabled aria-describedby={hint}>
            Cut network
          </button>
        </div>
        <p id={hint} className="hint">
            <svg viewBox="0 0 16 16" aria-hidden="true">
              <rect x="3" y="7" width="10" height="7" rx="1.5" />
              <path d="M5.5 7V5a2.5 2.5 0 0 1 5 0v2" />
            </svg>
            {LAB_MISSING}
        </p>
      </div>
    </li>
  );
}
