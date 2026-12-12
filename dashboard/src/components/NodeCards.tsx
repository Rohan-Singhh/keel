// The node cards without the lab: one keeld (npm run demo:one, or plain
// Vite), drawn on the band like the lab's cards. The fault buttons are
// drawn disabled with how to get them; with keellab running the page
// shows LabNodeCards instead.

import type { ClusterView, NodeView } from "../api/types.ts";
import { LAB_MISSING } from "../api/lab.ts";
import { formatNumber, hostOf } from "../format.ts";

export function NodeCards({ cluster }: { cluster: ClusterView | undefined }) {
  const many = (cluster?.nodes.length ?? 0) > 1;
  const furthest = Math.max(0, ...(cluster?.nodes ?? []).map((n) => n.last_index));
  return (
    <section className="nodes" aria-labelledby="nodes-title">
      <h2 id="nodes-title" className="visually-hidden">
        {many ? "Nodes" : "Node"}
      </h2>
      {cluster === undefined ? (
        <div className="nodes-empty">
          <p className="nodes-empty-title">No answer from the node</p>
          <p>Its card comes back as soon as keeld answers on port 7070.</p>
        </div>
      ) : (
        <ul className="node-grid">
          {cluster.nodes.map((n) => (
            <NodeCard key={n.id} node={n} furthest={furthest} />
          ))}
        </ul>
      )}
    </section>
  );
}

const roleWords: Record<string, string> = { leader: "Leader", follower: "Follower", candidate: "Candidate", unreachable: "Not answering" };
const roleNotes: Record<string, string> = {
  leader: "Taking every write.",
  follower: "Copying the leader's log.",
  candidate: "Asking for votes.",
  unreachable: "Does not answer.",
};

function NodeCard({ node, furthest }: { node: NodeView; furthest: number }) {
  const hint = `lab-hint-${node.id}`;
  const share = furthest === 0 ? 0 : Math.min(1, node.applied_index / furthest);
  return (
    <li className="node" data-kind={node.role}>
      <div className="node-head">
        <h3 className="node-name">
          <span className="node-id">{node.id}</span>
          <span className="node-addr">{hostOf(node.url)}</span>
        </h3>
        {/* Keyed by role: when the role changes the badge is a new
            element and plays its entrance once. */}
        <span key={node.role} className="role" data-kind={node.role}>
          {roleWords[node.role] ?? node.role}
        </span>
      </div>
      <p className="node-note">{roleNotes[node.role] ?? ""}</p>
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
      <div className="logbar" aria-hidden="true">
        <span style={{ width: `${share * 100}%` }} />
      </div>
      <div className="faults">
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
    </li>
  );
}
