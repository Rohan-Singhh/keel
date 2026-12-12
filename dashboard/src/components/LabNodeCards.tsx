// The three lab nodes, side by side on the band, one card each: what the
// node is doing (role, term, how far its log has come) and its two fault
// buttons. The leader's card carries an amber edge and top line; when
// leadership moves, the amber fades from the old leader's card into the
// new one's, so the eye follows the failover. Under reduced motion it
// switches at once; the status line tells the story in words.

import type { LabCluster, LabNode } from "../api/types.ts";
import { formatNumber, hostOf } from "../format.ts";
import { cardState, logShare } from "../state/lab.ts";
import type { LabAction, LabState } from "../state/useLab.ts";

export function LabNodeCards({ lab }: { lab: LabState }) {
  const cluster = lab.cluster;
  return (
    <section className="nodes" aria-labelledby="nodes-title">
      <h2 id="nodes-title" className="visually-hidden">
        Nodes
      </h2>
      {cluster === undefined ? (
        <div className="nodes-empty">
          <p className="nodes-empty-title">keellab is not answering</p>
          <p>The cards come back as soon as it does.</p>
        </div>
      ) : (
        <ul className="node-grid">
          {cluster.nodes.map((n) => (
            <LabNodeCard key={n.id} node={n} cluster={cluster} lab={lab} />
          ))}
        </ul>
      )}
    </section>
  );
}

const pendingWords: Record<LabAction, string> = { kill: "Killing…", restart: "Restarting…", cut: "Cutting…", heal: "Healing…" };

function LabNodeCard({ node, cluster, lab }: { node: LabNode; cluster: LabCluster; lab: LabState }) {
  const state = cardState(node, cluster);
  const st = node.status ?? lab.lastKnown[node.id];
  const stale = node.status === undefined;
  const pending = lab.pending[node.id];
  const error = lab.errors[node.id];
  const share = logShare(st, cluster);
  const noteId = `node-note-${node.id}`;

  const button = (action: LabAction, label: string) => (
    <button type="button" className="fault" disabled={pending !== undefined} aria-describedby={noteId} onClick={() => lab.press(node.id, action)}>
      {pending === action ? pendingWords[action] : label}
    </button>
  );

  return (
    <li className="node" data-node={node.id} data-kind={state.kind}>
      <div className="node-head">
        <h3 className="node-name">
          <span className="node-id">{node.id}</span>
          <span className="node-addr">{hostOf(node.url)}</span>
        </h3>
        {/* Keyed by state: a new badge plays its entrance once. */}
        <span key={state.kind} className="role" data-kind={state.kind}>
          {state.badge}
        </span>
      </div>
      <p id={noteId} className="node-note">
        {state.note}
      </p>
      {stale && st !== undefined ? <p className="visually-hidden">Last known values:</p> : null}
      <dl className="facts" data-stale={stale || undefined}>
        <div>
          <dt>Term</dt>
          <dd>{st ? formatNumber(st.term) : "–"}</dd>
        </div>
        <div>
          <dt>Committed</dt>
          <dd>{st ? formatNumber(st.commit_index) : "–"}</dd>
        </div>
        <div>
          <dt>Applied</dt>
          <dd>{st ? formatNumber(st.applied_index) : "–"}</dd>
        </div>
      </dl>
      <div className="logbar" aria-hidden="true">
        <span style={{ width: `${share * 100}%` }} />
      </div>
      <div className="faults">
        {node.process === "stopped" ? button("restart", "Restart") : button("kill", "Kill")}
        {node.cut ? button("heal", "Heal") : button("cut", "Cut network")}
      </div>
      {error !== undefined ? (
        <p className="hint error" role="alert">
          {error}
        </p>
      ) : null}
    </li>
  );
}
