// The three lab nodes, one card each: what the node is doing (role, term,
// how far its log has come) and the four fault buttons. One amber rail
// marks the leader; when leadership moves, the rail slides from the old
// leader's card to the new one, so the eye follows the failover. Under
// reduced motion it jumps; the status line tells the story in words.

import { useLayoutEffect, useRef, useState } from "react";
import type { LabCluster, LabNode } from "../api/types.ts";
import { formatNumber } from "../format.ts";
import { cardState, logShare } from "../state/lab.ts";
import type { LabAction, LabState } from "../state/useLab.ts";
import { Panel } from "./Panel.tsx";

export function LabNodeCards({ lab }: { lab: LabState }) {
  const cluster = lab.cluster;
  return (
    <Panel id="nodes" className="nodes" title="Nodes" meta="3-node lab">
      {cluster === undefined ? (
        <div className="empty">
          <p className="empty-title">keellab is not answering</p>
          <p>The cards come back as soon as it does.</p>
        </div>
      ) : (
        <NodeList cluster={cluster} lab={lab} />
      )}
    </Panel>
  );
}

function NodeList({ cluster, lab }: { cluster: LabCluster; lab: LabState }) {
  const list = useRef<HTMLUListElement>(null);
  const [rail, setRail] = useState<{ top: number; height: number } | undefined>(undefined);

  // Place the rail on the leader's card after every render (cards change
  // height as their notes change); keep it where it was, faded, while there
  // is no leader, so the next leader's rail slides from the old one.
  useLayoutEffect(() => {
    const li = list.current?.querySelector<HTMLElement>(`[data-node="${cluster.leader}"]`);
    if (li === null || li === undefined) return;
    const next = { top: li.offsetTop, height: li.offsetHeight };
    setRail((r) => (r !== undefined && r.top === next.top && r.height === next.height ? r : next));
  });

  return (
    <ul className="node-list lab" ref={list}>
      <li
        className="leader-rail"
        aria-hidden="true"
        data-on={cluster.leader !== "" || undefined}
        style={rail ? { transform: `translateY(${rail.top}px)`, height: rail.height } : { opacity: 0 }}
      />
      {cluster.nodes.map((n) => (
        <LabNodeCard key={n.id} node={n} cluster={cluster} lab={lab} />
      ))}
    </ul>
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
    <li className="node lab-node" data-node={node.id} data-kind={state.kind}>
      <div className="node-head">
        <h3 className="node-id">{node.id}</h3>
        {/* Keyed by state: a new badge plays its entrance once. */}
        <span key={state.kind} className="role" data-kind={state.kind}>
          {state.badge}
        </span>
      </div>
      <p id={noteId} className="node-note">
        {state.note}
      </p>
      <dl className="facts" data-stale={stale || undefined}>
        {stale && st !== undefined ? <span className="visually-hidden">Last known values:</span> : null}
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
        <span style={{ transform: `scaleX(${share})` }} />
      </div>
      <div className="faults">
        <div className="fault-buttons">
          {node.process === "stopped" ? button("restart", "Restart") : button("kill", "Kill")}
          {node.cut ? button("heal", "Heal") : button("cut", "Cut network")}
        </div>
        {error !== undefined ? (
          <p className="hint error" role="alert">
            {error}
          </p>
        ) : null}
      </div>
    </li>
  );
}
