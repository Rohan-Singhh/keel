// The newest orders, each as a track of its steps that fills in as the
// steps finish. Click one for its full history.

import { memo } from "react";
import { formatTime, workflowWords } from "../format.ts";
import type { StepRow, WorkflowRow } from "../state/reducer.ts";
import { Panel } from "./Panel.tsx";
import { isOver, StatusPill, Track } from "./Track.tsx";

interface Props {
  rows: WorkflowRow[];
  selected: string | undefined;
  onSelect: (id: string) => void;
  live: boolean;
}

// The empty state teaches the track before any order exists.
const exampleSteps: StepRow[] = ["charge", "reserve", "email", "courier"].map((name) => ({ name, status: "pending", attempt: 0 }));

export function WorkflowList({ rows, selected, onSelect, live }: Props) {
  return (
    <Panel id="orders" className="orders" title="Orders" meta={rows.length > 0 ? "Newest first. Select one for its history." : undefined}>
      {rows.length === 0 ? (
        <div className="empty">
          <div className="empty-track" aria-hidden="true">
            <Track steps={exampleSteps} />
          </div>
          <p className="empty-title">{live ? "No orders yet" : "Waiting for the event stream"}</p>
          <p>{live ? "Press Start load, or place one in the shop. Each order fills this track as its steps finish." : "Orders appear here as soon as the page is connected to the node."}</p>
        </div>
      ) : (
        <ol className="order-list">
          {rows.map((row) => (
            <OrderRow key={row.id} row={row} selected={row.id === selected} onSelect={onSelect} />
          ))}
        </ol>
      )}
    </Panel>
  );
}

// memo: under load most rows do not change between frames, so they need
// not re-render. onSelect is a stable setState, so the props compare equal.
const OrderRow = memo(function OrderRow({ row, selected, onSelect }: { row: WorkflowRow; selected: boolean; onSelect: (id: string) => void }) {
  return (
    <li>
      <button type="button" className="order" aria-pressed={selected} onClick={() => onSelect(row.id)}>
        <span className="order-head">
          <span className="order-who">
            <span className="order-id">{row.label}</span>
            {row.startedAt > 0 ? (
              <time className="order-when" dateTime={new Date(row.startedAt).toISOString()}>
                {formatTime(row.startedAt)}
              </time>
            ) : null}
          </span>
          <StatusPill status={row.status} words={workflowWords[row.status] ?? row.status} />
        </span>
        <Track steps={row.steps} over={isOver(row.status)} />
      </button>
    </li>
  );
});
