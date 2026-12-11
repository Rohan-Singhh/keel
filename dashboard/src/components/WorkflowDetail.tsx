// One order's full history (PRD P1). The event stream carries no history,
// so this reads GET /v1/workflows/{id}: once when opened, and again
// whenever the order's row changes.

import { useEffect, useRef, useState } from "react";
import type { KeelApi } from "../api/http.ts";
import type { HistoryEntry, WorkflowView } from "../api/types.ts";
import { formatTime, stepWords, workflowWords } from "../format.ts";
import { workflowLabel } from "../state/describe.ts";
import type { WorkflowRow } from "../state/reducer.ts";
import { Panel } from "./Panel.tsx";
import { isOver, StatusPill, Track } from "./Track.tsx";

interface Props {
  keel: KeelApi;
  id: string;
  row: WorkflowRow | undefined; // undefined once it drops out of the kept rows
  onClose: () => void;
}

export function WorkflowDetail({ keel, id, row, onClose }: Props) {
  const [view, setView] = useState<WorkflowView | undefined>(undefined);
  const [error, setError] = useState<string | undefined>(undefined);
  const heading = useRef<HTMLHeadingElement>(null);

  // A cheap fingerprint of the row: re-read the history when it changes.
  const version = row ? `${row.status}:${row.currentStep}:${row.steps.map((s) => `${s.status}${s.attempt}`).join(",")}` : "";

  useEffect(() => {
    const stop = new AbortController();
    keel
      .workflow(id, stop.signal)
      .then((w) => {
        setView(w);
        setError(undefined);
      })
      .catch((err: unknown) => {
        if (!stop.signal.aborted) setError(err instanceof Error ? err.message : String(err));
      });
    return () => stop.abort();
  }, [keel, id, version]);

  // Move focus to the panel when an order is opened, so keyboard and
  // screen-reader users land on what they asked for.
  useEffect(() => heading.current?.focus(), [id]);

  const shown = view?.id === id ? view : undefined;
  const title = shown ? `Order ${workflowLabel(shown)}` : `Order ${row?.label ?? ""}`;
  return (
    <Panel
      id="detail"
      className="detail"
      title={title}
      headingRef={heading}
      meta={
        <button type="button" className="ghost" onClick={onClose}>
          Close
        </button>
      }
    >
      <div className="detail-body">
        {error !== undefined ? <p className="error">Could not read this order: {error}</p> : null}
        {shown === undefined ? (
          error === undefined ? <p className="muted">Reading its history…</p> : null
        ) : (
          <>
            <div className="detail-summary">
              <StatusPill status={shown.status} words={workflowWords[shown.status] ?? shown.status} />
              {shown.error ? <p className="detail-error">{shown.error}</p> : null}
            </div>
            {row ? <Track steps={row.steps} over={isOver(shown.status)} /> : null}
            <ol className="history">
              {(shown.history ?? []).map((h, i) =>
                // "step started" is always followed by "attempt 1 started";
                // showing both says the same thing twice.
                h.kind === "step_started" ? null : (
                  <li key={i} data-kind={h.kind}>
                    <time dateTime={new Date(h.at).toISOString()}>{formatTime(h.at)}</time>
                    <span>
                      {historyText(h, shown)}
                      {h.worker ? <span className="history-worker"> on {h.worker}</span> : null}
                    </span>
                  </li>
                ),
              )}
            </ol>
            <p className="detail-id">Workflow {shown.id}</p>
          </>
        )}
      </div>
    </Panel>
  );
}

/** A history entry in words: "reserve: attempt 2 failed (out of stock)". */
function historyText(h: HistoryEntry, w: WorkflowView): string {
  const step = h.step === undefined ? undefined : (w.steps[h.step]?.name ?? `step ${h.step}`);
  const why = h.error ? ` (${h.error})` : "";
  const undo = h.undo ? "undo " : "";
  const words: Record<string, string> = {
    workflow_started: "Order placed",
    step_started: "started",
    attempt_started: `${undo}attempt ${h.attempt ?? "?"} started`,
    attempt_failed: `${undo}attempt ${h.attempt ?? "?"} failed${why}`,
    lease_expired: `${undo}attempt ${h.attempt ?? "?"} timed out (lease expired)`,
    step_done: stepWords.done!,
    step_failed: `failed for good${why}`,
    timer_set: "timer set",
    timer_fired: "timer fired",
    compensation_started: "undo started",
    compensation_done: "undone",
    compensation_failed: `undo failed${why}`,
    ignored: `ignored${why}`,
    workflow_completed: "Order completed",
    workflow_failed: "Order failed",
    workflow_compensated: "Order refunded",
  };
  const text = words[h.kind] ?? h.kind;
  return step === undefined ? text : `${step}: ${text}`;
}
