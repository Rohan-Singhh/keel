// The step track: one segment per step, joined into a line because the
// steps are a sequence. Each segment's state is in its colour AND in words
// under it, so the track reads without colour too.

import { stepWords } from "../format.ts";
import type { StepRow } from "../state/reducer.ts";

/**
 * `over`: the order has finished (completed, failed or refunded). A step
 * still pending then will never run, so it reads "skipped", not "waiting".
 */
export function Track({ steps, over = false }: { steps: StepRow[]; over?: boolean }) {
  return (
    <span className="track" style={{ gridTemplateColumns: `repeat(${steps.length}, minmax(0, 1fr))` }}>
      {steps.map((s, i) => (
        <span key={i} className="step" data-status={s.status}>
          <span className="step-bar" aria-hidden="true" />
          <span className="step-name">{s.name}</span>
          <span className="step-state">
            {over && s.status === "pending" ? "skipped" : (stepWords[s.status] ?? s.status)}
            {s.attempt > 1 ? <span className="step-try">, try {s.attempt}</span> : null}
          </span>
        </span>
      ))}
    </span>
  );
}

/** Has this workflow stopped for good? */
export const isOver = (status: string) => status !== "running" && status !== "compensating";

/** A small coloured label for a workflow's status. */
export function StatusPill({ status, words }: { status: string; words: string }) {
  return (
    <span className="pill" data-status={status}>
      {words}
    </span>
  );
}
