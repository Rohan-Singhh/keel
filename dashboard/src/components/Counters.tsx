// The totals strip: four counters. Each says where its number comes from: Submitted and
// Completed are live (node stats, read every second); Lost and Duplicated
// exist only once the order app's checker has run (Verify).

import type { StatsView } from "../api/types.ts";
import { formatNumber, formatTime } from "../format.ts";
import type { Checked } from "../state/useLoadControls.ts";
import { effectsVerdict, failedSubmitsNote, unexpectedRefundsNote } from "../state/verdict.ts";

interface Props {
  stats: StatsView | undefined;
  checked: Checked | undefined;
}

export function Counters({ stats, checked }: Props) {
  const w = stats?.workflows;
  const submitted = w ? Object.values(w).reduce((a, b) => a + b, 0) : undefined;
  const refunded = w?.compensated ?? 0;
  const r = checked?.report;
  // Stray effects and unreadable lines also make Duplicated bad (review
  // fix, stage 4): otherwise the page could show green over a problem.
  const effects = r ? effectsVerdict(r) : undefined;
  const checkedNote = checked ? `Checked ${formatTime(checked.at)}, ${formatNumber(checked.report.submitted)} orders` : "Press Verify to check";

  return (
    <section className="totals" aria-label="Totals">
      <dl className="counter-grid">
        <Counter label="Submitted" value={submitted} note="Live" />
        <Counter label="Completed" value={w?.completed} note={refunded > 0 ? `Live, plus ${formatNumber(refunded)} refunded` : "Live"} />
        <Counter label="Lost" value={r?.lost} note={[lostNote(checked) ?? checkedNote, r && failedSubmitsNote(r), r && unexpectedRefundsNote(r)].filter(Boolean).join("; ")} state={verdict(r?.lost)} />
        <Counter label="Duplicated" value={r?.duplicated} note={effects?.problems.length ? `${effects.problems.join("; ")} (${checkedNote.toLowerCase()})` : checkedNote} state={effects?.state} />
      </dl>
    </section>
  );
}

const verdict = (n: number | undefined) => (n === undefined ? undefined : n === 0 ? "good" : "bad");

function Counter({ label, value, note, state }: { label: string; value: number | undefined; note: string; state?: "good" | "bad" | undefined }) {
  return (
    <div className="counter" data-state={state}>
      <dt>{label}</dt>
      <dd>
        {/* Keyed by the value: a new number is a new element and plays a
            short tick, so a changing counter is seen to change. */}
        <span key={value ?? "none"} className="counter-value">
          {value === undefined ? "–" : formatNumber(value)}
        </span>
        <span className="counter-note">{note}</span>
      </dd>
    </div>
  );
}

/** When orders were lost, say why: the checker's breakdown. */
function lostNote(checked: Checked | undefined): string | undefined {
  const r = checked?.report;
  if (r === undefined || r.lost === 0) return undefined;
  const parts = [
    r.unfinished > 0 ? `${r.unfinished} still running` : "",
    r.failed > 0 ? `${r.failed} failed` : "",
    r.missingWorkflows > 0 ? `${r.missingWorkflows} unknown to the node` : "",
    r.missingEffects > 0 ? `${r.missingEffects} missing an effect` : "",
  ].filter(Boolean);
  return `${parts.join(", ")} (checked ${formatTime(checked!.at)})`;
}
