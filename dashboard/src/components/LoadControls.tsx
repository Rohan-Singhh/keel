// The rate, Start or Stop load, Verify, and what the load generator is
// doing right now. Start and Stop are one button: it names the action the
// load can take next.

import { useId } from "react";
import type { LoadStatus } from "../api/types.ts";
import { formatNumber } from "../format.ts";
import { LOAD, RATES, VERIFY_WAIT_MS, type useLoadControls } from "../state/useLoadControls.ts";

interface Props {
  load: LoadStatus | undefined;
  ready: boolean;
  controls: ReturnType<typeof useLoadControls>;
}

export function LoadControls({ load, ready, controls }: Props) {
  const { busy, error, rate, setRate, start, stop, verify } = controls;
  const down = ready && load === undefined;
  const running = load?.running === true;
  const name = useId();
  // While load runs, show the rate it runs at, not the one picked for next time.
  const shownRate = running ? load.perSecond : rate;

  return (
    <section className="controls" aria-label="Load">
      <div className="controls-row">
        <fieldset className="rate" disabled={down || running || busy !== undefined}>
          <legend>Orders per second</legend>
          <div className="segmented">
            {RATES.map((r) => (
              <label key={r}>
                <input type="radio" name={name} value={r} checked={shownRate === r} onChange={() => setRate(r)} />
                <span>{r}</span>
              </label>
            ))}
          </div>
        </fieldset>
        {running ? (
          <button type="button" className="primary" onClick={stop} disabled={down || busy !== undefined}>
            {busy === "stop" ? "Stopping…" : "Stop load"}
          </button>
        ) : (
          <button type="button" className="primary" onClick={start} disabled={down || busy !== undefined}>
            {busy === "start" ? "Starting…" : "Start load"}
          </button>
        )}
        <button type="button" className="outline" onClick={verify} disabled={down || busy !== undefined}>
          {busy === "verify" ? "Verifying…" : "Verify"}
        </button>
      </div>
      <p className="controls-note" data-running={running || undefined}>
        {note(load, ready, busy === "verify")}
      </p>
      {error !== undefined ? (
        <p className="error" role="alert">
          {error}
        </p>
      ) : null}
    </section>
  );
}

function note(load: LoadStatus | undefined, ready: boolean, verifying: boolean): string {
  if (!ready) return "Asking the order app…";
  if (load === undefined) return "The order app is not answering on port 3000. npm run demo:one starts it.";
  if (verifying) return `Letting running orders finish (up to ${VERIFY_WAIT_MS / 1000} s), then checking every order against its side effects.`;
  const placed = `${formatNumber(load.submitted)} ${load.submitted === 1 ? "order" : "orders"}`;
  const failed = load.failed > 0 ? ` ${formatNumber(load.failed)} could not be placed.` : "";
  if (load.running) return `Placing ${load.perSecond} orders a second. ${placed} so far.${failed}`;
  if (load.total === 0) return `Places orders through the shop until you stop it (at most ${formatNumber(LOAD.total)}).`;
  return `Stopped. The last run placed ${placed}.${failed}`;
}
