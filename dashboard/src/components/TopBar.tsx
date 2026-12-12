// The top bar: what this page is, the way to the shop, what is running,
// and whether the live stream is up.

import { shopPageUrl } from "../links.ts";
import type { StreamState } from "../state/reducer.ts";

const streamWords: Record<StreamState, string> = {
  connecting: "Connecting",
  syncing: "Catching up",
  live: "Live",
  reconnecting: "Reconnecting",
};

interface Props {
  stream: StreamState;
  /** What runs on this machine, in words; undefined until known. */
  setup?: string | undefined;
  /** The public demo (keellab -public): the shop is reached through keellab. */
  publicDemo?: boolean;
}

export function TopBar({ stream, setup, publicDemo = false }: Props) {
  return (
    <header className="topbar">
      <div className="topbar-inner">
        <div className="brand">
          {/* The mark: a hull section with its keel. Plain geometry. */}
          <svg className="mark" viewBox="0 0 20 20" aria-hidden="true">
            <path d="M2 6h16l-5.5 6H7.5z" />
            <path d="M9 12h2v5H9z" />
          </svg>
          <span className="brand-name">Keel</span>
          <span className="brand-page">Control room</span>
        </div>
        <nav className="pages" aria-label="Pages">
          <a href="/" aria-current="page">
            Cluster
          </a>
          <a href={shopPageUrl(window.location, undefined, publicDemo)}>Shop</a>
        </nav>
        <div className="topbar-end">
          {setup ? <span className="setup">{setup}</span> : null}
          <p className="stream" data-stream={stream} role="status" aria-live="polite">
            <span className="stream-dot" aria-hidden="true" />
            <span>
              <span className="visually-hidden">Event stream: </span>
              {streamWords[stream]}
            </span>
          </p>
        </div>
      </div>
    </header>
  );
}

/**
 * Shown while the stream is down but the node still answers: the page is
 * behind and says so. When the node is down too, the status already says
 * that, so the banner stays out of the way.
 */
export function StreamBanner({ stream, nodeUp }: { stream: StreamState; nodeUp: boolean }) {
  if (stream !== "reconnecting" || !nodeUp) return null;
  return (
    <p className="banner" role="alert">
      Lost the live event stream. Reconnecting; the page re-reads the node's state once it is back, so nothing is shown twice or skipped.
    </p>
  );
}
