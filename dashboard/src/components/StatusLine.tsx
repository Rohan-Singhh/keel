// The cluster status: the first thing a viewer reads. With the lab, a
// second line tells the last change of leader with keellab's measured time;
// it is a live region, so a screen reader hears each failover once.

import type { ClusterStatus } from "../state/cluster.ts";

interface Props {
  status: ClusterStatus | undefined; // undefined: no answer yet
  story?: string | undefined;
  storyKey?: number | undefined; // changes when the story does, to replay its entrance
}

export function StatusLine({ status, story, storyKey }: Props) {
  const s = status ?? { level: "wait", title: "Checking", detail: "Asking the cluster how it is." };
  return (
    <div className="status" data-level={s.level}>
      <h1 className="status-title">
        <span className="status-dot" aria-hidden="true" />
        {s.title}
      </h1>
      <p className="status-detail">{s.detail}</p>
      <p className="story" aria-live="polite">
        {story ? (
          <span key={storyKey} className="story-text">
            {story}
          </span>
        ) : null}
      </p>
    </div>
  );
}
