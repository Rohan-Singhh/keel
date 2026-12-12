// The live event stream, newest first, in words. Not a live region: under
// load it changes many times a second, which would flood a screen reader.

import { memo } from "react";
import { formatNumber, formatTime } from "../format.ts";
import type { FeedItem } from "../state/reducer.ts";
import { Panel } from "./Panel.tsx";

export function EventFeed({ feed, live }: { feed: FeedItem[]; live: boolean }) {
  return (
    <Panel id="feed" className="feed" title="Log" meta={feed.length > 0 ? "Every committed change, newest first" : undefined}>
      {feed.length === 0 ? (
        <div className="empty">
          <p className="empty-title">{live ? "Quiet" : "Not connected"}</p>
          <p>Every change the node applies to its log shows up here as it happens.</p>
        </div>
      ) : (
        <ol className="feed-list">
          {feed.map((item) => (
            <FeedRow key={item.index} item={item} />
          ))}
        </ol>
      )}
    </Panel>
  );
}

// Keyed by log index, so an entry is created once. Only the top entry
// plays the arrival highlight (CSS :first-child on mount).
const FeedRow = memo(function FeedRow({ item }: { item: FeedItem }) {
  return (
    <li className="feed-item" data-tone={item.tone}>
      <span className="feed-dot" aria-hidden="true" />
      <span className="feed-text">{item.text}</span>
      <span className="feed-meta">
        <time dateTime={new Date(item.at).toISOString()}>{formatTime(item.at)}</time>
        <span className="feed-index">
          <span className="visually-hidden">log index </span>#{formatNumber(item.index)}
        </span>
      </span>
    </li>
  );
});
