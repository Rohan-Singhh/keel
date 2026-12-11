// The page: one screen, top to bottom in the order a viewer needs it.
// Is the node healthy? Are orders flowing? Did anything get lost or done
// twice? Layout only; the data comes from useControlRoom.

import { useState } from "react";
import { Counters } from "./components/Counters.tsx";
import { EventFeed } from "./components/EventFeed.tsx";
import { LoadControls } from "./components/LoadControls.tsx";
import { NodeCards } from "./components/NodeCards.tsx";
import { StatusLine } from "./components/StatusLine.tsx";
import { StreamBanner, TopBar } from "./components/TopBar.tsx";
import { WorkflowDetail } from "./components/WorkflowDetail.tsx";
import { WorkflowList } from "./components/WorkflowList.tsx";
import { visibleWorkflows } from "./state/reducer.ts";
import { useControlRoom } from "./state/useControlRoom.ts";

export function App() {
  const { keel, stream, polled, controls } = useControlRoom();
  const [selected, setSelected] = useState<string | undefined>(undefined);

  return (
    <>
      <TopBar stream={stream.stream} />
      <main className="page">
        <StreamBanner stream={stream.stream} nodeUp={polled.cluster !== undefined} />
        <div className="hero">
          <StatusLine cluster={polled.cluster} ready={polled.ready} />
          <LoadControls load={polled.load} ready={polled.ready} controls={controls} />
        </div>
        <Counters stats={polled.stats} checked={controls.checked} />
        <div className="board" data-detail={selected !== undefined || undefined}>
          <WorkflowList rows={visibleWorkflows(stream, 10)} selected={selected} onSelect={setSelected} live={stream.stream === "live"} />
          {selected !== undefined ? (
            <WorkflowDetail keel={keel} id={selected} row={stream.workflows[selected]} onClose={() => setSelected(undefined)} />
          ) : null}
          <NodeCards cluster={polled.cluster} />
          <EventFeed feed={stream.feed} live={stream.stream === "live"} />
        </div>
      </main>
    </>
  );
}
