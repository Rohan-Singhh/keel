// The page: one screen, top to bottom in the order a viewer needs it.
// The navy band first: is the cluster healthy, and what is each node
// doing? Then the light ground: are orders flowing, and did anything get
// lost or done twice? Layout only; the data comes from useControlRoom.

import { useState } from "react";
import { Counters } from "./components/Counters.tsx";
import { LabNodeCards } from "./components/LabNodeCards.tsx";
import { EventFeed } from "./components/EventFeed.tsx";
import { LoadControls } from "./components/LoadControls.tsx";
import { NodeCards } from "./components/NodeCards.tsx";
import { StatusLine } from "./components/StatusLine.tsx";
import { StreamBanner, TopBar } from "./components/TopBar.tsx";
import { WorkflowDetail } from "./components/WorkflowDetail.tsx";
import { WorkflowList } from "./components/WorkflowList.tsx";
import { clusterStatus, setupLine } from "./state/cluster.ts";
import { labStatus, leaderStory } from "./state/lab.ts";
import { visibleWorkflows } from "./state/reducer.ts";
import { useControlRoom } from "./state/useControlRoom.ts";

export function App() {
  const { keel, stream, polled, controls, lab } = useControlRoom();
  const [selected, setSelected] = useState<string | undefined>(undefined);
  // Lab mode once keellab has answered; otherwise the one-node view.
  const status = lab.present ? labStatus(lab.cluster) : polled.ready ? clusterStatus(polled.cluster) : undefined;
  const change = lab.cluster?.last_change;
  const setup = lab.present ? setupLine(lab.cluster?.nodes.length ?? 3, undefined) : setupLine(undefined, polled.cluster);

  return (
    <>
      <TopBar stream={stream.stream} setup={setup} publicDemo={lab.cluster?.public === true} />
      <main>
        {/* The bridge: is the cluster healthy, the load, and the nodes. */}
        <section className="bridge" aria-labelledby="status-title">
          <div className="bridge-inner">
            <div className="bridge-head">
              <StatusLine status={status} story={lab.present ? leaderStory(change, lab.cluster?.health) : undefined} storyKey={change?.elected_at || change?.lost_at} />
              <LoadControls load={polled.load} ready={polled.ready} controls={controls} />
            </div>
            {lab.present ? <LabNodeCards lab={lab} /> : <NodeCards cluster={polled.cluster} />}
          </div>
        </section>
        {/* The chart table: are orders flowing, and did any get lost or done twice? */}
        <div className="page">
          <StreamBanner stream={stream.stream} nodeUp={lab.present ? lab.cluster?.health === "healthy" : polled.cluster !== undefined} />
          <Counters stats={polled.stats} checked={controls.checked} />
          <div className="board" data-detail={selected !== undefined || undefined}>
            <WorkflowList rows={visibleWorkflows(stream, 10)} selected={selected} onSelect={setSelected} live={stream.stream === "live"} />
            {selected !== undefined ? (
              <WorkflowDetail keel={keel} id={selected} row={stream.workflows[selected]} onClose={() => setSelected(undefined)} />
            ) : null}
            <EventFeed feed={stream.feed} live={stream.stream === "live"} />
          </div>
        </div>
      </main>
    </>
  );
}
