# Stage 4 design: the control room

Scope: one node. A single web page that shows what Keel is doing while it does it: the node, the cluster status, the order counters, each order moving through its four steps, and the raw event stream. It drives the order app's load API (start, stop, verify). Kill, Restart and Cut network are drawn but disabled until stage 5 brings the three-node lab. Covers PRD section 5.7 (control room), P0 and the P1 "click a workflow to see its full history". Binding rules come from [00-cross-stage-decisions.md](00-cross-stage-decisions.md), sections 3, 4, 7 and 8.

## What stage 4 must prove

1. The page shows the node's state **as it changes**, from `GET /v1/events`, not by reloading.
2. The page never shows a state that the node never had: after a missed stretch of events (a `resync`, a dropped connection) it re-reads state instead of guessing.
3. Every number on the page says where it came from. Lost and duplicated come only from the checker (`POST /load/verify`); the page never invents them.
4. Stage 5 can add three nodes and the lab buttons without rewriting the page: node cards are drawn from a list, cluster status is computed from that list, and every lab action goes through one module.

## Who looks at it, and what they must see

The owner, sharing a screen in an interview, and the person watching. They need, in this order: is the node healthy; are orders flowing; did any order get lost or done twice. So the page reads top to bottom as **status → controls → counters → orders → node and events**. The one strong idea is the order track: each order is a row of four segments (charge, reserve, email, courier) that fill as the steps finish, the same track the shop page already uses, so the two pages tell one story.

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| Poll `GET /v1/workflows/{id}` for every order every second | Simple, no stream code | Rejected: the PRD asks for a live feed of events, and polling hides the thing the demo is about (each ack moving an order) |
| Browser `EventSource` | Built in, reconnects by itself | Rejected: it reconnects silently, so the page would not know it missed events and must resync. Also not available in Node, so the client could not be tested against a real keeld in vitest |
| **`fetch` + a small SSE parser** | ~60 lines we own | **Chosen.** The page knows exactly when the stream opens, ends or fails; the parser is a pure function with unit tests; the same code runs in the smoke test under Node |
| Derive every counter from the stream | One source of truth | Rejected: the stream only shows changes *after* the page connected. Counts of workflows that changed before that cannot be derived. Counters come from `GET /v1/stats`, refreshed every second |
| **Stream for changes, snapshots for totals** | Two sources | **Chosen.** Each number has one stated source (table below) |
| A state library (Redux, Zustand) | Familiar | Rejected: runtime dependencies are only `react` and `react-dom`. `useReducer` with a pure reducer is enough and is what the tests exercise |
| Detail of a clicked order in a modal | Familiar | Rejected: rows churn under load (ten new orders a second), and a modal blocks the live view. The detail is a panel beside the list that keeps the chosen order even after its row scrolls out |

## Screen

```
 Keel control room                                     Stream: live
 Healthy. One node; n1 is the leader of term 0.

 [Start load] [Stop load] [Verify]   Placing 10 orders a second, 132 so far

 Submitted     Completed      Lost              Duplicated
 1,204         1,180          0                 0
 live          +2 refunded    checked 14:02:11  checked 14:02:11

 Orders (newest first)                      | Node n1                 Leader
 o-lx3k  running                            | term 0, commit 5,231, applied 5,231
 [charge][reserve][email ][courier]         | [Kill] [Restart] [Cut network]  (disabled)
  done    try 2    .       .                | Needs the 3-node lab (stage 5).
 o-lx3j  completed                          |
 [██████][███████][██████][███████]         | Events (newest first)
                                            | 14:02:13  #5231  email done, o-lx3j
 Order o-lx3j (history, after a click)      | 14:02:13  #5230  reserve failed, try 2: ...
 ...                                        | ...
```

- **Mobile first.** Below 60rem everything is one column in the order above: status, controls, counters (two by two), node, orders, order detail, events. From 60rem the orders take the wide left column and the node card and events sit in a right rail.
- **Colour carries state only**, from the shop page's harbor palette: grey paper, navy ink, signal yellow for "in motion" (a running step, the leader badge, the primary action), deep blue for done, red for failed, lost or down. Everything else is ink on paper.
- **Motion only where it explains something**: a step segment's fill changes colour over 200 ms (a job moving); the leader badge and a node card's role animate when the role changes (stage 5's failover); the newest event row fades from yellow to paper. All of it is off under `prefers-reduced-motion`.
- **Accessibility**: real headings and lists; each step segment has its name and state as text, not only colour; visible focus ring; the stream status is a polite live region (the event feed is not, it would flood a screen reader); disabled lab buttons point to their hint with `aria-describedby`.

## Data sources

| On screen | Source | Refreshed |
|---|---|---|
| Node card: id, role, term, commit index (`last_index`), applied index | `GET /v1/cluster` | every second |
| Cluster status line | computed from `/v1/cluster` (see below) | every second |
| Submitted, Completed (+ refunded) | `GET /v1/stats` → `workflows` counts | every second, and at once after a resync |
| Lost, Duplicated | `POST /shop/load/verify` (the order app's checker) | only when **Verify** is pressed |
| Load running, orders placed | `GET /shop/load` | every second |
| Order rows and their steps | snapshot (`GET /shop/orders`, then `GET /v1/workflows/{id}` for each), then every `/v1/events` frame | live |
| Retries ("try 2") | `attempt_started` entries in a snapshot's history, then the `job`, `jobs` and `dead` of each frame | live |
| Order detail (full history) | `GET /v1/workflows/{id}` | on click, and again when that order changes |
| Event feed | `/v1/events` frames | live |

"Submitted" before Verify is the number of workflows the node holds, which equals the orders the shop placed as long as only the shop starts workflows on this node (true in the demo). Submitted and Completed are captioned "live"; Lost and Duplicated show "not checked yet" until Verify, then the checker's numbers captioned with when they were checked and against how many orders. So no counter mixes two sources, and each says which one it has.

Polling pauses while the tab is hidden. Three small local requests a second is nothing for one laptop.

## How state is derived from the stream

All stream logic is one pure reducer (`dashboard/src/state/reducer.ts`). React only dispatches actions and draws the result. The reducer's state:

```
stream      "connecting" | "syncing" | "live" | "reconnecting"
applied     highest log index the page has applied (from a snapshot or a frame)
buffer      frames that arrived while a snapshot was loading
workflows   id → row: status, current step, and per step: status, attempt, last error
feed        the newest 40 described events
```

**Connecting and the snapshot.** The order matters, because the stream has no history: it starts at "now".

1. Open `GET /v1/events`. The node subscribes the stream *before* it writes the `: connected` comment, so once that comment arrives no later change can be missed. Action `opened` → `stream = "syncing"`, empty buffer.
2. Fetch the snapshot: `GET /v1/stats` (its `applied_index` is A), then the shop's 20 newest orders and each one's workflow. Frames arriving meanwhile go into `buffer`.
3. Action `snapshot {applied: A, workflows}`: merge the snapshot rows into `workflows`, set `applied = A`, then apply every buffered frame with `index > A` in order, and go `live`.

The workflow fetches in step 2 happen after the stats read, so they may already include some buffered frames (indexes A+1..B). Applying those frames again is harmless: a frame carries each changed workflow **as it is after the event**, and a job's `attempt` is an absolute number, so replaying frames A+1..B over the state at B ends at the state at B. Nothing in a frame is a "+1".

**Live.** Each frame (action `frame`):
- **Dedupe:** a frame whose `index <= applied` is dropped. The log index is the identity of an event.
- Each workflow in `frame.workflows` replaces that row's status, current step and step statuses, and keeps the attempts the page already knows. A workflow the page has never seen is added (an order placed after the snapshot).
- Each job in `frame.job`, `frame.jobs` (a lease), `frame.dead` that belongs to a workflow step (not an undo job) sets that step's `attempt` and `lastError`. `attempt > 1` is drawn as "try 2".
- The frame is described in words and put at the top of the feed. Heartbeats and lease requests that handed out nothing change no order, so they are left out of the feed (they still move `applied`). The feed keeps 40 entries.
- Rows are kept for the 30 newest workflows; 8 are drawn.

**Resync.** An `event: resync` message means the node threw away frames this page had not read yet (its buffer of 256 filled). Action `resync` → `stream = "syncing"`, empty buffer, a feed line saying so, and the hook fetches a new snapshot exactly as in step 2. Stats are re-read at once too.

**Reconnect.** If the stream ends or fails (node stopped, network), action `closed` → `stream = "reconnecting"`, and the hook opens a new stream after 1 s, then 2 s, 4 s, capped at 5 s. A new stream starts at step 1. The old `applied` stays, so any frame the new snapshot already covers is dropped by the dedupe rule.

## Cluster status line

`clusterStatus(cluster, reachable)` is a pure function:

| Condition | Line |
|---|---|
| `/v1/cluster` could not be fetched | **Node unreachable.** Start keeld, or check the proxy |
| nodes up (role not `down`) fewer than a majority of all nodes | **No majority.** Writes are refused |
| no node has role `leader` | **Electing.** No leader yet |
| otherwise | **Healthy.** Names the leader and the term |

With one node (stage 4) only the first and last rows can happen. Stage 5 fills the other two in without changing the function.

## Buttons: today and in stage 5

| Button | Stage 4 | Stage 5 |
|---|---|---|
| Start load | `POST /shop/load/start {total: 10000, perSecond: 10}` | same |
| Stop load | `POST /shop/load/stop` | same |
| Verify | `POST /shop/load/verify {waitMs: 10000}`; the button says "Verifying…" until the checker answers | same |
| Kill, Restart, Cut network | disabled, with "Needs the 3-node lab (stage 5)" | `keellab`'s lab API, through `src/api/lab.ts` |

`src/api/lab.ts` exports one `lab` object: `available`, `reason`, and `kill(nodeId)`, `restart(nodeId)`, `cut(nodeId)`, `heal(nodeId)`. Today `available` is false and every call rejects with the reason. Stage 5 replaces that object; no component changes.

## Dev wiring and ports

| Process | Port | Started by |
|---|---|---|
| `keeld` | 7070 | `go run ./cmd/keeld` or the demo script |
| order-flow app (shop + load API) | 3000 | `npm run app -w @keel/order-flow` |
| order-flow workers | none | `npm run workers -w @keel/order-flow` |
| dashboard (Vite dev server) | 5173 | `npm run dev -w dashboard` |

The page only uses paths on its own origin, so there is no CORS to configure: Vite proxies `/v1/*` to keeld (`KEEL_URL`, default `http://127.0.0.1:7070`) and `/shop/*` to the order app (`SHOP_URL`, default `http://127.0.0.1:3000`), dropping the `/shop` prefix. In stage 5 `keellab` serves the built page and does the same proxying, plus `/lab/*`.

`npm run demo:one` (root) builds keeld and the order app, starts keeld (data in `data/demo-one/`), the app, the workers and the Vite dev server, prints the URL, and on Ctrl-C stops all four. It is a plain Node script (`scripts/demo-one.mjs`) that spawns each program directly, with no shell, so killing a child kills that program on Windows too.

## Files

```
dashboard/
  index.html, vite.config.ts, tsconfig.json, vitest.config.ts, package.json
  src/main.tsx                 mounts <App>
  src/App.tsx                  the page layout; no logic
  src/api/types.ts             wire shapes (snake_case, as the node sends them)
  src/api/http.ts              getJSON / postJSON and the endpoints used
  src/api/sse.ts               SSE parser (pure) and openEventStream (fetch)
  src/api/lab.ts               the lab client; disabled until stage 5
  src/state/reducer.ts         stream → state: snapshot, frames, resync, dedupe
  src/state/describe.ts        a frame in words, for the feed
  src/state/cluster.ts         clusterStatus
  src/state/useControlRoom.ts  wires stream, snapshot, polling and the reducer
  src/components/*.tsx         one small component per box on the screen
  src/styles/tokens.css        the design tokens (CSS variables)
  src/styles/app.css           layout and components
  test/*.test.ts               reducer, parser, describe, cluster; smoke test against a real keeld
```

## Tests

| Test | Proves |
|---|---|
| SSE parser: frames split across chunks, comments, `event:` names, CRLF | The stream is read correctly whatever the chunking |
| Reducer: frames while syncing are buffered; snapshot applies only frames after its index | No missed and no double-counted events at connect |
| Reducer: a frame at or below `applied` changes nothing | Dedupe |
| Reducer: frames update status, step states and attempts; unknown workflows are added; rows are capped | Live derivation, retries visible |
| Reducer: `resync` and `closed` go back to buffering; a later snapshot catches up | Resync and reconnect |
| Feed: newest first, capped, heartbeats left out | Feed rules |
| `clusterStatus`: unreachable, healthy, electing, no majority | Status line, ready for stage 5 |
| Smoke (real keeld): open the stream, submit a job and start a workflow over HTTP, see their frames arrive and reduce to the right state | The client works against the real node, not just fixtures |

The page itself is checked by hand in a browser at desktop and mobile width (PRD section 9): every button clicked, no console errors.

## Known limits (also in `docs/LIMITS.md`)

- **The order list starts from the shop's 20 newest orders.** There is no workflow list endpoint on the node (stage 3 limit), so a workflow started by something else appears only once it changes.
- **Lost and duplicated are only as fresh as the last Verify.** They are the checker's numbers, not live ones.
- **Counters are polled** (once a second), not derived from the stream.
- **One stream, one node.** In stage 5 the page will need to pick which node to stream from and move when it dies; that is stage 5's design.
- **Under heavy load the feed is a sample, not a log.** It keeps 40 rows, and a slow browser tab will get `resync` and skip ahead.
- **No authentication**, like the rest of Keel. Anyone who can open the page can start load.
