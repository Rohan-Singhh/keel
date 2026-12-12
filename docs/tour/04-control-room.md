# Tour 4: the control room

Stage 4 answers one question: **how does a web page show a node's state as it changes, without ever showing a state the node never had?**

The answer in one line: the page treats the node's event stream as a log it reads from a known point. It opens the stream first, reads a snapshot second, and then applies only frames newer than the snapshot. Each frame is identified by its log index. A frame carries state, not increments, so applying one twice is harmless. When the page cannot be sure it saw every frame (a `resync` or a dropped connection), it does not guess: it reads a new snapshot.

Everything else is presentation: one screen, one accent colour, and a track per order that fills as its steps finish.

## The layers

```
dashboard/  (React + Vite, port 5173)
  components/   draw state; no fetching, no logic beyond wording
  state/        hooks: stream loop, polling, load buttons; pure reducer
  api/          wire types, SSE parser, HTTP clients, lab stub
     │  same origin: Vite proxies /v1 → keeld (7070), /shop → order app (3000)
engine/internal/api/events.go     GET /v1/events (SSE)
engine/internal/store/            Commit → Apply → publish(Change)
```

The page never talks to keeld or the order app directly, so there is no CORS. In stage 5, `keellab` serves the built page and proxies the same paths.

## File map

| File | Why it exists |
|---|---|
| `src/api/sse.ts` | **The SSE parser.** `SSEParser.push(chunk)` turns text chunks (split anywhere, LF or CRLF) into events and comments. `readEventStream` feeds it from `fetch`. Not `EventSource`: that reconnects silently, and the page must know when it may have missed something. |
| `src/state/reducer.ts` | **The rules.** Pure. Stream status, `applied`, the buffer, the workflow rows, the feed. Actions: `opened`, `frame`, `snapshot`, `resync`, `closed`. |
| `src/state/useEventStream.ts` | The loop around the reducer: open the stream, read a snapshot on `: connected` and on `resync`, reconnect with backoff (1, 2, 4, 5 s). A generation counter drops a snapshot that a newer one replaced. |
| `src/state/snapshot.ts` | `loadSnapshot`: stats first (its `applied_index` is the snapshot's index), then the shop's newest orders, then each workflow. |
| `src/state/describe.ts` | A frame in words for the feed ("charge done, o-1"). Heartbeats and empty leases return null. |
| `src/state/cluster.ts` | `clusterStatus`: unreachable, no majority, electing, healthy. Written for three nodes; one node only ever hits the first and last. |
| `src/state/usePolling.ts` | Cluster, stats and load status once a second; paused while the tab is hidden. |
| `src/state/useLoadControls.ts` | Start, Stop, Verify, the rate picker (2, 10, 50 a second) and the last checker report. |
| `src/api/http.ts` | `keelApi` and `shopApi`. A non-JSON answer (a proxy's 502 page) becomes `HttpError` with a readable message. |
| `src/api/lab.ts` | The one door for Kill, Restart and Cut network. Today a stub with `available: false`; stage 5 replaces it, and no component changes. |
| `src/components/*.tsx` | One small component per box. The navy band at the top holds `StatusLine`, `LoadControls` and the node cards (`LabNodeCards` with the lab, `NodeCards` without); the light ground below holds `Counters` (the totals strip), `WorkflowList`, `WorkflowDetail` and `EventFeed` (the panel titled Log). `Track.tsx` is the four-segment step track; `Panel.tsx` is the container on the light ground. |
| `src/styles/tokens.css` | Every colour, size, space and duration, with measured contrast ratios. The shop page copies these values. |
| `scripts/demo-one.mjs` | Builds and starts keeld, the order app, the workers and Vite; stops them all together. |

## Reading order

1. `src/api/types.ts`: what a frame looks like. Note what it does *not* carry: no history, no step payloads (stage 3 removed them from frames), and no workflow input or output and no job payloads or results (removed after the stage 4 review). An order's label comes from the snapshot's input or, in frames, from the workflow's idempotency key (the shop uses the order id).
2. `src/api/sse.ts` and `test/sse.test.ts`: twenty lines of parser, and the chunking cases that make it necessary.
3. `src/state/reducer.ts`, then `test/reducer.test.ts`, side by side. This is the stage. Read the tests as a specification.
4. `src/state/useEventStream.ts`: where `: connected` triggers the snapshot, and why the order matters.
5. `test/smoke.test.ts`: the same code against a real keeld.
6. `App.tsx`, then any component. They are short on purpose.

## One event, from Apply to a pixel

A worker acks the `charge` step of order `o-42`.

1. **Engine.** `queue.Ack` builds a `job_acked` event and calls `store.Commit`. The log syncs it (index 5231). Under the store's lock, `State.Apply` marks the job done, marks step 0 done, and creates the `reserve` job (stage 3: one record). The `Result` lists the touched job and the workflow's summary.
2. **Publish.** Still under the lock, `Commit` calls `publish(Change{Index: 5231, ...})`. Each subscriber has a channel of 256; `publish` never blocks. A full channel gets a single `resync` marker instead.
3. **Wire.** `api/events.go` takes the change from its subscription, turns it into a `changeView` and writes `data: {"index":5231,"type":"job_acked","job":{...},"created":[...],"workflows":[{...}]}` and a blank line, then flushes.
4. **Proxy.** Vite passes the bytes on unchanged to the browser's `fetch`.
5. **Parse.** `readEventStream` decodes the bytes to text; `SSEParser.push` may get half a frame now and the rest later. Once it sees the blank line it returns `{kind: "event", event: "message", data: "..."}`.
6. **Dispatch.** `useEventStream` parses the JSON and dispatches `{type: "frame", frame}`.
7. **Reduce.** `applyFrame`: `5231 > applied`, so it applies. The workflow view replaces `o-42`'s row: step 0 `done`, step 1 `running`. The acked job's attempt goes to `noteAttempt`. `describe` writes "charge done, o-42" at the top of the feed. `applied = 5231`.
8. **Render.** React re-renders. Only rows whose objects changed re-render (`OrderRow` is memoized). In `o-42`'s row, the first segment's `data-status` changes from `running` to `done`.
9. **Pixel.** CSS turns that bar from amber to navy at once (no colour transition: amber fading into navy passes through olive): that change is the job moving on. The new log row arrives with a short grey fade, which `prefers-reduced-motion` turns off.

Two ways it could go wrong, and what happens:

- **The page connects in the middle of this.** The stream opens first and frames are buffered. The snapshot reads stats (say applied 5229), then the workflows, which may already include 5231. The reducer applies buffered frames above 5229. Frame 5231 is then applied over a row that already shows it, which changes nothing, because the frame says "step 0 is done", not "add one done step".
- **The browser tab is slow and 300 frames pile up.** The node drops this subscriber's backlog and sends `event: resync`. The reducer goes back to `syncing` and starts buffering again; the hook reads a new snapshot and re-reads stats at once. The feed skips ahead and says so; the rows and counters are right.

## Where each number comes from

| On screen | Source |
|---|---|
| Node card, cluster status | `GET /v1/cluster`, every second |
| Submitted, Completed | `GET /v1/stats` workflow counts, every second |
| Lost, Duplicated | the order app's checker, only when Verify is pressed; a dash until then |
| Order rows, feed | snapshot, then `/v1/events` |
| One order's history | `GET /v1/workflows/{id}` when opened, and again when its row changes |

No counter mixes two sources, and each one's caption says which it has.

## What the tests show

- `sse.test.ts`: frames split across chunks, CRLF, comments, named events.
- `reducer.test.ts`: buffering while syncing, applying only frames above the snapshot, dedupe by index, retries visible, unknown workflows added, rows capped, resync and reconnect.
- `describe.test.ts`, `cluster.test.ts`: wording and the four status cases.
- `http.test.ts`: paths, bodies, the `/shop` prefix, readable errors, and the lab stub refusing.
- `smoke.test.ts`: a real keeld. Open the stream, snapshot, start a workflow, nack then ack its charge, and see attempt 2, the error and "charge done" come out of the reducer.

The page itself was checked by hand at 1024 px and at 375 px: Start, Stop, Verify, opening and closing an order, keyboard focus, and the state with keeld down. No console errors from the app.

## Interview questions

**1. Why not just poll every workflow every second?**
It would work for 20 orders and hide what the demo is about: each ack moving an order. It also costs one request per order per second, and still misses short-lived states (a failed attempt that is retried within the second).

**2. Why `fetch` and a hand-written parser instead of `EventSource`?**
`EventSource` reconnects by itself and does not tell you whether you missed events in between. This page must know, because after a gap it has to re-read state. A `fetch` stream ends visibly. The parser is a pure function, so it is unit tested, and the same code runs in Node for the smoke test.

**3. Why open the stream before reading the snapshot?**
The stream has no history; it starts at "now". If you read the snapshot first, events committed between the snapshot and the stream opening are lost. The node subscribes before it writes `: connected`, so after that comment nothing can be missed. Frames that arrive during the snapshot are buffered and applied if they are newer than it.

**4. How do you avoid counting an event twice?**
Two ways. The log index is the identity of an event, and the reducer drops any frame at or below `applied`. And frames carry state, not deltas: "step 0 is done, attempt 2", never "one more done step". Applying a state twice gives the same state.

**5. What does `resync` mean, and why not make the buffer bigger?**
The node gave up on this subscriber because it fell 256 changes behind. A bigger buffer only delays it; a slow reader must never slow down commits (stage 2 decision). The page answers with a new snapshot. Correctness comes from the snapshot, not from the stream being complete.

**6. Why are the counters polled instead of derived from the stream?**
The stream only shows changes after the page connected. Totals of things that happened before cannot be derived from it. So totals come from `/v1/stats`, and the stream is used for what it is good at: showing change.

**7. Why are Lost and Duplicated not live?**
Only the checker can know them: it compares every order the shop placed against the node's workflows and the effects file. That takes a few seconds and waits for running orders to finish. A live "0 lost" the page made up would be a lie, so the page shows a dash until Verify and then says when the check ran and across how many orders.

**8. What happens in stage 5, when the node the page streams from dies?**
The stream ends, the page goes to "reconnecting", and the next connect must go to a live node; `keellab` will proxy to one. The snapshot after reconnect makes the page right again. Node cards are drawn from `/v1/cluster`'s list and the lab buttons go through `lab.ts`, so neither needs a rewrite.

**9. How did you keep it fast under load?**
The reducer keeps 30 rows and 40 feed entries; the page draws 10 rows. Rows are memoized and keyed by workflow id, feed rows by log index, so a frame re-renders only what it touched. Polling pauses in a hidden tab. At 50 orders a second the page stays smooth on a laptop.

**10. Why no UI kit or chart library?**
The page is one screen with a handful of components. The step track is a CSS grid of four bars; the counters are a `dl`. A kit would add more code than the page has, and hide the decisions this tour is about.

## Exercises (you write these)

1. **Pause the feed.** Add a "Pause" toggle to the event feed. While paused the feed list must not move, but the order rows and counters keep updating, and on resume the feed shows the newest 40 again. Decide where the state lives (reducer or component) and write the reducer test first. Then explain why pausing must not stop `applied` from moving.
2. **Show the gap.** After a `resync`, the feed jumps. Make the page show one feed line "skipped N events" where N is the difference between the `resync` index and the last applied index, and add a test with a resync in the middle of buffered frames. Then answer: can N be wrong? (Hint: what does the snapshot's index say about frames between the resync and the snapshot?)

When you can trace "One event, from Apply to a pixel" from memory, including both ways it could go wrong, stage 4 is yours.
