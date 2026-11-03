# Flow Studio

Open the dashboard’s **How it works** page. Flow Studio is a worked model of the
Rust engine. It does not submit work, start peers, or inject a fault into the live
cluster. The separate evidence panel and physical reports show observations.

Select a request path and example, then enter one of the nine chapters. Each has
its own illustration and six timed beats:

| Chapter | What moves and what is calculated |
| --- | --- |
| Incident | Campus flood marker, severity-dependent resource kinds, bounded priority terms and their sum |
| Middleware | Stable request ID, three-way sends, retry timer, competing replies, Take/NotTaken, TakeAck and one application result |
| TCP | Big-endian header bytes, sized fragments, moving receive head, reassembly buffer and typed event delivery |
| IPC | Separate dashboard processes, network task queue, single state owner, planner thread progress and result channel |
| Worker selection | Six normalized signals, weighted contributions, integer cost, eligible bid tuples and chosen worker |
| Agreement | Paxos Prepare/Promise and Accept/Accepted, or Raft Append/ACK; fsync gates, distinct quorum members and stalled minority |
| Planner | Hazard-adjusted edges, Dijkstra distances/frontier, selected predecessor route and a one-slot matching example |
| Resources | Owner claim race, lease and stale release fencing, or cloud attempt/version checks and atomic conditional allocation |
| Durability | WAL append, fsync ticket, pending/released ACK, applied/seen/compaction frontiers and snapshot versus retained-tail recovery |

Use **Play scene**, a beat label, the time slider, or the arrow buttons. Scrubbing
backward produces the same frame. Input edits retain the current time, making
before/after comparisons easy. Click an illustrated calculation to inspect its
beat. The camera follows selected calculations; **Fit** restores the whole scene.
Drag the stage to pan, or use zoom and **Focus** for a larger view. Space pauses or
plays, left/right arrows step beats, and Escape leaves focus. System reduced
motion disables camera travel and transition effects; direct beat inspection
remains available.

The metric, request-hash random and static worker policies are separate from the
agreement method. The random example uses the production wrapping 64-bit
SplitMix expression, an editable sequence/attempt, and the displayed eligible
candidate vector. In the minority example only Node 3 is eligible for the worked
worker selection, while the shared log still lacks its required majority.

**Timing & narration** edits a scene’s duration (6–90 seconds) and the selected
beat’s title, explanation and calculation caption. The underlying calculations
remain unchanged. **Save example** exports inputs, methods, examples, timing,
narration and scrub time as JSON. **Open example** restores that file. **Frame**
exports the current illustration as a standalone SVG. Narration can be reset to
the original text for each beat. The calculation reference and end-to-end
protocol steps remain available below the Studio.

The examples retain operational limits: deduplication has a retention horizon,
cloud completion still checks attempts and resource versions after agreement,
direct replies can precede background log durability, and owner claims do not
have durable fencing across owner restart. The small planner graph illustrates
one nominal route and one resource slot; it is not the generated campus or a
measured performance model.

Run browser verification against a stopped or running local dashboard without
modifying its engine:

```sh
FLOW_BROWSER_EXECUTABLE=/path/to/chromium \
  python dashboard/flow_studio_browser_check.py --record
node --test dashboard/flow_math.test.cjs
```

The optional browser check inspects 189 method/example/chapter combinations,
checks forward/backward deterministic seeks, edits inputs/timings/narration,
round-trips JSON, exports SVG, exercises keyboard/reduced motion/focus and mobile
layouts, and records a playback montage when requested. It requires an existing
Playwright environment and Chromium; it installs neither.
