# Live lab monitoring and native request observations

The dashboard's **Lab monitor** page (`/#lab`) reads physical campaign telemetry
and plays back **recorded native events** for sampled requests. Flow Studio
(`/#flow`) remains a separate, editable explanatory model. Its examples are not
relabelled as measurements.

## Open the page

From the repository root:

```sh
cargo build --release --bins
python3 dashboard/server.py
```

Open `http://127.0.0.1:8765/#lab`. Choose **Discover**, select a campaign, then
**Connect**. The default controller is `cse1@10.7.57.215`, using the existing
`~/.ssh/flagship_fanout` key and previously trusted host key. Different local SSH
settings can be supplied with `--lab-host` and `--lab-key`; private key contents
are never sent to the browser. The controller uses its existing
`/home/cse1/.ssh/rescuemesh_rs` key for the other five PCs.

**Follow current / latest** tracks the active trial, or the latest retained trial
after completion. Selecting a specific previous trial shows recorded evidence
even while another trial is running. **Pause view** freezes the browser view;
the background collector continues. **Disconnect** stops further SSH polling.
**Export snapshot** downloads the displayed data and the selected request's
retained observations.

## What is measured

| View | Source and interpretation |
| --- | --- |
| Actual generated / settled rate | Differences between successive cumulative counters in each client's `client-timeline.csv`, divided by that client's actual elapsed interval, then summed. Settled includes successes and timeouts. |
| Started, settled, timeout, missed-arrival and in-flight counters | Native generator counters across all three PCs. Missing clients produce an unknown aggregate, not zero or a partial total. |
| Planner queues, applied positions, log backlog, RSS and command counters | The native `nodes-timeline.jsonl` collected by client 1. Missing peer samples remain missing. Rejected/shed are replica command counters, not explicit overload replies. |
| RAM, free disk and reachability for six PCs | The campaign's existing `guard-samples.jsonl`, with sample age. A past successful probe does not claim present reachability. |
| Request stages and priority terms | Optional native request observations described below. |

The SSH collector runs about every two seconds; actual capture time and file age
are visible. Generator and peer files are normally sampled around once a second;
peer sampling can take longer when nodes do not answer. File age uses each data
host's own clock, with the whole probe duration added conservatively for relay delay. Eight-second-old client/peer samples are stale. SSH errors
retain the last evidence with an unavailable label; an unexpectedly failing
probe does not terminate the collector thread. HTTP requests read a cached
snapshot and do not wait for SSH.

The collector reads bounded file tails and makes **no service control or sample
RPCs**. Existing native sampling and SSH/file/trace collection still have
overhead. Charts contain observations collected while the monitor was connected,
up to 180 points; opening a completed campaign does not reconstruct its full
historical throughput chart. Final latency percentiles and recovery assessments
remain in the campaign reports. Legacy `rm-load` timeline files are written at
completion and are **not** advertised as a live generator stream.

## Enable request tracing

Tracing is off unless `RM_TRACE_DIR` is set on a **newly built** native process.
It does not change message formats or add network messages. The same hash of the
request ID makes the sampling decision at each instrumented process.

| Setting | Meaning |
| --- | --- |
| `RM_TRACE_DIR` | Output directory for JSONL events and writer status. |
| `RM_TRACE_SAMPLE_PERMILLE=1` | Default: 0.1% of request IDs. Range 0–1000. |
| `RM_TRACE_SAMPLE_PERMILLE=1000` | All IDs; appropriate for small demonstrations, not a qualified stress benchmark. |
| `RM_TRACE_REQUEST=client:sequence` | Capture just this exact decimal ID; overrides hash sampling. |

Set matching sampling/exact-ID settings on the servers and application clients.
For local dashboard processes, choose **Local cluster traces**, stop the local
cluster, apply sampling, start the local cluster, and submit an incident from
**Simulated clients**. Alternatively, start the dashboard with
`--trace-sample-permille 1000`. Sampling is not applied retroactively.

For a **new** physical campaign using the updated base/open-loop runners, set
`"trace_sample_permille": 1` in the trial JSON. The exact `env` launch arguments
are retained in the campaign commands. Stage current instrumented binaries in
that new campaign's root. Existing frozen campaigns and their historical
binaries are not upgraded in place. The runner rejects this tracing flag for
historical Raft, whose frozen binary has no request hooks. Its existing
open-loop metrics can still be viewed.

Observed stages include:

- Middleware calls, multicast enqueue attempts, retries, first response,
  timeout, late replies, Take messages and Take acknowledgements.
- Client frames accepted by the TCP buffer and server frames decoded. A buffered
  write is not proof of packet delivery. Reply dequeue is observed before its
  socket write; no per-request flush/delivery acknowledgement is inferred.
- IPC enqueue attempts and state-owner dequeue, planner queueing and execution.
- Actual priority terms, candidate/matched-resource counts, route-zone count,
  planner rounds and unmet slots. The displayed equation uses recorded terms.
- Log application with index/outcome, and the reply queued for the client.
  Log application is not a per-request fsync receipt. Direct's reply and
  background recording retain their existing semantics.

Choose a captured request, click a component, scrub events, or use **Play
observations**. Playback steps through captured observations; its presentation
speed does not simulate network latency. A selected request can retain up to
256 events while the rolling cache advances. Searching filters the retained
request cache; it does not scan every historical trace file.

## Clock and retention limits

IDs are decimal strings, preserving all 64 bits. Each event has a process clock,
monotonic timestamp, wall timestamp, sequence, host/source and stage. Durations
are calculated **within one process clock**. Concurrent producers can reach the
writer out of order; use monotonic timestamps rather than file order for local
timing. Cross-PC wall-clock alignment is approximate, not an exact network-latency
or causal-order measurement. No clock synchronization/offset correction or
OpenTelemetry service has been added. Peer protocol exchanges and resource-owner
claim RPCs do not yet have individual spans.

The native writer uses a 2,048-event nonblocking queue and four rotating segments
of approximately 2 MiB per process (rotation occurs at the next event). Flushes
normally happen within 200 ms; abrupt process termination can lose buffered
events. Queue drops, write errors and evicted segments are reported in writer
status. Short-lived bridge/load clients request a bounded final flush.

The reader takes at most 64 KiB from each retained segment, and statuses for the
two most recently updated trace processes per source. The monitor retains
5,000 events and reports cache evictions. These are intentional bounds: omitted
tails, expired processes, sampling, rotation, queue loss and crashes can leave
incomplete paths. Missing stages do not prove a failure. Full retained JSONL
files remain campaign evidence for independent analysis.

## Verification

The [physical verification](physical-audit-2026-11-05/observability/README.md)
records two real six-PC trials and the raw-evidence checksum. The checker reads
the original CSV/JSONL files independently of the dashboard:

```sh
python3 tools/verify_trace_smoke.py /path/to/extracted/observability-evidence
python3 -m unittest discover -s dashboard -p 'test_*.py'
cargo test --lib --test tracing
```

With an existing Playwright installation and Chromium:

```sh
FLOW_BROWSER_EXECUTABLE=/path/to/chrome python3 dashboard/lab_monitor_browser_check.py \
  --url http://127.0.0.1:8765 --exercise-local
```

The browser check refuses to replace an active local cluster, starts and stops
its own local cluster, and validates actual trace playback/calculations/export,
keyboard controls, reduced motion, responsive layouts, routing and an explicitly
labelled offline fixture.
