# Six-PC live observability verification — 2026-11-05

**Passed:** the dashboard read live telemetry from all three physical generators
and peer samples while two instrumented native trials ran. Independent checking
of the original files correlates all **3,200 requests** through middleware, TCP,
IPC, planning, log application and the client response. This is an instrumentation
smoke at low load, not a new overload-capacity result or a tracing-overhead study.

| Physical trial | Dispatched / successful | Timeouts / generator misses | Correlated requests | Captured events | Final replica check |
| --- | ---: | ---: | ---: | ---: | --- |
| Paxos cloud | 1,600 / 1,600 | 0 / 0 | 1,600 | 80,660 | All three at applied index 3838, hash `c49e2a260a5e76d6` |
| Direct directory | 1,600 / 1,600 | 0 / 0 | 1,600 | 67,319 | All three at applied index 3016, hash `254b2ae14ce3ef3b`; all 1,600 taken outcomes agree |

Each trial used a five-second 100-RPS baseline, twenty-second 30-RPS target,
five-second 100-RPS recovery stage and the native runner's required 70-second
final drain. These are aggregate independently paced starts across PC04 `.215`,
PC05 `.225` and PC06 `.21`; servers ran on `.146`, `.18` and `.72`. The dashboard
observed approximately 30 generated/settled RPS during the target, rather than
substituting the configured target as a measured value.

Each trial injected a **three-second protocol silence on node 1**, while the
control plane remained reachable. The trace files contain 241 and 240 frames
decoded during the respective silences, marked `silent: true`. This was not an
OS shutdown or whole-PC outage. No precise cross-PC recovery duration is inferred.
Paxos performed 1,645 observed priority evaluations; Direct performed 1,600.
Replanning can produce multiple planner observations for one request.

All six writer statuses per trial reported **zero queue drops, zero write
errors and zero evicted trace segments**. Sampling was 100% for this small smoke.
The independent checker verified 3,245 recorded priority equations. Full retained
files contain 147,979 events. The dashboard itself deliberately reads bounded
tails and keeps 5,000 events; the UI is not a claim that its rolling cache holds
the whole campaign. [Cleanup](cleanup.json) confirms all six hosts reachable and
no campaign-owned native processes remaining.

## Review the feature

- [Physical live screenshot](physical-live.png): genuine UI capture during the
  Paxos trial, with generated rate, peer metrics and six host samples.
- [Recorded priority calculation](observed-priority.png): genuine local-native
  UI capture showing actual input terms and process-clock timing.
- [Mobile view](mobile.png) and [browser check](browser-verification.json):
  playback, export, exact-ID filtering, keyboard seek, reduced motion,
  390/768/1600-pixel layouts and Flow Studio routing. The disconnection check is
  explicitly a browser fixture, not a claimed physical fault.
- Selected complete native requests: [Paxos](0001-paxos-trace-smoke-selected-request.json),
  [Direct](0002-direct-trace-smoke-selected-request.json).
- [Independent verification](verification.json), [native results](results.json),
  [binary identities](source-identities.json), [watchdog](watchdog.json), and
  final native checks for [Paxos](0001-paxos-trace-smoke-check.txt) and
  [Direct](0002-direct-trace-smoke-check.txt).
- [Usage, sampling and clock/retention limits](../../dashboard-live-observability.md).

The final validation also passed 203 Rust library tests, one native TCP tracing
integration test, 26 dashboard boundary tests and 82 physical-harness tests.
No new dependency or wire-format change was introduced. Tests cover missing
clients, stale samples, malformed/truncated files, counter resets, large IDs,
bounded retention, SSH failures and collector recovery, plus localhost/origin
checks on the new routes.

## Reproduce the evidence check

The physical root is
`/home/cse1/rescuemesh-rs-campaign-20261105-observability02`.
Its frozen instrumented executables are isolated from the earlier campaigns.
The raw evidence archive contains CSVs, native traces/statuses, peer stores,
commands, fault markers, final checks and host samples:

[Download raw evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/download/physical-observability-20261105/observability-evidence.tar.gz)
([release](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-observability-20261105)).

Archive: **4,263,241 bytes**. SHA-256:
`2e92ef0981dd5fdc51ea69a5c73eb93917181b25d1949e4cafd3c5bb7b34df72`.
These values are also recorded in [raw-evidence.json](raw-evidence.json).

```sh
mkdir observability-evidence
tar -xzf observability-evidence.tar.gz -C observability-evidence
python3 tools/verify_trace_smoke.py observability-evidence
```

The initial isolated attempt, `...-observability01`, stopped before any generated
load because the smoke harness requested a three-second final drain; the native
runner enforces at least 70 seconds. Its failure and successful cleanup were
preserved. The corrected harness used a new root, the required drain, bounded
generator execution and an independent five-minute cleanup watchdog. The aborted
attempt is not counted as a passed trial or as a service failure.

## Remaining scope

Historical Raft binaries can supply retained/live open-loop metrics, but do not
contain the new per-request hooks. New tracing is implemented in the current
Paxos/Direct binaries and is opt-in. Old campaigns cannot acquire retrospective
request events. Flow Studio remains explanatory; the observed request player is
on **Lab monitor**. There is no per-request packet-delivery/fsync receipt,
distributed clock calibration or full-history trace search service.

This smoke does not resolve the previously recorded Direct immediate-status
counterexample or qualify sustained 10k/20k-RPS service performance.
