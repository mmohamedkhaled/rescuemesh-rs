# Tests and published results

Test source and reports are on branch
[`physical-testing-flow-20261103`](https://github.com/mmohamedkhaled/rescuemesh-rs/tree/physical-testing-flow-20261103).
The measurements below are separate campaigns; corrected retests and preliminary
duplicates are not silently pooled into extra independent repetitions.

**Replacement campaign started: 3 November 2026, 23:15 Africa/Cairo.** The
snapshot status mismatch is repaired and 41 harness checks pass. The
[focused campaign](physical-audit-2026-11-03/focused-30m/README.md) runs a finite
30-trial critical matrix with a 30-minute workload limit, testing snapshots
first. Its coverage is planned until verified results are collected. The
original 24-hour attempt remains aborted at 29 passes and one harness error;
its [22:59 status check](physical-audit-2026-11-03/autonomous-24h/current-status.md)
is a historical observation before this replacement started.

| Campaign | Published result | Evidence |
|---|---|---|
| Initial six-PC comparison | 204 verified trials, plus separately scoped snapshot probes | [Report](physical-audit-2026-11-03/report.md), [verification](physical-audit-2026-11-03/verification.md) |
| Directed resilience extension | 108 original/retest executions; qualifying 81-case matrix; original findings retained | [Report](physical-audit-2026-11-03/resilience/report.md), [verification](physical-audit-2026-11-03/resilience/verification.md) |
| Scale, stress, recovery, membership | 171 executions; 5,578,317 in-window completions; historical diagnostic findings and all six corrected Raft retests retained | [Verification](physical-audit-2026-11-03/performance/verification.md), [analysis](physical-audit-2026-11-03/performance/report.md) |
| Autonomous 24-hour attempt | **Aborted early:** 30 trials, 29 passed, one harness error; 2,228,398 native measured completions; planned long soaks did not run | [Final report and raw download](physical-audit-2026-11-03/autonomous-24h/README.md), [independent analysis](physical-audit-2026-11-03/autonomous-24h/report/analysis/report.md) |
| Flow Studio / execution explanations | 189 scenes, 1,323 sampled frames, 54 deterministic close-ups, 180 layout checks; separate runtime, keyboard, reduced-motion and authoring checks | [Review evidence](animation-review-2026-11-03/iterations.md), [browser results](animation-review-2026-11-03/studio-browser-check.json) |

## Test source

- Protocol and component tests live alongside the Rust code in [src](../src/).
  TCP/cluster/direct/directory integration tests are in [tests](../tests/).
- Physical runners, frame proxies, arithmetic checks, storage auditors and
  controller guards are in [tools](../tools/), including
  [the autonomous supervisor](../tools/physical_24h.py),
  [independent analysis](../tools/physical_24h_analysis.py), and
  [supervisor tests](../tools/test_physical_24h.py).
- [Dashboard tests](../dashboard/test_server.py),
  [worked arithmetic tests](../dashboard/flow_math.test.cjs),
  [scene browser checks](../dashboard/flow_studio_browser_check.py), and
  [director review checks](../dashboard/flow_director_review.py) retain their
  commands and evidence separately from physical load results.

The earlier corrected Rust suite passed 239 tests on each of the six physical
PCs (1,434 executions), as recorded in the resilience verification. These are
component/integration test executions, not 1,434 distributed load trials.

## Latest raw evidence

[GitHub release: physical-evidence-20261103-autonomous24h01](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-autonomous24h01)
contains the full retained evidence from the autonomous attempt: raw native
request CSVs, client summaries, commands, proxy events, node stores/WALs,
preflight records, exact harness sources and input identities. Six archive parts
total 515,210,004 bytes and unpack to 1,633 original files (1.86 GB). Each part
and original file has a SHA-256 manifest. See the campaign README for reconstruction.

The failed Raft trial expected a Paxos-only status field. It is published as a
harness failure, not relabeled as a successful forced-snapshot test or a proven
Raft protocol failure. All 96 stopped stores passed retained-history replay;
the failed trial has no final convergence check. Original full-trial analysis
therefore lists 29 analysed cases and one unanalysed case.

Zero failed requests in native summaries does not imply zero late replies,
unmet plans or failed trials. Planned runs and unexecuted one-hour soaks are not
reported as completed endurance testing.
