# Verification of the six-PC campaign — 2026-11-03

**204 condition-verified physical trials, 612 native client runs, 5,268,779 measured completions, zero failed requests and no observed replica divergence.**

| Dataset | Independent trials | Client runs | Measured completions | Raw / condition issues |
|---|---:|---:|---:|---:|
| Main matrix | 171 | 513 | 3,470,665 | 0 |
| Focused protocol / stress | 27 | 81 | 1,396,993 | 0 |
| Fenced snapshot recovery | 6 | 18 | 401,121 | 0 |

The three concurrent client streams in a trial share one cluster; they are not independent repetitions. The main matrix has three repetitions per condition. The focused stress, fast and periodic configurations have one trial each and no confidence interval. The snapshot follow-up has three repetitions per Paxos mode and requires actual snapshot installation beyond the peer’s fenced highest known slot.

## Retained storage

612 stopped node-storage copies were audited with the matching protocol tool. Full replay passed on 608 copies and refused 4 copies due to a gap in their later chosen tail. The four refused full replays remain explicitly recorded; they are not declared safe full tails. For each, the opt-in applied-prefix replay reconstructed exactly the separately captured same-index state hash. Every retained record was still checked for corruption and conflicting chosen values, including records beyond the replay boundary. No gap inside a verified prefix, record corruption, conflicting chosen value, or unsafe accepted completion was found. Compacted history is outside the audit; a retained Raft tail is not proof that each entry committed.

| Trial | Node | Full replay refusal | Verified applied index |
|---|---:|---|---:|
| 0008-paxos-cpu-metric-u16-r1 | 2 | noncontiguous log at 4572 after 4570 (stopped before a gap was filled) | 4561 |
| 0008-paxos-cpu-metric-u16-r1 | 3 | noncontiguous log at 4572 after 4570 (stopped before a gap was filled) | 4561 |
| snapshot-fenced-paxos-r1 | 1 | noncontiguous log at 9330 after 9328 (stopped before a gap was filled) | 9319 |
| snapshot-fenced-paxos-r1 | 3 | noncontiguous log at 9330 after 9328 (stopped before a gap was filled) | 9319 |

## Measurement findings

4,360,701 measured plans had unmet resource needs; the synthetic resource supply is finite. Request success is distinct from a fully resourced plan. These are synthetic educational workloads. 27,954 requests were answered after their measured window and are excluded from the native throughput/latency distribution; the raw CSVs retain them.

Node-counter deltas spanning a process restart can be censored by counter resets. Request CSVs and saved process events remain authoritative. Node metrics from overlapping client streams must not be summed as independent cluster measurements. These compare complete request paths with different resource-authority and durability boundaries, not isolated consensus algorithms. No long-duration soak, physical power cut, switch disconnection, kernel packet reordering or arbitrary offline application-data reconciliation is claimed.

## Preliminary attempt preserved

Six preliminary snapshot attempts produced 400,852 measured completions and no failed request or replica divergence. One did not install a snapshot: the process advanced between a status read and delivery of an SSH kill. It failed the intended coverage criterion. All six preliminary attempts are retained separately and excluded from the 204 verified trials. The corrected follow-up first fences peer traffic, captures max_slot_seen including unapplied work, kills the owned process, waits for both healthy compaction bases to pass that frontier, and requires a newer installation event on return. See [the preliminary audit](snapshots-preliminary/report.md) and [the verified replacement](snapshots/report.md).

## Component and application checks

Both pinned Rust revisions were built and their full suites passed on all six PCs: 225 direct-build tests plus 104 Raft-build tests per PC, 1,974 test executions. The current edited tree additionally passes all 228 Rust tests, including eight read-only audit regressions. All 99 deliberate rule mutations were caught, with no skipped or uncompilable mutation. The dashboard has 15 passing server tests; five harness/report regressions cover process ownership, partial startup cleanup, condition separation, confidence intervals and fenced snapshot qualification. Chromium checked all 21 walkthroughs / 152 steps, direct links, keyboard controls, playback, SVG download, mobile layout and actual local-engine evidence without walkthrough-induced mutations.

Bully and Chang–Roberts ring remain simulation-only baselines in this repository. Their tests run on the physical PCs, but they were not deployed as distributed physical engines.

## Provenance and cleanup

Raft node/load revision: `09c328a2ab3f842f3c4a012ccea4804a463f6686`. Paxos cloud and direct node/load revision: `7cb854bbcef06042712eaf8fdcb4e74ab5fdebbd`. The scope-limited audit flag is an analysis-tool change; it does not modify either measured protocol. All six PCs use rustc 1.99.1. Exact binaries and raw request/summary files are identified by SHA-256 in [verification.json](verification.json); each storage audit also identifies its retained files. Host, CPU, disk, kernel and NTP snapshots remain in the raw evidence. The six SSH clock estimates differ from each other by at most 30 ms, well within one second; they include SSH round-trip estimation error.

Campaign-owned nodes, workloads and benchmark runners were absent, and ports 17401–17404 had no listeners on any lab PC at 2026-11-03T04:57:06.024393+02:00 (Africa/Cairo). No other team’s folder or server was changed, and no lab package installation or OS upgrade was performed.

Raw evidence is retained on the controller at `~/rescuemesh-rs-campaign-20261103-01/` and locally under `results/lab-20261103/`. The input CSVs, stopped storage, event logs, commands and original preliminary attempt are preserved. The plots, [condition CSV](conditions.csv), [focused report](supplement/report.md), [snapshot report](snapshots/report.md), [clock check](clocks.txt), and [mutation output](mutation-check.txt) are separate downloadable artifacts.
