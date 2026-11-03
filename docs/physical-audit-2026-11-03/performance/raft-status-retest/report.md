# Physical performance, scale and recovery

Status: **verified**. 6 / 6 trials audited; 18 client streams; 356,779 in-window completions; 0 failed requests; 2,295 successful late answers; 23 incident plans with unmet needs. 0 trial audit findings and 0 unreadable trial records. Source/provenance findings: 0.

This separate six-trial diagnostic retest repeats both Raft recovery conditions with three repetitions. It changes only the status applied-index field to match the hashed state-machine frontier. All original findings and performance measurements remain in the parent report; these retests are not pooled into its condition estimates.

## Observed performance

Point ratios below compare observed means. They have no ratio confidence interval and do not establish a universal method ranking. Wider trial intervals and the full condition table should be read alongside them.


## Condition measurements

| Engine | Condition | Policy | Servers / clients | Users | n | Completed/s mean ± 95% CI | Trial p99 mean (ms) | Fully fulfilled plans/s | Failed |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| raft | crash-recovery | metric | 3 / 3 | 384 | 3 | 1,284.0 ± 56.3 | 996.7 | 1,284.0 | 0 |
| raft | quorum-recovery | metric | 3 / 3 | 384 | 3 | 1,094.4 ± 303.9 | 2,479.7 | 1,094.3 | 0 |

## Recovery observations

| Engine / fault / repetition | Recorded control interval (s) | Post-restore throughput criterion confirmed (s) | Post-restore throughput + latency criterion (s) | Longest completion gap (ms) |
|---|---:|---:|---:|---:|
| raft / quorum-recovery / 1 | 6.29 | 3.23 | 4.23 | 7,013.4 |
| raft / crash-recovery / 1 | 6.24 | 3.76 | 3.76 | 295.9 |
| raft / quorum-recovery / 2 | 6.27 | 3.25 | 4.25 | 7,071.9 |
| raft / crash-recovery / 2 | 6.23 | 3.77 | 3.77 | 240.2 |
| raft / quorum-recovery / 3 | 6.26 | 13.26 | 14.26 | 6,545.6 |
| raft / crash-recovery / 3 | 6.20 | 4.80 | 4.80 | 226.7 |

## Methodology and limits

This separate six-trial retest repeats every Raft recovery condition from the primary campaign: quorum isolation and leader SIGKILL/restart, each with three repetitions. It preserves each original condition's seed, workload, policy, effort, duration, warm-up, worker count, resources, lease, retention and compaction settings. Three physical servers serve three clients with 128 users each, effort 300, five-second warm-up and a 50-second measurement window.

The historical Raft source is 09c328a2ab3f842f3c4a012ccea4804a463f6686 plus one diagnostic correction: NodeStatus.applied reports self.sm.applied, matching the state machine that supplied its hash. The old value used the Raft core's already-queued apply frontier, before the event batch was consumed by the state machine. An isolated regression fails on the old field and passes on the corrected field on all six lab PCs. Agreement, planning, persistence and client binaries are unchanged. Source and binary identities retain the diagnostic variant separately.

Original findings remain in the primary report. Corrected retests are separate observations and are never pooled as extra repetitions of the original measurements. Request counts and latency percentiles are independently recomputed from all three native CSVs per trial. Late answers and unmet needs remain visible. Confidence intervals use the three complete trials, not clients or requests.

Recovery definitions and limitations match the primary report: three complete one-second bins at 90% of prefault throughput, and a separate p95 criterion at twice prefault latency. Node readiness, eligibility and a captured catch-up frontier are sampled separately. Native start markers have filesystem/setup and wall-clock alignment uncertainty; controller timing and one-second bins add uncertainty. No submillisecond recovery precision is claimed.

Peer proxies cut only directed server links, leaving clients, admin and resource owners reachable. SIGKILL preserves the original WAL and does not establish power-loss durability. Final replica convergence and stopped retained-log replay are checked separately. This is a finite diagnostic retest, not a proof of history linearizability or arbitrary fault tolerance.
