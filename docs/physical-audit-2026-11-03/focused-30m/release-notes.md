The shortened six-PC campaign completed **30/30 physical trials in 24m 15.7s**
on 3 November 2026, from 23:15:31 to 23:39:47 Africa/Cairo, within its
30-minute workload limit. It tests Raft, Paxos cloud and Direct directory.

The snapshot-harness schema mismatch is repaired. All three forced-snapshot
cases run first and prove fenced frontier capture, healthy compaction beyond
that frontier, newer snapshot installation and final convergence. Subsequent
cases cover load scaling, 3,072-user stress, actual leader/peer SIGKILL and WAL
recovery, total peer isolation, minority partitions, link delay/loss/duplication,
full-cluster restart and short steady load.

- **926,235** native in-window completions; **0** failed requests;
  **16,743** successful late replies; **1,469** plans with unmet needs.
- All **30** independent full-trial analyses passed; no unanalysed cases.
- All **90** stopped stores passed retained-history replay; zero replay
  refusals or unresolved storage findings.
- All six final source/binary identity checks match; scoped native/proxy
  process probes are empty. **41 harness regressions** pass in GitHub CI.

[Full report, verification, source identities and reconstruction instructions](https://github.com/mmohamedkhaled/rescuemesh-rs/blob/physical-testing-flow-20261103/docs/physical-audit-2026-11-03/focused-30m/README.md)
are committed on `physical-testing-flow-20261103`.

The three archive parts total **265,193,560 bytes** and contain **1,614 original
files / 1,087,536,799 uncompressed bytes**: raw requests, every stopped trial
store, native events/logs, exact fault commands and counters, frozen harness
sources, timing-instrumented native sources, environment/preparation records and
independent analyses. `raw-files.json` lists every original size and SHA-256;
`SHA256SUMS` verifies the parts. `archive-verification.json` records independent
reconstruction and verification of every original file after download.

Combined archive SHA-256:
`37c70beb216531580e1bb30833ae3ee8a5fc16058c59e80b62dcd03b09f13849`.

There is one trial per condition/method, not a repeated statistical certification.
The 90-second steady runs do not establish long-term endurance. Native loads are
closed-loop; high stress latency and unmet plans remain visible. Retained-log
replay does not recheck compacted history. This does not establish power-loss
durability, Byzantine tolerance, dynamic membership or Direct owner restart fencing.
The [original aborted campaign and failure evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-autonomous24h01)
remain unchanged. Original binaries, build caches, SSH keys and unrelated
campaigns are excluded from the archive.
