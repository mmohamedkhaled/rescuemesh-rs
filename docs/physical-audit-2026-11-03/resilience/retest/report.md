# Directional faults and recovery on the six lab PCs

Status: verified. 27 of 27 planned trials; 81 native client streams; 737,069 measured completions; 0 failed requests; 0 failed independent trial audits. Late answers (280) are retained separately from in-window completions. Plans with unmet needs: 665,552.

This is the separately pinned 27-trial direct-mode retest after correcting the outcome inventory API and CLI. All direct conditions are repeated, including those that passed the earlier diagnostic check. Retention is 300000 ms, longer than the 60 s windows and settling interval. The request protocol is unchanged; the diagnostic API additionally includes completed snapshot state, and the runner requires complete three-peer inventories before stopping. Seeds, users, effort, workers, leases, snapshot interval and directed fault rules otherwise match the original direct cases.

Peer TCP links pass through fixed-destination, frame-aware proxies on each server. Rules affect complete peer frames before they reach a destination. Client, admin, and resource-owner links stay reachable. These are directed peer-link partitions, not NIC / switch / kernel failures. Raw proxy counters and exact per-source rules prove injection and healing. Total frames dropped: 318,684; duplicated: 237; delayed: 2,562.

| Condition | Trials |
|---|---:|
| Each possible minority partition | 9 |
| Asymmetric directed cycle | 3 |
| Outbound isolation (each victim once) | 3 |
| Delay / loss / duplication | 3 |
| Rolling restart of all peers | 3 |
| Whole-cluster restart | 3 |
| 60 s policy-changing workloads | 3 |

Every trial independently recomputes request arithmetic from all three raw CSV files, checks warm-up failures, expected seeds and planner effort, compares three fingerprints at one applied index, and checks complete direct taken-plan inventories. Native restart events corroborate recorded process identities. Proxy rules, counters, requests, summaries, status observations and event logs have SHA-256 digests in audit.json. Retained WAL replay scope is reported separately in storage-audit.json.

This retests the direct portion of the 81-trial extension; its original evidence and diagnostic findings remain separate. Throughput here describes fault trials and should not be pooled with earlier effort-100 scale runs. Policy-changing runs do not measure a single selection policy. Most conditions have three repetitions; outbound-isolation victim subgroups have one and no confidence interval. Fault windows are 5 s and soak windows 60 s, not a multi-day endurance qualification.

The bounded model campaign additionally enumerates every one of the 64 directed three-peer graphs: 512 Raft configurations (two disk models × four pre-vote/check-quorum settings × 64 graphs) and 128 Paxos configurations (two disk models × 64 graphs). Models check safety on every virtual-time step and progress after healing. They include unsynced-write loss, restarts, compaction, message delay, and Paxos duplication. Model results are distinct from physical trials.

Known boundary found by the expanded tests: owner claim tables are volatile. Restarting a resource owner changes its directory incarnation but does not preserve grants; an earlier external consumer can still believe its old lease is valid. The new characterization test records this explicitly. These campaigns restart cloud peers, not resource owners, and cannot establish crash-safe leases across owner incarnations. See ../../../distributed-system-coverage.md for the coverage ledger and remaining limits.
