# Directional faults and recovery on the six lab PCs

Status: completed-with-findings. 81 of 81 planned trials; 243 native client streams; 1,412,879 measured completions; 0 failed requests; 6 failed independent trial audits. Late answers (916) are retained separately from in-window completions. Plans with unmet needs: 1,115,454.

The three engines are pinned historical Raft cloud, Paxos cloud, and direct bidding with owner resources. The same six physical PCs run three servers and three clients, with 4 users per client, 2 planner threads per server, effort 400, fsync enabled, 5 s resource leases, and snapshot interval 1000. Workload seeds are paired by repetition; three independently restarted repetitions are shuffled with seeds 9412–9414.

Peer TCP links pass through fixed-destination, frame-aware proxies on each server. Rules affect complete peer frames before they reach a destination. Client, admin, and resource-owner links stay reachable. These are directed peer-link partitions, not NIC / switch / kernel failures. Raw proxy counters and exact per-source rules prove injection and healing. Total frames dropped: 1,648,810; duplicated: 717; delayed: 7,654.

| Condition | Trials | What is checked |
|---|---:|---|
| Bidirectional 1-versus-2 partitions, each possible minority | 27 | After drain, minority log stays still for ≥3 s while the majority advances; all three heal |
| Asymmetric directed cycle cuts | 9 | Three directed links drop frames; equal-index sampled state and final convergence |
| One-way outbound isolation | 9 | All three source victims across repetitions; final convergence (one repetition per victim/engine) |
| 40 ms per-frame delay, 5% drop, 10% duplication | 9 | All six directed links inject each fault, then heal |
| Rolling SIGKILL / original-WAL restart of every peer | 9 | Each peer reaches ready/eligible before the next is killed |
| Whole-cluster SIGKILL / original-WAL restart | 9 | All three simultaneously down ≥3 s; requests recover |
| 60 s runs with metric → random → static → metric | 9 | Policy changes under load; cloud workloads offer resources as well as submit incidents; direct runs use resource-owner clients |

Every trial independently recomputes request arithmetic from all three raw CSV files, checks warm-up failures, expected seeds and planner effort, compares three fingerprints at one applied index, and checks complete direct taken-plan inventories. Native restart events corroborate recorded process identities. Proxy rules, counters, requests, summaries, status observations and event logs have SHA-256 digests in audit.json. Retained WAL replay scope is reported separately in storage-audit.json.

This extends the earlier 204 verified trials; it does not replace or rewrite their evidence. Throughput here describes fault trials and should not be pooled with earlier effort-100 scale runs. Policy-changing runs do not measure a single selection policy. Most conditions have three repetitions; outbound-isolation victim subgroups have one and no confidence interval. Fault windows are 5 s and soak windows 60 s, not a multi-day endurance qualification.

The bounded model campaign additionally enumerates every one of the 64 directed three-peer graphs: 512 Raft configurations (two disk models × four pre-vote/check-quorum settings × 64 graphs) and 128 Paxos configurations (two disk models × 64 graphs). Models check safety on every virtual-time step and progress after healing. They include unsynced-write loss, restarts, compaction, message delay, and Paxos duplication. Model results are distinct from physical trials.

Known boundary found by the expanded tests: owner claim tables are volatile. Restarting a resource owner changes its directory incarnation but does not preserve grants; an earlier external consumer can still believe its old lease is valid. The new characterization test records this explicitly. These campaigns restart cloud peers, not resource owners, and cannot establish crash-safe leases across owner incarnations. See ../../distributed-system-coverage.md for the coverage ledger and remaining limits.

## Independent audit findings

- `0001-direct-mixed-soak-v2-r1`: Complete taken-plan inventories do not agree across all three peers
- `0012-direct-rolling-restart-v2-r1`: Complete taken-plan inventories do not agree across all three peers
- `0041-direct-mixed-soak-v3-r2`: Complete taken-plan inventories do not agree across all three peers
- `0052-direct-rolling-restart-v3-r2`: Complete taken-plan inventories do not agree across all three peers
- `0060-direct-mixed-soak-v1-r3`: Complete taken-plan inventories do not agree across all three peers
- `0072-direct-rolling-restart-v1-r3`: Complete taken-plan inventories do not agree across all three peers

The original pinned API reported only its volatile confirmation cache. Snapshot-restored outcomes remained available through the state machine, but were omitted from that diagnostic inventory. The 60 s retention boundary also intersects the 60 s runs. Equal replicated fingerprints and agreeing common cache records do not establish complete retained inventories. These findings remain failed inventory checks in this dataset. A separate 27-trial direct retest includes snapshot-restored outcomes, requires complete inventories before stopping, and uses 300000 ms retention. See retest/report.md; no original evidence was overwritten.
