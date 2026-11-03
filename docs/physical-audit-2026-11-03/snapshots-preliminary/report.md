# RescueMesh six-PC preliminary snapshot attempt — 2026-11-03

COMPLETED WITH AUDIT ISSUES

6/6 three-client trials audited; 18 native client runs; 400,852 measured completions; 0 failed requests; 1 audit issues.

## Preliminary method and why it was replaced

These six runs read the peer’s applied index before sending an SSH kill. The peer could advance while SSH connected, so compaction beyond that earlier index did not guarantee that a snapshot was needed. Workload and replica checks passed, but a missing installation event fails the intended coverage criterion. These results are retained as preliminary attempts, not counted among the six verified snapshot repetitions. The replacement fences traffic first and records max_slot_seen before killing the process. See the [fenced follow-up](../snapshots/report.md).

## Evidence and checks

Every trial retains exact commands, seeds, native summaries, raw request CSVs, per-node samples, node event logs, and stopped node storage. `verify_run.py` independently recomputes request counts, throughput, percentiles, worker shares, failures and gaps. This auditor checks the delivered conditions against node logs, the expected policy and seed, all three state fingerprints at the same index, and direct taken-plan outcome agreement. Quorum trials observe the minority log index twice while two peers are silent. Loss/duplication must appear in both controls and measured counters.

## Results by condition

| Engine | Scenario | Policy | Startup variant | Workers / effort | Users/client | Victim | n | req/s mean ± 95% CI | p99 mean ms | Fully resourced % | Failed |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| direct | forced-snapshot | metric | default | 2 / 100 | 16 |  | 3 | 3609.6 ± 97.1 | 73.4 | 13.5 | 0 |
| paxos | forced-snapshot | metric | default | 2 / 100 | 16 |  | 3 | 844.1 ± 95.5 | 593.1 | 53.2 | 0 |

## Interpretation limits

- This is a finite controlled campaign, not a proof over every fault schedule. Matched conditions have three repetitions; single-trial exploratory configurations are labeled. Windows are short; no long-duration soak or physical power-cut test is claimed.
- A complete trial sums the three near-concurrent native client throughputs. Confidence intervals use independent trial totals. The p99 column averages per-trial percentiles pooled from all three raw client streams. Clients share the same cluster; they are not independent repetitions.
- 316,637 measured plans had unmet resource needs. Request success and resource fulfillment are distinct. The resource pool is deliberately finite; high request throughput must not be described as fully resourced response throughput.
- 275 requests were answered after their measurement window and are excluded from native throughput/latency statistics. Raw CSVs retain them. No request ID is recorded in requests.csv, so raw CSVs alone cannot prove per-ID at-most-once behavior.
- These are different deployed request paths, with different resource-authority and durability boundaries. Their throughput comparison is not an isolated benchmark of consensus algorithms.
- Direct requests can progress without a log majority if resource owners remain reachable. Background outcome durability still requires a majority. Cloud-mode requests require majority log progress.
- Snapshot installation was observed 5 times across retained node logs. 0 frequent-snapshot trials recovered via retained entries rather than demonstrating snapshot installation. Snapshot creation alone is not counted as installation.
- Network faults use application-level silence and message loss/duplication, not switch disconnection or kernel packet reordering. CPU load is real on node 3. Filesystem caches and shared lab host activity affect measurements.
- Bully and Chang–Roberts ring are simulation baselines in this repository, not deployed consensus engines. Their tests run on each physical PC; this is not a distributed physical implementation of those algorithms.
- All machines have 24 logical CPUs and roughly 16 GB RAM; kernel versions differ. Exact host and disk details are retained in environment.json. Monitoring samples at 500 ms and has overhead. Compare fsync timings alongside throughput.

## Audit issues
- snapshot-paxos-r2: A newer snapshot was not installed on the returning peer
