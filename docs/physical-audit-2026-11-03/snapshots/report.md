# RescueMesh six-PC forced-snapshot follow-up — 2026-11-03

COMPLETED FINITE CAMPAIGN

6/6 three-client trials audited; 18 native client runs; 401,121 measured completions; 0 failed requests; 0 audit issues.

## What ran

Three physical repetitions each for Paxos cloud and direct directory mode, using the same pinned binary revisions, six PCs and durable settings as the main campaign. Snapshot interval is 200 slots, retained tail 2,000 slots, effort 100, two workers, 16 users on each client and a 30 s measured window. The controller fences only its owned node 3 through the silence control, records its applied index and highest known slot, then kills it. It keeps it offline until **both** healthy replicas report a compaction base strictly beyond that highest slot. It then restarts node 3 from the same durable data. The independent audit requires a newer snapshot installation event on that peer, complete three-peer convergence and taken-plan agreement, and independently verifies all three client logs. Every compaction observation and restart command is retained. These trials fill the physical snapshot-transfer gap in the shorter main-campaign silences. They run after the main and focused campaigns; their timings are recovery checks, not baseline capacity estimates.

## Evidence and checks

Every trial retains exact commands, seeds, native summaries, raw request CSVs, per-node samples, node event logs, and stopped node storage. `verify_run.py` independently recomputes request counts, throughput, percentiles, worker shares, failures and gaps. This auditor checks the delivered conditions against node logs, the expected policy and seed, all three state fingerprints at the same index, and direct taken-plan outcome agreement. Quorum trials observe the minority log index twice while two peers are silent. Loss/duplication must appear in both controls and measured counters.

## Results by condition

| Engine | Scenario | Policy | Startup variant | Workers / effort | Users/client | Victim | n | req/s mean ± 95% CI | p99 mean ms | Fully resourced % | Failed |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| direct | forced-snapshot | metric | default | 2 / 100 | 16 |  | 3 | 3624.4 ± 47.7 | 73.6 | 13.4 | 0 |
| paxos | forced-snapshot | metric | default | 2 / 100 | 16 |  | 3 | 832.3 ± 21.2 | 588.6 | 54.2 | 0 |

## Interpretation limits

- This is a finite controlled campaign, not a proof over every fault schedule. Matched conditions have three repetitions; single-trial exploratory configurations are labeled. Windows are short; no long-duration soak or physical power-cut test is claimed.
- A complete trial sums the three near-concurrent native client throughputs. Confidence intervals use independent trial totals. The p99 column averages per-trial percentiles pooled from all three raw client streams. Clients share the same cluster; they are not independent repetitions.
- 316,956 measured plans had unmet resource needs. Request success and resource fulfillment are distinct. The resource pool is deliberately finite; high request throughput must not be described as fully resourced response throughput.
- 281 requests were answered after their measurement window and are excluded from native throughput/latency statistics. Raw CSVs retain them. No request ID is recorded in requests.csv, so raw CSVs alone cannot prove per-ID at-most-once behavior.
- These are different deployed request paths, with different resource-authority and durability boundaries. Their throughput comparison is not an isolated benchmark of consensus algorithms.
- Direct requests can progress without a log majority if resource owners remain reachable. Background outcome durability still requires a majority. Cloud-mode requests require majority log progress.
- Snapshot installation was observed 6 times across retained node logs. 0 frequent-snapshot trials recovered via retained entries rather than demonstrating snapshot installation. Snapshot creation alone is not counted as installation.
- Network faults use application-level silence and message loss/duplication, not switch disconnection or kernel packet reordering. CPU load is real on node 3. Filesystem caches and shared lab host activity affect measurements.
- Bully and Chang–Roberts ring are simulation baselines in this repository, not deployed consensus engines. Their tests run on each physical PC; this is not a distributed physical implementation of those algorithms.
- All machines have 24 logical CPUs and roughly 16 GB RAM; kernel versions differ. Exact host and disk details are retained in environment.json. Monitoring samples at 500 ms and has overhead. Compare fsync timings alongside throughput.

## Audit issues
None in the audited trials.
