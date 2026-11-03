# RescueMesh six-PC focused supplement — 2026-11-03

COMPLETED FINITE CAMPAIGN

27/27 three-client trials audited; 81 native client runs; 1,396,993 measured completions; 0 failed requests; 0 audit issues.

## What ran

Focused tests on the same six PCs and pinned protocol revisions as the main campaign: three SIGKILL/restart repetitions per engine using the original durable data; three Raft leadership-transfer trials; three repetitions each of Raft without pre-vote and without check-quorum; one 18 s periodic-fault run per engine; one 3,000-user stress trial per engine; and one 198-user, 8-worker, effort-30 throughput trial per engine. Other trials use effort 100 and two workers. Durability stays enabled. Workload windows are 10–18 s plus 1 s warm-up. The stress/fast/periodic configurations each have a single trial and no confidence interval. Startup variants are kept separate. After workloads, rm-dirbench measures query populations 100/1,000/5,000; five updates at 0%/20% client-message loss; and node-2 directory recovery after 4 s silence. Each directory condition has three repetitions. The supplement runs after the main campaign, with no overlapping performance loads.

## Evidence and checks

Every trial retains exact commands, seeds, native summaries, raw request CSVs, per-node samples, node event logs, and stopped node storage. `verify_run.py` independently recomputes request counts, throughput, percentiles, worker shares, failures and gaps. This auditor checks the delivered conditions against node logs, the expected policy and seed, all three state fingerprints at the same index, and direct taken-plan outcome agreement. Quorum trials observe the minority log index twice while two peers are silent. Loss/duplication must appear in both controls and measured counters.

## Results by condition

| Engine | Scenario | Policy | Startup variant | Workers / effort | Users/client | Victim | n | req/s mean ± 95% CI | p99 mean ms | Fully resourced % | Failed |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| direct | crash | metric | default | 2 / 100 | 16 |  | 3 | 3978.7 ± 33.5 | 66.3 | 12.2 | 0 |
| direct | fast | metric | default | 8 / 30 | 66 |  | 1 | 26626.8 | 41.0 | 1.9 | 0 |
| direct | periodic | metric | default | 2 / 100 | 16 |  | 1 | 2769.7 | 74.5 | 17.9 | 0 |
| direct | stress | metric | default | 2 / 100 | 1000 |  | 1 | 4132.0 | 2879.4 | 11.1 | 0 |
| paxos | crash | metric | default | 2 / 100 | 16 |  | 3 | 892.0 ± 60.5 | 525.7 | 48.5 | 0 |
| paxos | fast | metric | default | 8 / 30 | 66 |  | 1 | 3157.0 | 551.9 | 14.8 | 0 |
| paxos | periodic | metric | default | 2 / 100 | 16 |  | 1 | 955.2 | 497.0 | 41.9 | 0 |
| paxos | stress | metric | default | 2 / 100 | 1000 |  | 1 | 2041.2 | 3893.9 | 20.0 | 0 |
| raft | crash | metric | default | 2 / 100 | 16 |  | 3 | 3735.9 ± 97.2 | 38.3 | 14.2 | 0 |
| raft | failure | metric | --no-check-quorum | 2 / 100 | 16 | 1 | 3 | 3268.9 ± 127.4 | 44.3 | 16.1 | 0 |
| raft | failure | metric | --no-pre-vote | 2 / 100 | 16 | 1 | 3 | 3310.0 ± 56.0 | 43.9 | 15.7 | 0 |
| raft | fast | metric | default | 8 / 30 | 66 |  | 1 | 15505.2 | 51.3 | 3.6 | 0 |
| raft | periodic | metric | default | 2 / 100 | 16 |  | 1 | 3158.2 | 45.8 | 16.1 | 0 |
| raft | stress | metric | default | 2 / 100 | 1000 |  | 1 | 3762.0 | 3168.6 | 13.1 | 0 |
| raft | transfer | metric | default | 2 / 100 | 16 |  | 3 | 4079.5 ± 62.0 | 35.6 | 13.1 | 0 |

## Interpretation limits

- This is a finite controlled campaign, not a proof over every fault schedule. Matched conditions have three repetitions; single-trial exploratory configurations are labeled. Windows are short; no long-duration soak or physical power-cut test is claimed.
- A complete trial sums the three near-concurrent native client throughputs. Confidence intervals use independent trial totals. The p99 column averages per-trial percentiles pooled from all three raw client streams. Clients share the same cluster; they are not independent repetitions.
- 1,228,176 measured plans had unmet resource needs. Request success and resource fulfillment are distinct. The resource pool is deliberately finite; high request throughput must not be described as fully resourced response throughput.
- 10,500 requests were answered after their measurement window and are excluded from native throughput/latency statistics. Raw CSVs retain them. No request ID is recorded in requests.csv, so raw CSVs alone cannot prove per-ID at-most-once behavior.
- These are different deployed request paths, with different resource-authority and durability boundaries. Their throughput comparison is not an isolated benchmark of consensus algorithms.
- Direct requests can progress without a log majority if resource owners remain reachable. Background outcome durability still requires a majority. Cloud-mode requests require majority log progress.
- Snapshot installation was observed 9 times across retained node logs. 0 frequent-snapshot trials recovered via retained entries rather than demonstrating snapshot installation. Snapshot creation alone is not counted as installation.
- Network faults use application-level silence and message loss/duplication, not switch disconnection or kernel packet reordering. CPU load is real on node 3. Filesystem caches and shared lab host activity affect measurements.
- Bully and Chang–Roberts ring are simulation baselines in this repository, not deployed consensus engines. Their tests run on each physical PC; this is not a distributed physical implementation of those algorithms.
- All machines have 24 logical CPUs and roughly 16 GB RAM; kernel versions differ. Exact host and disk details are retained in environment.json. Monitoring samples at 500 ms and has overhead. Compare fsync timings alongside throughput.

## Audit issues
None in the audited trials.
