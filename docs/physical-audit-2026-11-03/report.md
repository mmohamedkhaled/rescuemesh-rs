# RescueMesh six-PC campaign — 2026-11-03

COMPLETED FINITE CAMPAIGN

171/171 three-client trials audited; 513 native client runs; 3,470,665 measured completions; 0 failed requests; 0 audit issues.

## What ran

Three separate cloud PCs and three client PCs on the campus LAN. Raft: `main` at `09c328a2ab3f842f3c4a012ccea4804a463f6686`. Shared-log cloud and direct directory mode: `direct-bidding` at `7cb854bbcef06042712eaf8fdcb4e74ab5fdebbd`. Each revision was built and its full Rust suite executed separately on all six PCs. The finite matrix uses three independent repetitions, three worker policies, 4/32/128 users per client, 60 ms worker delay, four CPU-burn threads, 4 s silence of each server, 10% loss plus 10% duplication, two-peer silence, and frequent snapshot creation with failure. Planner effort is 100, worker threads 2, warm-up 1 s, measured windows 6–12 s, durable fsync enabled. Cloud trials seed 1,200 resources; direct trials use 400 resource clients on each client PC.

## Evidence and checks

Every trial retains exact commands, seeds, native summaries, raw request CSVs, per-node samples, node event logs, and stopped node storage. `verify_run.py` independently recomputes request counts, throughput, percentiles, worker shares, failures and gaps. This auditor checks the delivered conditions against node logs, the expected policy and seed, all three state fingerprints at the same index, and direct taken-plan outcome agreement. Quorum trials observe the minority log index twice while two peers are silent. Loss/duplication must appear in both controls and measured counters.

## Results by condition

| Engine | Scenario | Policy | Startup variant | Workers / effort | Users/client | Victim | n | req/s mean ± 95% CI | p99 mean ms | Fully resourced % | Failed |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| direct | chaos | metric | default | 2 / 100 | 16 |  | 3 | 4416.3 ± 56.7 | 59.3 | 10.9 | 0 |
| direct | cpu | metric | default | 2 / 100 | 16 |  | 3 | 4512.2 ± 337.1 | 62.3 | 10.7 | 0 |
| direct | failure | metric | default | 2 / 100 | 16 | 1 | 3 | 3498.1 ± 90.2 | 69.2 | 13.6 | 0 |
| direct | failure | metric | default | 2 / 100 | 16 | 2 | 3 | 3478.1 ± 83.8 | 70.1 | 13.8 | 0 |
| direct | failure | metric | default | 2 / 100 | 16 | 3 | 3 | 3547.7 ± 51.2 | 70.2 | 13.4 | 0 |
| direct | imbalance | metric | default | 2 / 100 | 16 |  | 3 | 3858.6 ± 43.4 | 68.4 | 12.9 | 0 |
| direct | imbalance | random | default | 2 / 100 | 16 |  | 3 | 2251.3 ± 27.2 | 117.2 | 13.2 | 0 |
| direct | imbalance | static | default | 2 / 100 | 16 |  | 3 | 765.3 ± 6.5 | 1472.9 | 21.8 | 0 |
| direct | quorum | metric | default | 2 / 100 | 16 |  | 3 | 3077.9 ± 100.5 | 80.7 | 12.8 | 0 |
| direct | scale | metric | default | 2 / 100 | 128 |  | 3 | 4527.1 ± 172.8 | 400.8 | 10.9 | 0 |
| direct | scale | metric | default | 2 / 100 | 32 |  | 3 | 4634.6 ± 147.7 | 83.1 | 11.1 | 0 |
| direct | scale | metric | default | 2 / 100 | 4 |  | 3 | 3664.9 ± 97.8 | 43.1 | 14.4 | 0 |
| direct | scale | random | default | 2 / 100 | 128 |  | 3 | 4569.8 ± 160.4 | 257.3 | 10.7 | 0 |
| direct | scale | random | default | 2 / 100 | 32 |  | 3 | 4590.4 ± 61.8 | 91.3 | 11.3 | 0 |
| direct | scale | random | default | 2 / 100 | 4 |  | 3 | 3365.5 ± 106.1 | 46.0 | 15.6 | 0 |
| direct | scale | static | default | 2 / 100 | 128 |  | 3 | 1436.7 ± 66.6 | 535.1 | 18.5 | 0 |
| direct | scale | static | default | 2 / 100 | 32 |  | 3 | 1509.2 ± 9.0 | 159.9 | 17.7 | 0 |
| direct | scale | static | default | 2 / 100 | 4 |  | 3 | 1513.5 ± 9.4 | 53.2 | 17.6 | 0 |
| direct | snapshot | metric | default | 2 / 100 | 16 |  | 3 | 3445.7 ± 54.9 | 71.5 | 13.8 | 0 |
| paxos | chaos | metric | default | 2 / 100 | 16 |  | 3 | 136.0 ± 46.5 | 1082.0 | 99.1 | 0 |
| paxos | cpu | metric | default | 2 / 100 | 16 |  | 3 | 875.4 ± 8.2 | 573.7 | 50.7 | 0 |
| paxos | failure | metric | default | 2 / 100 | 16 | 1 | 3 | 871.5 ± 248.9 | 536.6 | 50.1 | 0 |
| paxos | failure | metric | default | 2 / 100 | 16 | 2 | 3 | 943.5 ± 313.1 | 499.3 | 45.2 | 0 |
| paxos | failure | metric | default | 2 / 100 | 16 | 3 | 3 | 915.3 ± 50.2 | 506.8 | 46.6 | 0 |
| paxos | imbalance | metric | default | 2 / 100 | 16 |  | 3 | 832.1 ± 96.8 | 666.3 | 54.7 | 0 |
| paxos | imbalance | random | default | 2 / 100 | 16 |  | 3 | 427.2 ± 61.0 | 1462.0 | 70.5 | 0 |
| paxos | imbalance | static | default | 2 / 100 | 16 |  | 3 | 799.6 ± 6.2 | 1471.9 | 34.6 | 0 |
| paxos | quorum | metric | default | 2 / 100 | 16 |  | 3 | 602.3 ± 56.6 | 892.3 | 52.8 | 0 |
| paxos | scale | metric | default | 2 / 100 | 128 |  | 3 | 2392.3 ± 74.3 | 1114.7 | 18.2 | 0 |
| paxos | scale | metric | default | 2 / 100 | 32 |  | 3 | 1665.1 ± 272.2 | 709.3 | 25.9 | 0 |
| paxos | scale | metric | default | 2 / 100 | 4 |  | 3 | 333.5 ± 19.9 | 198.0 | 100.0 | 0 |
| paxos | scale | random | default | 2 / 100 | 128 |  | 3 | 2049.3 ± 590.8 | 877.0 | 23.0 | 0 |
| paxos | scale | random | default | 2 / 100 | 32 |  | 3 | 1015.9 ± 196.5 | 481.9 | 46.2 | 0 |
| paxos | scale | random | default | 2 / 100 | 4 |  | 3 | 357.4 ± 30.8 | 128.4 | 99.8 | 0 |
| paxos | scale | static | default | 2 / 100 | 128 |  | 3 | 1456.4 ± 67.2 | 486.5 | 33.6 | 0 |
| paxos | scale | static | default | 2 / 100 | 32 |  | 3 | 1500.5 ± 79.6 | 161.5 | 34.8 | 0 |
| paxos | scale | static | default | 2 / 100 | 4 |  | 3 | 680.1 ± 7.1 | 33.3 | 72.5 | 0 |
| paxos | snapshot | metric | default | 2 / 100 | 16 |  | 3 | 902.0 ± 258.7 | 545.4 | 48.0 | 0 |
| raft | chaos | metric | default | 2 / 100 | 16 |  | 3 | 594.6 ± 43.8 | 498.6 | 75.3 | 0 |
| raft | cpu | metric | default | 2 / 100 | 16 |  | 3 | 4058.4 ± 41.3 | 36.0 | 13.3 | 0 |
| raft | failure | metric | default | 2 / 100 | 16 | 1 | 3 | 3402.3 ± 197.5 | 42.4 | 15.5 | 0 |
| raft | failure | metric | default | 2 / 100 | 16 | 2 | 3 | 3374.0 ± 219.6 | 43.8 | 15.6 | 0 |
| raft | failure | metric | default | 2 / 100 | 16 | 3 | 3 | 3459.6 ± 155.9 | 40.3 | 15.2 | 0 |
| raft | imbalance | metric | default | 2 / 100 | 16 |  | 3 | 3541.9 ± 63.8 | 39.7 | 15.2 | 0 |
| raft | imbalance | random | default | 2 / 100 | 16 |  | 3 | 2095.9 ± 34.0 | 59.2 | 14.8 | 0 |
| raft | imbalance | static | default | 2 / 100 | 16 |  | 3 | 791.1 ± 4.6 | 1474.8 | 34.9 | 0 |
| raft | quorum | metric | default | 2 / 100 | 16 |  | 3 | 2739.9 ± 78.9 | 34.3 | 13.4 | 0 |
| raft | scale | metric | default | 2 / 100 | 128 |  | 3 | 4468.5 ± 123.7 | 343.4 | 11.2 | 0 |
| raft | scale | metric | default | 2 / 100 | 32 |  | 3 | 4444.3 ± 187.6 | 67.3 | 12.0 | 0 |
| raft | scale | metric | default | 2 / 100 | 4 |  | 3 | 944.7 ± 83.3 | 34.8 | 55.3 | 0 |
| raft | scale | random | default | 2 / 100 | 128 |  | 3 | 4366.6 ± 264.1 | 389.0 | 11.6 | 0 |
| raft | scale | random | default | 2 / 100 | 32 |  | 3 | 4441.5 ± 32.5 | 77.5 | 12.1 | 0 |
| raft | scale | random | default | 2 / 100 | 4 |  | 3 | 1123.2 ± 31.9 | 26.8 | 47.0 | 0 |
| raft | scale | static | default | 2 / 100 | 128 |  | 3 | 1501.3 ± 52.6 | 461.4 | 32.3 | 0 |
| raft | scale | static | default | 2 / 100 | 32 |  | 3 | 1481.7 ± 132.0 | 168.7 | 35.2 | 0 |
| raft | scale | static | default | 2 / 100 | 4 |  | 3 | 1275.9 ± 20.6 | 18.8 | 41.4 | 0 |
| raft | snapshot | metric | default | 2 / 100 | 16 |  | 3 | 2087.2 ± 69.6 | 65.8 | 24.4 | 0 |

## Interpretation limits

- This is a finite controlled campaign, not a proof over every fault schedule. Matched conditions have three repetitions; single-trial exploratory configurations are labeled. Windows are short; no long-duration soak or physical power-cut test is claimed.
- A complete trial sums the three near-concurrent native client throughputs. Confidence intervals use independent trial totals. The p99 column averages per-trial percentiles pooled from all three raw client streams. Clients share the same cluster; they are not independent repetitions.
- 2,815,569 measured plans had unmet resource needs. Request success and resource fulfillment are distinct. The resource pool is deliberately finite; high request throughput must not be described as fully resourced response throughput.
- 17,173 requests were answered after their measurement window and are excluded from native throughput/latency statistics. Raw CSVs retain them. No request ID is recorded in requests.csv, so raw CSVs alone cannot prove per-ID at-most-once behavior.
- These are different deployed request paths, with different resource-authority and durability boundaries. Their throughput comparison is not an isolated benchmark of consensus algorithms.
- Direct requests can progress without a log majority if resource owners remain reachable. Background outcome durability still requires a majority. Cloud-mode requests require majority log progress.
- Snapshot installation was observed 12 times across retained node logs. 6 frequent-snapshot trials recovered via retained entries rather than demonstrating snapshot installation. Snapshot creation alone is not counted as installation.
- Network faults use application-level silence and message loss/duplication, not switch disconnection or kernel packet reordering. CPU load is real on node 3. Filesystem caches and shared lab host activity affect measurements.
- Bully and Chang–Roberts ring are simulation baselines in this repository, not deployed consensus engines. Their tests run on each physical PC; this is not a distributed physical implementation of those algorithms.
- All machines have 24 logical CPUs and roughly 16 GB RAM; kernel versions differ. Exact host and disk details are retained in environment.json. Monitoring samples at 500 ms and has overhead. Compare fsync timings alongside throughput.

## Audit issues
None in the audited trials.
