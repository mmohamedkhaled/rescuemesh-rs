# Independently paced physical overload sweep

Status: **running**. Recorded trial results: **13**. Missing analysis remains explicit through failed full-arrival accounting.

Each fresh cluster receives a 15s/100-rps baseline, a 20s target pulse, then 120s/100-rps recovery probes and a 70s drain. Rates are aggregate across three client PCs. Three repetitions are planned per method/rate. Every planned arrival is accounted for, including generator misses.

| Method | Target RPC/s | Rep | Actual RPC starts/s | Completions/s during pulse | Target timeouts | Generator misses | p99 response ms | Recovery confirmed s | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| paxos | 1000 | 1 | 999.95 | 997.20 | 0 | 0 | 610.36 | 15.00 | passed |
| direct | 1000 | 1 | 1000.00 | 999.75 | 0 | 0 | 37.65 | 15.00 | passed |
| raft | 1000 | 1 | 999.95 | 999.40 | 0 | 0 | 34.28 | 15.00 | passed |
| paxos | 2000 | 1 | 1999.95 | 1110.60 | 0 | 0 | 30795.86 | 40.00 | performance-findings |
| direct | 2000 | 1 | 1999.95 | 1487.65 | 0 | 0 | 18413.57 | 25.00 | performance-findings |
| raft | 2000 | 1 | 1999.95 | 1477.80 | 0 | 0 | 13504.93 | 25.00 | performance-findings |
| paxos | 5000 | 1 | 4999.85 | 868.60 | 82631 | 0 | 16488.26 | n/a | performance-findings |
| direct | 5000 | 1 | 4999.90 | 799.05 | 81043 | 0 | 56682.16 | n/a | performance-findings |
| raft | 5000 | 1 | 4999.75 | 818.50 | 78708 | 0 | 30602.07 | n/a | performance-findings |
| paxos | 10000 | 1 | 9999.70 | 432.00 | 191362 | 0 | 11228.77 | n/a | performance-findings |
| direct | 10000 | 1 | 9999.60 | 483.05 | 189163 | 0 | 44089.68 | n/a | performance-findings |
| raft | 10000 | 1 | 9999.70 | 565.20 | 188697 | 0 | 10825.67 | n/a | performance-findings |
| paxos | 20000 | 1 | 19999.40 | 223.45 | 395533 | 0 | 9356.53 | n/a | performance-findings |

Actual input is application RPC starts, not a server-acceptance count. Middleware multicasts to three peers and retries. Server received-frame counters include retried requests and direct Take/NotTaken messages. Explicit server overload rejection is unobservable; internal rejected-command events are reported separately. Successful-response percentiles exclude failures, whose counts and raw records remain explicit. Recovery requires low-rate probes and sampled server backlog to return to baseline bounds for three consecutive 5s windows; a client timeout alone is not recovery.

Full arrival accounting and pacing qualification are separate from performance success. Raw CSVs, source/binary identities, sample times, missed observations, faults/guard stops, final convergence checks and stopped stores remain on the controller. The short pulses do not establish sustained 10k/20k capacity, power-loss safety, Byzantine behavior or general history linearizability.
