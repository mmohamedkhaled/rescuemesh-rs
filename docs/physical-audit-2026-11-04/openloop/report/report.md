# Independently paced physical overload sweep

Status: **completed-with-findings**. Recorded trial results: **45**. Missing analysis remains explicit through failed full-arrival accounting.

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
| direct | 20000 | 1 | 19999.65 | 308.30 | 393828 | 0 | 15612.68 | n/a | performance-findings |
| raft | 20000 | 1 | 19999.70 | 352.70 | 392946 | 0 | 5922.94 | n/a | performance-findings |
| direct | 1000 | 2 | 999.95 | 999.75 | 0 | 0 | 37.87 | 15.00 | passed |
| raft | 1000 | 2 | 999.95 | 999.45 | 0 | 0 | 34.01 | 15.00 | passed |
| paxos | 1000 | 2 | 1000.00 | 997.35 | 0 | 0 | 1062.27 | 15.00 | passed |
| direct | 2000 | 2 | 1999.95 | 1470.00 | 0 | 0 | 14336.58 | 25.00 | performance-findings |
| raft | 2000 | 2 | 1999.85 | 1481.20 | 0 | 0 | 16796.12 | 25.00 | performance-findings |
| paxos | 2000 | 2 | 2000.00 | 852.30 | 18608 | 0 | 18617.81 | n/a | performance-findings |
| direct | 5000 | 2 | 4999.85 | 771.45 | 81248 | 0 | 57207.68 | n/a | performance-findings |
| raft | 5000 | 2 | 4999.80 | 644.35 | 86974 | 0 | 15462.99 | n/a | performance-findings |
| paxos | 5000 | 2 | 4999.95 | 628.55 | 87432 | 0 | 14716.67 | n/a | performance-findings |
| direct | 10000 | 2 | 9999.80 | 483.65 | 189261 | 0 | 45879.86 | n/a | performance-findings |
| raft | 10000 | 2 | 9999.70 | 369.60 | 192609 | 0 | 8567.71 | n/a | performance-findings |
| paxos | 10000 | 2 | 9999.55 | 677.75 | 183199 | 0 | 25217.36 | n/a | performance-findings |
| direct | 20000 | 2 | 19999.30 | 308.40 | 393826 | 0 | 15271.47 | n/a | performance-findings |
| raft | 20000 | 2 | 19999.60 | 313.35 | 393734 | 0 | 5371.93 | n/a | performance-findings |
| paxos | 20000 | 2 | 19999.45 | 457.15 | 384266 | 0 | 53047.26 | n/a | performance-findings |
| raft | 1000 | 3 | 999.95 | 999.35 | 0 | 0 | 34.47 | 15.00 | passed |
| paxos | 1000 | 3 | 1000.00 | 997.90 | 0 | 0 | 526.82 | 15.00 | passed |
| direct | 1000 | 3 | 999.95 | 999.65 | 0 | 0 | 41.74 | 15.00 | passed |
| raft | 2000 | 3 | 1999.90 | 1476.80 | 0 | 1 | 14566.49 | 25.00 | performance-findings |
| paxos | 2000 | 3 | 1999.85 | 877.95 | 22441 | 1 | 13944.20 | n/a | performance-findings |
| direct | 2000 | 3 | 1999.90 | 1476.10 | 0 | 0 | 14594.92 | 25.00 | performance-findings |
| raft | 5000 | 3 | 4999.85 | 1159.45 | 71354 | 0 | 30176.07 | n/a | performance-findings |
| paxos | 5000 | 3 | 4999.85 | 350.65 | 92988 | 0 | 7066.48 | n/a | performance-findings |
| direct | 5000 | 3 | 4999.80 | 764.65 | 81561 | 0 | 56310.22 | n/a | performance-findings |
| raft | 10000 | 3 | 9999.75 | 378.10 | 192439 | 0 | 7352.15 | n/a | performance-findings |
| paxos | 10000 | 3 | 9999.70 | 485.55 | 190274 | 0 | 12593.64 | n/a | performance-findings |
| direct | 10000 | 3 | 9999.75 | 484.55 | 189145 | 0 | 49018.11 | n/a | performance-findings |
| raft | 20000 | 3 | 19999.40 | 331.05 | 393380 | 0 | 9740.53 | n/a | performance-findings |
| paxos | 20000 | 3 | 19999.55 | 63.15 | 398739 | 0 | 1320.62 | n/a | performance-findings |
| direct | 20000 | 3 | 19999.30 | 312.55 | 393745 | 0 | 14891.55 | n/a | performance-findings |

Actual input is application RPC starts, not a server-acceptance count. Middleware multicasts to three peers and retries. Server received-frame counters include retried requests and direct Take/NotTaken messages. Explicit server overload rejection is unobservable; internal rejected-command events are reported separately. Successful-response percentiles exclude failures, whose counts and raw records remain explicit. Recovery requires low-rate probes and sampled server backlog to return to baseline bounds for three consecutive 5s windows; a client timeout alone is not recovery.

Full arrival accounting and pacing qualification are separate from performance success. Raw CSVs, source/binary identities, sample times, missed observations, faults/guard stops, final convergence checks and stopped stores remain on the controller. The short pulses do not establish sustained 10k/20k capacity, power-loss safety, Byzantine behavior or general history linearizability.
