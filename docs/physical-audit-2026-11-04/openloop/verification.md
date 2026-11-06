# Final fixed-rate sweep verification

Completed **2026-11-04T19:45:08.777109+02:00**. All **45** unique method/rate/repetition conditions
executed with complete arrival accounting and qualified input pacing. Results
are **9 passes and 36 performance findings**. No failed condition was retried
or pooled into another repetition.

| Method | Target RPC/s | Trials | Passes | Actual starts/s, median | Target timeouts, min–max % | Successful-response p99, median ms | Recovered within 120s |
|---|---:|---:|---:|---:|---:|---:|---:|
| raft | 1000 | 3 | 3 | 999.95 | 0.00–0.00 | 34.28 | 3/3 |
| paxos | 1000 | 3 | 3 | 1000.00 | 0.00–0.00 | 610.36 | 3/3 |
| direct | 1000 | 3 | 3 | 999.95 | 0.00–0.00 | 37.87 | 3/3 |
| raft | 2000 | 3 | 0 | 1999.90 | 0.00–0.00 | 14566.49 | 3/3 |
| paxos | 2000 | 3 | 0 | 1999.95 | 0.00–56.10 | 18617.81 | 1/3 |
| direct | 2000 | 3 | 0 | 1999.95 | 0.00–0.00 | 14594.92 | 3/3 |
| raft | 5000 | 3 | 0 | 4999.80 | 71.35–86.97 | 30176.07 | 0/3 |
| paxos | 5000 | 3 | 0 | 4999.85 | 82.63–92.99 | 14716.67 | 0/3 |
| direct | 5000 | 3 | 0 | 4999.85 | 81.04–81.56 | 56682.16 | 0/3 |
| raft | 10000 | 3 | 0 | 9999.70 | 94.35–96.30 | 8567.71 | 0/3 |
| paxos | 10000 | 3 | 0 | 9999.70 | 91.60–95.68 | 12593.64 | 0/3 |
| direct | 10000 | 3 | 0 | 9999.75 | 94.57–94.63 | 45879.86 | 0/3 |
| raft | 20000 | 3 | 0 | 19999.60 | 98.24–98.43 | 5922.94 | 0/3 |
| paxos | 20000 | 3 | 0 | 19999.45 | 96.07–99.68 | 9356.53 | 0/3 |
| direct | 20000 | 3 | 0 | 19999.30 | 98.44–98.46 | 15271.47 | 0/3 |

The target cohorts contain **6,840,000 planned arrivals, 6,839,998 dispatched
application starts, 6,031,134 native/observer timeouts and two generator misses**.
Counts aggregate the target phases only; recovery probes are separate. Every
method passes its three 1k pulses; every 2k-and-higher condition has a performance
finding. This establishes an overload boundary in this finite workload, not
sustained capacity or a universal service-rate limit.

Successful-response p99 is conditional on receiving a successful response. Its
fall at extreme overload does not imply improved latency: most target requests
time out. The table shows trial medians and timeout ranges over three complete
trials, not confidence intervals over individual requests.

Actual starts are application invocations; multicast/retry traffic and server
acceptance are different quantities. Explicit server overload rejection is
unobservable. Recovery requires three consecutive healthy probe/backlog windows;
a timeout alone does not establish recovery. Planning-job queues exclude other
TCP/event queues. See the [measurement definitions](../../physical-openloop.md).

All **135 stopped stores** were audited. **Six full replays refused later
noncontiguous tails**; all six separately observed applied prefixes replay safely
and match their observed hashes. There are **zero unresolved audit failures**.
This is retained-history validation, not a claim that every full tail replayed
or that hardware power-cut safety was tested.

[Final controller state](status.json), [all per-trial results](report/report.md),
[storage audit](report/storage-audit.json) and [verified raw request archive](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261104-openloop01)
retain the detailed evidence. The request archive contains 164,715,451 bytes,
SHA-256 `ec58d3668438e7b7437aae27c4888b449e11830b9dd3267a6476b1a0c233434c`. Node WALs/events remain on the controller.
