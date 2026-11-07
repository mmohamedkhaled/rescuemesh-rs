# Autonomous 24-hour physical campaign

Status: **aborted**. 30 executions, 29 passed, 1 findings.

Native measured completions: 2,228,398; failed requests: 0; late replies: 12,305; unmet plans: 3,946.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| direct/membership-scale/metric/u1024/n3 | 1 | 1 | 1501.0 |
| raft/scale/random/u512/n3 | 1 | 1 | 1462.3 |
| direct/one-way/metric/u16/n3 | 1 | 1 | 1434.8 |
| paxos/full-restart/metric/u16/n3 | 1 | 1 | 832.7 |
| direct/scale/metric/u4/n3 | 1 | 1 | 1396.1 |
| raft/membership-scale/metric/u1024/n5 | 1 | 1 | 1917.1 |
| raft/scale/random/u128/n3 | 1 | 1 | 1386.1 |
| direct/cpu/metric/u16/n3 | 1 | 1 | 1431.9 |
| raft/cpu/metric/u16/n3 | 1 | 1 | 1409.5 |
| paxos/asymmetric/metric/u16/n3 | 1 | 1 | 835.0 |
| raft/scale/static/u512/n3 | 1 | 1 | 478.8 |
| direct/rolling-restart/metric/u16/n3 | 1 | 1 | 1429.3 |
| paxos/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 840.0 |
| paxos/scale/random/u128/n3 | 1 | 1 | 1001.5 |
| paxos/membership-scale/metric/u1024/n5 | 1 | 1 | 1429.2 |
| raft/scale/static/u4/n3 | 1 | 1 | 506.6 |
| paxos/membership-scale/metric/u1024/n4 | 1 | 1 | 1153.2 |
| raft/partition/metric/u16/n3 | 1 | 1 | 1259.0 |
| paxos/rolling-restart/metric/u16/n3 | 1 | 1 | 867.9 |
| direct/scale/random/u128/n3 | 1 | 1 | 1415.7 |
| paxos/scale/metric/u512/n3 | 1 | 1 | 1007.4 |
| raft/membership-scale/metric/u1024/n4 | 1 | 1 | 1689.5 |
| raft/rolling-restart/metric/u16/n3 | 1 | 1 | 1379.8 |
| direct/forced-snapshot/metric/u16/n3 | 1 | 1 | 1413.8 |
| paxos/scale/metric/u4/n3 | 1 | 1 | 340.3 |
| raft/crash-recovery/metric/u128/n3 | 1 | 1 | 1283.5 |
| raft/full-restart/metric/u16/n3 | 1 | 1 | 1267.9 |
| paxos/one-way/metric/u16/n3 | 1 | 1 | 859.0 |
| raft/scale/metric/u128/n3 | 1 | 1 | 1383.5 |
| raft/forced-snapshot/metric/u16/n3 | 1 | 0 | 867.9 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
