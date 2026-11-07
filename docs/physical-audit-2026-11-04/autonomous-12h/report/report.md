# Autonomous 12-hour physical campaign

Status: **aborted**. 43 executions, 42 passed, 1 findings.

Native measured completions: 3,272,928; failed requests: 3; late replies: 21,240; unmet plans: 5,709.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| raft/forced-snapshot/metric/u16/n3 | 1 | 1 | 1227.8 |
| paxos/forced-snapshot/metric/u16/n3 | 1 | 1 | 902.8 |
| direct/forced-snapshot/metric/u16/n3 | 1 | 1 | 1436.3 |
| direct/membership-scale/metric/u1024/n3 | 1 | 1 | 1433.5 |
| raft/scale/random/u512/n3 | 1 | 1 | 1400.5 |
| direct/one-way/metric/u16/n3 | 1 | 1 | 1427.7 |
| paxos/full-restart/metric/u16/n3 | 1 | 1 | 826.9 |
| direct/scale/metric/u4/n3 | 1 | 1 | 1405.2 |
| raft/membership-scale/metric/u1024/n5 | 1 | 1 | 1891.3 |
| raft/scale/random/u128/n3 | 1 | 1 | 1399.2 |
| direct/cpu/metric/u16/n3 | 1 | 1 | 1443.1 |
| raft/cpu/metric/u16/n3 | 1 | 1 | 1412.7 |
| paxos/asymmetric/metric/u16/n3 | 1 | 1 | 849.0 |
| raft/scale/static/u512/n3 | 1 | 1 | 479.5 |
| direct/rolling-restart/metric/u16/n3 | 1 | 1 | 1431.7 |
| paxos/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 841.2 |
| paxos/scale/random/u128/n3 | 1 | 1 | 1003.0 |
| paxos/membership-scale/metric/u1024/n5 | 1 | 1 | 1340.3 |
| raft/scale/static/u4/n3 | 1 | 1 | 505.0 |
| paxos/membership-scale/metric/u1024/n4 | 1 | 1 | 1168.7 |
| raft/partition/metric/u16/n3 | 1 | 1 | 1324.0 |
| paxos/rolling-restart/metric/u16/n3 | 1 | 1 | 871.8 |
| direct/scale/random/u128/n3 | 1 | 1 | 1419.6 |
| paxos/scale/metric/u512/n3 | 1 | 1 | 1044.1 |
| raft/membership-scale/metric/u1024/n4 | 1 | 1 | 1691.2 |
| raft/rolling-restart/metric/u16/n3 | 1 | 1 | 1382.2 |
| paxos/scale/metric/u4/n3 | 1 | 1 | 343.0 |
| raft/crash-recovery/metric/u128/n3 | 1 | 1 | 1309.9 |
| raft/full-restart/metric/u16/n3 | 1 | 1 | 1304.9 |
| paxos/one-way/metric/u16/n3 | 1 | 1 | 863.0 |
| raft/scale/metric/u128/n3 | 1 | 1 | 1416.2 |
| raft/one-way/metric/u16/n3 | 1 | 1 | 1370.0 |
| direct/chaos/metric/u16/n3 | 1 | 1 | 1444.3 |
| direct/membership-scale/metric/u1024/n4 | 1 | 1 | 1772.5 |
| raft/quorum-recovery/metric/u128/n3 | 1 | 1 | 1200.8 |
| direct/asymmetric/metric/u16/n3 | 1 | 1 | 1423.0 |
| paxos/scale/random/u512/n3 | 1 | 1 | 1020.4 |
| paxos/quorum-recovery/metric/u128/n3 | 1 | 1 | 910.9 |
| paxos/scale/metric/u128/n3 | 1 | 1 | 1030.2 |
| paxos/cpu/metric/u16/n3 | 1 | 1 | 916.4 |
| paxos/crash-recovery/metric/u128/n3 | 1 | 1 | 956.9 |
| paxos/scale/static/u512/n3 | 1 | 1 | 488.0 |
| paxos/stress/metric/u1024/n3 | 1 | 0 | 498.3 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
