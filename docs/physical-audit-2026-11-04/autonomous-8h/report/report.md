# Autonomous 8-hour physical campaign

Status: **running**. 52 executions, 52 passed, 0 findings.

Native measured completions: 4,380,283; failed requests: 0; late replies: 25,404; unmet plans: 7,731.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| raft/forced-snapshot/metric/u16/n3 | 1 | 1 | 1218.5 |
| paxos/forced-snapshot/metric/u16/n3 | 1 | 1 | 892.3 |
| direct/forced-snapshot/metric/u16/n3 | 1 | 1 | 1432.2 |
| direct/membership-scale/metric/u1024/n3 | 1 | 1 | 1435.6 |
| raft/scale/random/u512/n3 | 1 | 1 | 1398.9 |
| direct/one-way/metric/u16/n3 | 1 | 1 | 1424.3 |
| paxos/full-restart/metric/u16/n3 | 1 | 1 | 826.6 |
| direct/scale/metric/u4/n3 | 1 | 1 | 1405.8 |
| raft/membership-scale/metric/u1024/n5 | 1 | 1 | 1922.5 |
| raft/scale/random/u128/n3 | 1 | 1 | 1398.3 |
| direct/cpu/metric/u16/n3 | 1 | 1 | 1443.0 |
| raft/cpu/metric/u16/n3 | 1 | 1 | 1411.2 |
| paxos/asymmetric/metric/u16/n3 | 1 | 1 | 830.8 |
| raft/scale/static/u512/n3 | 1 | 1 | 482.9 |
| direct/rolling-restart/metric/u16/n3 | 1 | 1 | 1429.2 |
| paxos/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 841.0 |
| paxos/scale/random/u128/n3 | 1 | 1 | 987.0 |
| paxos/membership-scale/metric/u1024/n5 | 1 | 1 | 1350.0 |
| raft/scale/static/u4/n3 | 1 | 1 | 505.8 |
| paxos/membership-scale/metric/u1024/n4 | 1 | 1 | 1189.1 |
| raft/partition/metric/u16/n3 | 1 | 1 | 1214.9 |
| paxos/rolling-restart/metric/u16/n3 | 1 | 1 | 862.2 |
| direct/scale/random/u128/n3 | 1 | 1 | 1428.8 |
| paxos/scale/metric/u512/n3 | 1 | 1 | 757.9 |
| raft/membership-scale/metric/u1024/n4 | 1 | 1 | 1719.3 |
| raft/rolling-restart/metric/u16/n3 | 1 | 1 | 1384.3 |
| paxos/scale/metric/u4/n3 | 1 | 1 | 341.8 |
| raft/soak/metric/u8/n3 | 1 | 1 | 146.0 |
| raft/crash-recovery/metric/u128/n3 | 1 | 1 | 1294.8 |
| raft/full-restart/metric/u16/n3 | 1 | 1 | 1311.7 |
| paxos/one-way/metric/u16/n3 | 1 | 1 | 870.9 |
| raft/scale/metric/u128/n3 | 1 | 1 | 1413.1 |
| raft/one-way/metric/u16/n3 | 1 | 1 | 1366.9 |
| direct/chaos/metric/u16/n3 | 1 | 1 | 1444.4 |
| direct/membership-scale/metric/u1024/n4 | 1 | 1 | 1772.8 |
| raft/quorum-recovery/metric/u128/n3 | 1 | 1 | 1204.0 |
| direct/asymmetric/metric/u16/n3 | 1 | 1 | 1419.5 |
| paxos/scale/random/u512/n3 | 1 | 1 | 1003.3 |
| paxos/quorum-recovery/metric/u128/n3 | 1 | 1 | 898.4 |
| paxos/scale/metric/u128/n3 | 1 | 1 | 1040.9 |
| paxos/cpu/metric/u16/n3 | 1 | 1 | 903.5 |
| paxos/crash-recovery/metric/u128/n3 | 1 | 1 | 972.7 |
| paxos/scale/static/u512/n3 | 1 | 1 | 487.5 |
| paxos/stress/metric/u1024/n3 | 1 | 1 | 557.3 |
| direct/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 1412.7 |
| paxos/membership-scale/metric/u1024/n3 | 1 | 1 | 992.1 |
| paxos/chaos/metric/u16/n3 | 1 | 1 | 144.8 |
| direct/crash-recovery/metric/u128/n3 | 1 | 1 | 1331.6 |
| raft/asymmetric/metric/u16/n3 | 1 | 1 | 1328.3 |
| direct/scale/random/u512/n3 | 1 | 1 | 1403.5 |
| raft/imbalance/metric/u16/n3 | 1 | 1 | 1386.0 |
| raft/membership-scale/metric/u1024/n3 | 1 | 1 | 1385.0 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
