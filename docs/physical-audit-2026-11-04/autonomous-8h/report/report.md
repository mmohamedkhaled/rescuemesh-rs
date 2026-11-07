# Autonomous 8-hour physical campaign

Status: **completed**. 163 executions, 163 passed, 0 findings.

Native measured completions: 14,273,762; failed requests: 0; late replies: 85,317; unmet plans: 17,816.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| raft/forced-snapshot/metric/u16/n3 | 3 | 3 | 1218.5, 1193.1, 1183.9 |
| paxos/forced-snapshot/metric/u16/n3 | 3 | 3 | 892.3, 889.1, 890.7 |
| direct/forced-snapshot/metric/u16/n3 | 3 | 3 | 1432.2, 1405.7, 1423.5 |
| direct/membership-scale/metric/u1024/n3 | 2 | 2 | 1435.6, 1434.6 |
| raft/scale/random/u512/n3 | 2 | 2 | 1398.9, 1365.4 |
| direct/one-way/metric/u16/n3 | 2 | 2 | 1424.3, 1424.6 |
| paxos/full-restart/metric/u16/n3 | 2 | 2 | 826.6, 830.5 |
| direct/scale/metric/u4/n3 | 2 | 2 | 1405.8, 1383.0 |
| raft/membership-scale/metric/u1024/n5 | 2 | 2 | 1922.5, 1879.6 |
| raft/scale/random/u128/n3 | 2 | 2 | 1398.3, 1392.0 |
| direct/cpu/metric/u16/n3 | 2 | 2 | 1443.0, 1476.6 |
| raft/cpu/metric/u16/n3 | 2 | 2 | 1411.2, 1420.6 |
| paxos/asymmetric/metric/u16/n3 | 2 | 2 | 830.8, 838.2 |
| raft/scale/static/u512/n3 | 2 | 2 | 482.9, 485.0 |
| direct/rolling-restart/metric/u16/n3 | 2 | 2 | 1429.2, 1415.4 |
| paxos/delay-loss-duplicate/metric/u16/n3 | 2 | 2 | 841.0, 846.7 |
| paxos/scale/random/u128/n3 | 2 | 2 | 987.0, 1018.5 |
| paxos/membership-scale/metric/u1024/n5 | 2 | 2 | 1350.0, 1365.4 |
| raft/scale/static/u4/n3 | 2 | 2 | 505.8, 503.7 |
| paxos/membership-scale/metric/u1024/n4 | 2 | 2 | 1189.1, 1138.5 |
| raft/partition/metric/u16/n3 | 2 | 2 | 1214.9, 1084.7 |
| paxos/rolling-restart/metric/u16/n3 | 2 | 2 | 862.2, 870.6 |
| direct/scale/random/u128/n3 | 2 | 2 | 1428.8, 1416.8 |
| paxos/scale/metric/u512/n3 | 2 | 2 | 757.9, 834.2 |
| raft/membership-scale/metric/u1024/n4 | 2 | 2 | 1719.3, 1687.8 |
| raft/rolling-restart/metric/u16/n3 | 2 | 2 | 1384.3, 1390.0 |
| paxos/scale/metric/u4/n3 | 2 | 2 | 341.8, 336.1 |
| raft/soak/metric/u8/n3 | 2 | 2 | 146.0, 144.1 |
| raft/crash-recovery/metric/u128/n3 | 2 | 2 | 1294.8, 1288.3 |
| raft/full-restart/metric/u16/n3 | 2 | 2 | 1311.7, 1306.9 |
| paxos/one-way/metric/u16/n3 | 2 | 2 | 870.9, 864.2 |
| raft/scale/metric/u128/n3 | 2 | 2 | 1413.1, 1383.4 |
| raft/one-way/metric/u16/n3 | 2 | 2 | 1366.9, 1367.0 |
| direct/chaos/metric/u16/n3 | 2 | 2 | 1444.4, 1438.9 |
| direct/membership-scale/metric/u1024/n4 | 2 | 2 | 1772.8, 1777.7 |
| raft/quorum-recovery/metric/u128/n3 | 2 | 2 | 1204.0, 1207.0 |
| direct/asymmetric/metric/u16/n3 | 2 | 2 | 1419.5, 1379.9 |
| paxos/scale/random/u512/n3 | 3 | 3 | 1003.3, 1048.4, 1016.3 |
| paxos/quorum-recovery/metric/u128/n3 | 2 | 2 | 898.4, 894.1 |
| paxos/scale/metric/u128/n3 | 2 | 2 | 1040.9, 1074.5 |
| paxos/cpu/metric/u16/n3 | 2 | 2 | 903.5, 906.6 |
| paxos/crash-recovery/metric/u128/n3 | 2 | 2 | 972.7, 957.1 |
| paxos/scale/static/u512/n3 | 2 | 2 | 487.5, 490.0 |
| paxos/stress/metric/u1024/n3 | 2 | 2 | 557.3, 519.5 |
| direct/delay-loss-duplicate/metric/u16/n3 | 2 | 2 | 1412.7, 1416.9 |
| paxos/membership-scale/metric/u1024/n3 | 2 | 2 | 992.1, 1087.9 |
| paxos/chaos/metric/u16/n3 | 2 | 2 | 144.8, 133.9 |
| direct/crash-recovery/metric/u128/n3 | 2 | 2 | 1331.6, 1290.5 |
| raft/asymmetric/metric/u16/n3 | 2 | 2 | 1328.3, 1293.9 |
| direct/scale/random/u512/n3 | 2 | 2 | 1403.5, 1393.3 |
| raft/imbalance/metric/u16/n3 | 2 | 2 | 1386.0, 1362.8 |
| raft/membership-scale/metric/u1024/n3 | 2 | 2 | 1385.0, 1398.7 |
| paxos/soak/metric/u8/n3 | 1 | 1 | 139.7 |
| raft/scale/static/u128/n3 | 2 | 2 | 501.9, 499.7 |
| direct/scale/static/u512/n3 | 2 | 2 | 466.7, 467.3 |
| direct/scale/static/u4/n3 | 3 | 3 | 492.0, 492.4, 492.1 |
| direct/imbalance/metric/u16/n3 | 2 | 2 | 1451.8, 1383.8 |
| direct/scale/static/u128/n3 | 2 | 2 | 482.2, 484.2 |
| raft/delay-loss-duplicate/metric/u16/n3 | 2 | 2 | 1344.8, 1305.6 |
| paxos/scale/static/u128/n3 | 2 | 2 | 504.5, 503.6 |
| paxos/partition/metric/u16/n3 | 2 | 2 | 867.0, 871.6 |
| direct/stress/metric/u1024/n3 | 3 | 3 | 1342.1, 1337.7, 1350.1 |
| raft/chaos/metric/u16/n3 | 3 | 3 | 623.7, 605.8, 622.0 |
| direct/quorum-recovery/metric/u128/n3 | 2 | 2 | 1319.8, 1300.9 |
| raft/scale/random/u4/n3 | 2 | 2 | 960.5, 957.3 |
| direct/scale/metric/u512/n3 | 2 | 2 | 1394.9, 1337.4 |
| direct/partition/metric/u16/n3 | 2 | 2 | 1414.6, 1419.3 |
| raft/stress/metric/u1024/n3 | 2 | 2 | 1320.1, 1299.4 |
| direct/membership-scale/metric/u1024/n5 | 2 | 2 | 2005.0, 1988.9 |
| raft/scale/metric/u4/n3 | 2 | 2 | 852.7, 845.6 |
| direct/scale/random/u4/n3 | 2 | 2 | 1289.7, 1268.7 |
| paxos/scale/static/u4/n3 | 3 | 3 | 508.0, 508.7, 518.4 |
| raft/scale/metric/u512/n3 | 3 | 3 | 1407.7, 1348.3, 1402.9 |
| direct/full-restart/metric/u16/n3 | 2 | 2 | 1386.7, 1386.3 |
| direct/scale/metric/u128/n3 | 2 | 2 | 1442.9, 1408.7 |
| paxos/imbalance/metric/u16/n3 | 2 | 2 | 894.4, 875.7 |
| paxos/scale/random/u4/n3 | 2 | 2 | 370.9, 375.0 |
| direct/soak/metric/u8/n3 | 1 | 1 | 150.1 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
