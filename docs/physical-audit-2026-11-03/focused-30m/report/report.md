# Focused physical campaign

Status: **completed**. 30 executions, 30 passed, 0 findings.

Native measured completions: 926,235; failed requests: 0; late replies: 16,743; unmet plans: 1,469.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| raft/forced-snapshot/metric/u16/n3 | 1 | 1 | 1376.7 |
| paxos/forced-snapshot/metric/u16/n3 | 1 | 1 | 827.7 |
| direct/forced-snapshot/metric/u16/n3 | 1 | 1 | 1376.6 |
| raft/scale/metric/u4/n3 | 1 | 1 | 865.4 |
| paxos/scale/metric/u4/n3 | 1 | 1 | 329.5 |
| direct/scale/metric/u4/n3 | 1 | 1 | 1464.3 |
| raft/scale/metric/u512/n3 | 1 | 1 | 1404.8 |
| paxos/scale/metric/u512/n3 | 1 | 1 | 992.7 |
| direct/scale/metric/u512/n3 | 1 | 1 | 1398.3 |
| raft/stress/metric/u1024/n3 | 1 | 1 | 1312.1 |
| paxos/stress/metric/u1024/n3 | 1 | 1 | 850.1 |
| direct/stress/metric/u1024/n3 | 1 | 1 | 1322.4 |
| raft/crash-recovery/metric/u128/n3 | 1 | 1 | 1312.9 |
| paxos/crash-recovery/metric/u128/n3 | 1 | 1 | 988.1 |
| direct/crash-recovery/metric/u128/n3 | 1 | 1 | 1338.7 |
| raft/quorum-recovery/metric/u128/n3 | 1 | 1 | 1197.4 |
| paxos/quorum-recovery/metric/u128/n3 | 1 | 1 | 875.1 |
| direct/quorum-recovery/metric/u128/n3 | 1 | 1 | 1334.8 |
| raft/partition/metric/u16/n3 | 1 | 1 | 1059.0 |
| paxos/partition/metric/u16/n3 | 1 | 1 | 838.7 |
| direct/partition/metric/u16/n3 | 1 | 1 | 1383.9 |
| raft/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 1106.5 |
| paxos/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 676.0 |
| direct/delay-loss-duplicate/metric/u16/n3 | 1 | 1 | 1317.8 |
| raft/full-restart/metric/u16/n3 | 1 | 1 | 1006.5 |
| paxos/full-restart/metric/u16/n3 | 1 | 1 | 620.1 |
| direct/full-restart/metric/u16/n3 | 1 | 1 | 1149.8 |
| raft/soak/metric/u8/n3 | 1 | 1 | 146.7 |
| paxos/soak/metric/u8/n3 | 1 | 1 | 140.8 |
| direct/soak/metric/u8/n3 | 1 | 1 | 150.6 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
