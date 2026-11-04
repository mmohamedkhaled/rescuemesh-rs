# Autonomous 8-hour physical campaign

Status: **running**. 4 executions, 4 passed, 0 findings.

Native measured completions: 248,484; failed requests: 0; late replies: 1,162; unmet plans: 14.

Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.

| Condition | Executions | Passed | Throughput per execution (req/s) |
|---|---:|---:|---|
| raft/forced-snapshot/metric/u16/n3 | 1 | 1 | 1218.5 |
| paxos/forced-snapshot/metric/u16/n3 | 1 | 1 | 892.3 |
| direct/forced-snapshot/metric/u16/n3 | 1 | 1 | 1432.2 |
| direct/membership-scale/metric/u1024/n3 | 1 | 1 | 1435.6 |

Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.

Raw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.
