# Independent Focused physical campaign analysis

Controller status: **completed**. Independently analysed 30 executions; 0 executions could not be analysed.

Finite critical-path matrix with a 30-minute workload deadline; storage replay and independent analysis run after load stops. The 90-second steady runs do not establish long-term endurance. Each trial uses a fresh cluster.

Latencies are pooled from raw requests inside each trial, then condition means and two-sided 95% t intervals are calculated over repetitions. Three client streams are not three repetitions. A missing interval means insufficient repetitions. Late replies, failed requests and unmet plans are separate. No condition with an audit finding enters the charts.

| Engine / scenario / policy | Users × clients | Servers | Reps | Throughput mean | p99 mean ms | Findings |
|---|---:|---:|---:|---:|---:|---:|
| raft / forced-snapshot / metric | 16 × 3 | 3 | 1 | 1376.7 | 80.1 | 0 |
| paxos / forced-snapshot / metric | 16 × 3 | 3 | 1 | 827.7 | 598.2 | 0 |
| direct / forced-snapshot / metric | 16 × 3 | 3 | 1 | 1376.6 | 109.3 | 0 |
| raft / scale / metric | 4 × 3 | 3 | 1 | 865.4 | 34.6 | 0 |
| paxos / scale / metric | 4 × 3 | 3 | 1 | 329.5 | 228.3 | 0 |
| direct / scale / metric | 4 × 3 | 3 | 1 | 1464.3 | 62.1 | 0 |
| raft / scale / metric | 512 × 3 | 3 | 1 | 1404.8 | 3882.7 | 0 |
| paxos / scale / metric | 512 × 3 | 3 | 1 | 992.7 | 6069.3 | 0 |
| direct / scale / metric | 512 × 3 | 3 | 1 | 1398.3 | 4657.9 | 0 |
| raft / stress / metric | 1024 × 3 | 3 | 1 | 1312.1 | 8221.8 | 0 |
| paxos / stress / metric | 1024 × 3 | 3 | 1 | 850.1 | 13218.6 | 0 |
| direct / stress / metric | 1024 × 3 | 3 | 1 | 1322.4 | 7072.3 | 0 |
| raft / crash-recovery / metric | 128 × 3 | 3 | 1 | 1312.9 | 1064.4 | 0 |
| paxos / crash-recovery / metric | 128 × 3 | 3 | 1 | 988.1 | 2306.6 | 0 |
| direct / crash-recovery / metric | 128 × 3 | 3 | 1 | 1338.7 | 1154.7 | 0 |
| raft / quorum-recovery / metric | 128 × 3 | 3 | 1 | 1197.4 | 1176.8 | 0 |
| paxos / quorum-recovery / metric | 128 × 3 | 3 | 1 | 875.1 | 6052.9 | 0 |
| direct / quorum-recovery / metric | 128 × 3 | 3 | 1 | 1334.8 | 1184.9 | 0 |
| raft / partition / metric | 16 × 3 | 3 | 1 | 1059.0 | 156.0 | 0 |
| paxos / partition / metric | 16 × 3 | 3 | 1 | 838.7 | 528.2 | 0 |
| direct / partition / metric | 16 × 3 | 3 | 1 | 1383.9 | 109.0 | 0 |
| raft / delay-loss-duplicate / metric | 16 × 3 | 3 | 1 | 1106.5 | 76.9 | 0 |
| paxos / delay-loss-duplicate / metric | 16 × 3 | 3 | 1 | 676.0 | 546.0 | 0 |
| direct / delay-loss-duplicate / metric | 16 × 3 | 3 | 1 | 1317.8 | 110.1 | 0 |
| raft / full-restart / metric | 16 × 3 | 3 | 1 | 1006.5 | 74.2 | 0 |
| paxos / full-restart / metric | 16 × 3 | 3 | 1 | 620.1 | 607.7 | 0 |
| direct / full-restart / metric | 16 × 3 | 3 | 1 | 1149.8 | 109.0 | 0 |
| raft / soak / metric | 8 × 3 | 3 | 1 | 146.7 | 131.5 | 0 |
| paxos / soak / metric | 8 × 3 | 3 | 1 | 140.8 | 134.2 | 0 |
| direct / soak / metric | 8 × 3 | 3 | 1 | 150.6 | 152.3 | 0 |

## Recovery criteria

Service recovery requires three consecutive complete one-second bins at ≥90% of pre-fault throughput. Latency recovery additionally requires p95 ≤2× baseline in three nonempty bins. Values below are confirmation delays after actual restore; null means not demonstrated in the finite trial. Raw fault commands, readiness bounds and both qualifying-window start and confirmation end remain in each analysis JSON. Host clock offset is sampled, not continuously bounded.

- 0013-raft-crash-recovery-metric-r1: service {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.76898974609375}; service + latency {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.76898974609375}.
- 0014-paxos-crash-recovery-metric-r1: service {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.7946840820312504}; service + latency {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.7946840820312504}.
- 0015-direct-crash-recovery-metric-r1: service {"window_start_s": 8, "confirmed_at_s": 11, "after_restore_s": 5.7931650390625}; service + latency {"window_start_s": 8, "confirmed_at_s": 11, "after_restore_s": 5.7931650390625}.
- 0016-raft-quorum-recovery-metric-r1: service {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.27924951171875}; service + latency {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.27924951171875}.
- 0017-paxos-quorum-recovery-metric-r1: service {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.239249755859375}; service + latency {"window_start_s": 7, "confirmed_at_s": 10, "after_restore_s": 4.239249755859375}.
- 0018-direct-quorum-recovery-metric-r1: service {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.22944775390625}; service + latency {"window_start_s": 6, "confirmed_at_s": 9, "after_restore_s": 3.22944775390625}.
- 0028-raft-soak-metric-r1: 90-second steady run {"window_s": 44, "first_window_throughput": 147.27272727272728, "last_window_throughput": 146.22727272727272, "change_percent": -0.7098765432098864}; RSS fit 18.324468935017162 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0029-paxos-soak-metric-r1: 90-second steady run {"window_s": 44, "first_window_throughput": 141.52272727272728, "last_window_throughput": 140.1590909090909, "change_percent": -0.9635458487233128}; RSS fit 23.063564510809652 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0030-direct-soak-metric-r1: 90-second steady run {"window_s": 44, "first_window_throughput": 151.52272727272728, "last_window_throughput": 149.61363636363637, "change_percent": -1.2599370031498358}; RSS fit 33.731443022693064 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.

## Scope and findings

{
  "unanalysed": [],
  "findings": []
}

Static 3/4/5-server placement adds physical compute; it is not dynamic membership. SIGKILL is not power loss. User-space peer proxies do not model all WAN behavior. Direct owner claims remain volatile across owner restart. Native timelines only expose the first three servers in 4/5-member runs, so aggregate process-resource comparisons for those cases are explicitly unavailable. Final retained-storage replay is reported separately in ../storage-audit.json.
