# Independent 8-hour campaign analysis

Controller status: **completed**. Independently analysed 163 executions; 0 executions could not be analysed.

This is a 8-hour wall-clock workload window, including setup, fault control, collection and cooling. It is not 8 hours of continuous load on every engine. One-hour soaks are separate uninterrupted trials. Each repetition uses a fresh cluster. Storage replay and independent analysis follow the workload window.

Latencies are pooled from raw requests inside each trial, then condition means and two-sided 95% t intervals are calculated over repetitions. Three client streams are not three repetitions. A missing interval means insufficient repetitions. Late replies, failed requests and unmet plans are separate. No condition with an audit finding enters the charts.

| Engine / scenario / policy | Users × clients | Servers | Reps | Throughput mean | p99 mean ms | Findings |
|---|---:|---:|---:|---:|---:|---:|
| raft / forced-snapshot / metric | 16 × 3 | 3 | 3 | 1198.5 | 95.1 | 0 |
| paxos / forced-snapshot / metric | 16 × 3 | 3 | 3 | 890.7 | 552.7 | 0 |
| direct / forced-snapshot / metric | 16 × 3 | 3 | 3 | 1420.4 | 111.0 | 0 |
| direct / membership-scale / metric | 1024 × 1 | 3 | 2 | 1435.1 | 2389.2 | 0 |
| raft / scale / random | 512 × 3 | 3 | 2 | 1382.2 | 4357.2 | 0 |
| direct / one-way / metric | 16 × 3 | 3 | 2 | 1424.4 | 111.1 | 0 |
| paxos / full-restart / metric | 16 × 3 | 3 | 2 | 828.5 | 534.0 | 0 |
| direct / scale / metric | 4 × 3 | 3 | 2 | 1394.4 | 61.4 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 5 | 2 | 1901.0 | 1774.3 | 0 |
| raft / scale / random | 128 × 3 | 3 | 2 | 1395.2 | 1395.4 | 0 |
| direct / cpu / metric | 16 × 3 | 3 | 2 | 1459.8 | 109.8 | 0 |
| raft / cpu / metric | 16 × 3 | 3 | 2 | 1415.9 | 76.2 | 0 |
| paxos / asymmetric / metric | 16 × 3 | 3 | 2 | 834.5 | 563.0 | 0 |
| raft / scale / static | 512 × 3 | 3 | 2 | 483.9 | 3046.3 | 0 |
| direct / rolling-restart / metric | 16 × 3 | 3 | 2 | 1422.3 | 110.3 | 0 |
| paxos / delay-loss-duplicate / metric | 16 × 3 | 3 | 2 | 843.8 | 531.2 | 0 |
| paxos / scale / random | 128 × 3 | 3 | 2 | 1002.7 | 1777.7 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 5 | 2 | 1357.7 | 3353.8 | 0 |
| raft / scale / static | 4 × 3 | 3 | 2 | 504.8 | 30.9 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 4 | 2 | 1163.8 | 5591.4 | 0 |
| raft / partition / metric | 16 × 3 | 3 | 2 | 1149.8 | 82.3 | 0 |
| paxos / rolling-restart / metric | 16 × 3 | 3 | 2 | 866.4 | 537.9 | 0 |
| direct / scale / random | 128 × 3 | 3 | 2 | 1422.8 | 1243.9 | 0 |
| paxos / scale / metric | 512 × 3 | 3 | 2 | 796.0 | 7985.8 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 4 | 2 | 1703.5 | 2067.1 | 0 |
| raft / rolling-restart / metric | 16 × 3 | 3 | 2 | 1387.2 | 78.9 | 0 |
| paxos / scale / metric | 4 × 3 | 3 | 2 | 339.0 | 222.7 | 0 |
| raft / soak / metric | 8 × 3 | 3 | 2 | 145.0 | 143.0 | 0 |
| raft / crash-recovery / metric | 128 × 3 | 3 | 2 | 1291.6 | 950.5 | 0 |
| raft / full-restart / metric | 16 × 3 | 3 | 2 | 1309.3 | 77.0 | 0 |
| paxos / one-way / metric | 16 × 3 | 3 | 2 | 867.6 | 534.7 | 0 |
| raft / scale / metric | 128 × 3 | 3 | 2 | 1398.3 | 904.9 | 0 |
| raft / one-way / metric | 16 × 3 | 3 | 2 | 1366.9 | 78.6 | 0 |
| direct / chaos / metric | 16 × 3 | 3 | 2 | 1441.7 | 107.0 | 0 |
| direct / membership-scale / metric | 1024 × 1 | 4 | 2 | 1775.2 | 2251.4 | 0 |
| raft / quorum-recovery / metric | 128 × 3 | 3 | 2 | 1205.5 | 947.7 | 0 |
| direct / asymmetric / metric | 16 × 3 | 3 | 2 | 1399.7 | 111.9 | 0 |
| paxos / scale / random | 512 × 3 | 3 | 3 | 1022.7 | 6039.8 | 0 |
| paxos / quorum-recovery / metric | 128 × 3 | 3 | 2 | 896.2 | 2733.7 | 0 |
| paxos / scale / metric | 128 × 3 | 3 | 2 | 1057.7 | 2935.4 | 0 |
| paxos / cpu / metric | 16 × 3 | 3 | 2 | 905.1 | 544.0 | 0 |
| paxos / crash-recovery / metric | 128 × 3 | 3 | 2 | 964.9 | 2182.9 | 0 |
| paxos / scale / static | 512 × 3 | 3 | 2 | 488.7 | 3019.2 | 0 |
| paxos / stress / metric | 1024 × 3 | 3 | 2 | 538.4 | 24964.5 | 0 |
| direct / delay-loss-duplicate / metric | 16 × 3 | 3 | 2 | 1414.8 | 110.8 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 3 | 2 | 1040.0 | 5294.6 | 0 |
| paxos / chaos / metric | 16 × 3 | 3 | 2 | 139.4 | 916.8 | 0 |
| direct / crash-recovery / metric | 128 × 3 | 3 | 2 | 1311.0 | 1151.1 | 0 |
| raft / asymmetric / metric | 16 × 3 | 3 | 2 | 1311.1 | 77.7 | 0 |
| direct / scale / random | 512 × 3 | 3 | 2 | 1398.4 | 3884.7 | 0 |
| raft / imbalance / metric | 16 × 3 | 3 | 2 | 1374.4 | 77.0 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 3 | 2 | 1391.9 | 2580.6 | 0 |
| paxos / soak / metric | 8 × 3 | 3 | 1 | 139.7 | 150.9 | 0 |
| raft / scale / static | 128 × 3 | 3 | 2 | 500.8 | 775.7 | 0 |
| direct / scale / static | 512 × 3 | 3 | 2 | 467.0 | 4073.9 | 0 |
| direct / scale / static | 4 × 3 | 3 | 3 | 492.2 | 49.9 | 0 |
| direct / imbalance / metric | 16 × 3 | 3 | 2 | 1417.8 | 111.2 | 0 |
| direct / scale / static | 128 × 3 | 3 | 2 | 483.2 | 1524.4 | 0 |
| raft / delay-loss-duplicate / metric | 16 × 3 | 3 | 2 | 1325.2 | 77.7 | 0 |
| paxos / scale / static | 128 × 3 | 3 | 2 | 504.0 | 769.4 | 0 |
| paxos / partition / metric | 16 × 3 | 3 | 2 | 869.3 | 532.2 | 0 |
| direct / stress / metric | 1024 × 3 | 3 | 3 | 1343.3 | 8279.8 | 0 |
| raft / chaos / metric | 16 × 3 | 3 | 3 | 617.2 | 394.0 | 0 |
| direct / quorum-recovery / metric | 128 × 3 | 3 | 2 | 1310.4 | 1176.0 | 0 |
| raft / scale / random | 4 × 3 | 3 | 2 | 958.9 | 23.4 | 0 |
| direct / scale / metric | 512 × 3 | 3 | 2 | 1366.2 | 4141.8 | 0 |
| direct / partition / metric | 16 × 3 | 3 | 2 | 1417.0 | 110.3 | 0 |
| raft / stress / metric | 1024 × 3 | 3 | 2 | 1309.7 | 8738.3 | 0 |
| direct / membership-scale / metric | 1024 × 1 | 5 | 2 | 1996.9 | 1906.3 | 0 |
| raft / scale / metric | 4 × 3 | 3 | 2 | 849.1 | 35.0 | 0 |
| direct / scale / random | 4 × 3 | 3 | 2 | 1279.2 | 59.6 | 0 |
| paxos / scale / static | 4 × 3 | 3 | 3 | 511.7 | 28.8 | 0 |
| raft / scale / metric | 512 × 3 | 3 | 3 | 1386.3 | 4115.3 | 0 |
| direct / full-restart / metric | 16 × 3 | 3 | 2 | 1386.5 | 110.2 | 0 |
| direct / scale / metric | 128 × 3 | 3 | 2 | 1425.8 | 1082.1 | 0 |
| paxos / imbalance / metric | 16 × 3 | 3 | 2 | 885.0 | 532.5 | 0 |
| paxos / scale / random | 4 × 3 | 3 | 2 | 373.0 | 111.3 | 0 |
| direct / soak / metric | 8 × 3 | 3 | 1 | 150.1 | 154.9 | 0 |

## Recovery criteria

Service recovery requires three consecutive complete one-second bins at ≥90% of pre-fault throughput. Latency recovery additionally requires p95 ≤2× baseline in three nonempty bins. Values below are confirmation delays after actual restore; null means not demonstrated in the finite trial. Raw fault commands, readiness bounds and both qualifying-window start and confirmation end remain in each analysis JSON. Host clock offset is sampled, not continuously bounded.

- 0028-raft-soak-metric-r1: 3600-second steady run {"window_s": 60, "first_window_throughput": 146.85, "last_window_throughput": 144.73333333333332, "change_percent": -1.4413800930654919}; RSS fit 14.401781178416453 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0029-raft-crash-recovery-metric-r1: service {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.772282958984375}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.772282958984375}.
- 0036-raft-quorum-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.28988232421875}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.28988232421875}.
- 0039-paxos-quorum-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2588583984375}; service + latency {"window_start_s": 13, "confirmed_at_s": 16, "after_restore_s": 7.2588583984375}.
- 0042-paxos-crash-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.75917236328125}; service + latency {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.75917236328125}.
- 0048-direct-crash-recovery-metric-r1: service {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.76587841796875}; service + latency {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.76587841796875}.
- 0053-paxos-soak-metric-r1: 3600-second steady run {"window_s": 60, "first_window_throughput": 139.78333333333333, "last_window_throughput": 137.98333333333332, "change_percent": -1.2877071658519257}; RSS fit 13.814186759847514 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0064-direct-quorum-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2410747070312507}; service + latency {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2410747070312507}.
- 0078-direct-soak-metric-r1: 3600-second steady run {"window_s": 60, "first_window_throughput": 151.56666666666666, "last_window_throughput": 147.63333333333333, "change_percent": -2.595117659995605}; RSS fit 26.343778934341106 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0092-direct-crash-recovery-metric-r2: service {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.767842041015625}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.767842041015625}.
- 0106-raft-soak-metric-r2: 3600-second steady run {"window_s": 60, "first_window_throughput": 144.6, "last_window_throughput": 142.43333333333334, "change_percent": -1.498386353158132}; RSS fit 14.113472876734814 MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.
- 0119-paxos-crash-recovery-metric-r2: service {"window_start_s": 25, "confirmed_at_s": 28, "after_restore_s": 19.720140869140625}; service + latency {"window_start_s": 25, "confirmed_at_s": 28, "after_restore_s": 19.720140869140625}.
- 0128-raft-crash-recovery-metric-r2: service {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.76407470703125}; service + latency {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.76407470703125}.
- 0130-raft-quorum-recovery-metric-r2: service {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.271042724609375}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.271042724609375}.
- 0140-direct-quorum-recovery-metric-r2: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2316201171875}; service + latency {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2316201171875}.
- 0141-paxos-quorum-recovery-metric-r2: service {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.25411669921875}; service + latency {"window_start_s": 11, "confirmed_at_s": 14, "after_restore_s": 5.25411669921875}.

## Scope and findings

{
  "unanalysed": [],
  "findings": []
}

Static 3/4/5-server placement adds physical compute; it is not dynamic membership. SIGKILL is not power loss. User-space peer proxies do not model all WAN behavior. Direct owner claims remain volatile across owner restart. Native timelines only expose the first three servers in 4/5-member runs, so aggregate process-resource comparisons for those cases are explicitly unavailable. Final retained-storage replay is reported separately in ../storage-audit.json.
