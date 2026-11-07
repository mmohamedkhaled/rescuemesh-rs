# Independent 12-hour campaign analysis

Controller status: **aborted**. Independently analysed 43 executions; 0 executions could not be analysed.

This is a 12-hour wall-clock workload window, including setup, fault control, collection and cooling. It is not 12 hours of continuous load on every engine. One-hour soaks are separate uninterrupted trials. Each repetition uses a fresh cluster. Storage replay and independent analysis follow the workload window.

Latencies are pooled from raw requests inside each trial, then condition means and two-sided 95% t intervals are calculated over repetitions. Three client streams are not three repetitions. A missing interval means insufficient repetitions. Late replies, failed requests and unmet plans are separate. No condition with an audit finding enters the charts.

| Engine / scenario / policy | Users × clients | Servers | Reps | Throughput mean | p99 mean ms | Findings |
|---|---:|---:|---:|---:|---:|---:|
| raft / forced-snapshot / metric | 16 × 3 | 3 | 1 | 1227.8 | 89.7 | 0 |
| paxos / forced-snapshot / metric | 16 × 3 | 3 | 1 | 902.8 | 529.4 | 0 |
| direct / forced-snapshot / metric | 16 × 3 | 3 | 1 | 1436.3 | 110.6 | 0 |
| direct / membership-scale / metric | 1024 × 1 | 3 | 1 | 1433.5 | 2828.6 | 0 |
| raft / scale / random | 512 × 3 | 3 | 1 | 1400.5 | 4539.7 | 0 |
| direct / one-way / metric | 16 × 3 | 3 | 1 | 1427.7 | 110.6 | 0 |
| paxos / full-restart / metric | 16 × 3 | 3 | 1 | 826.9 | 529.0 | 0 |
| direct / scale / metric | 4 × 3 | 3 | 1 | 1405.2 | 61.4 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 5 | 1 | 1891.3 | 1804.1 | 0 |
| raft / scale / random | 128 × 3 | 3 | 1 | 1399.2 | 1213.2 | 0 |
| direct / cpu / metric | 16 × 3 | 3 | 1 | 1443.1 | 110.6 | 0 |
| raft / cpu / metric | 16 × 3 | 3 | 1 | 1412.7 | 76.4 | 0 |
| paxos / asymmetric / metric | 16 × 3 | 3 | 1 | 849.0 | 526.5 | 0 |
| raft / scale / static | 512 × 3 | 3 | 1 | 479.5 | 3063.7 | 0 |
| direct / rolling-restart / metric | 16 × 3 | 3 | 1 | 1431.7 | 110.5 | 0 |
| paxos / delay-loss-duplicate / metric | 16 × 3 | 3 | 1 | 841.2 | 536.1 | 0 |
| paxos / scale / random | 128 × 3 | 3 | 1 | 1003.0 | 1772.6 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 5 | 1 | 1340.3 | 3373.6 | 0 |
| raft / scale / static | 4 × 3 | 3 | 1 | 505.0 | 31.6 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 4 | 1 | 1168.7 | 5210.3 | 0 |
| raft / partition / metric | 16 × 3 | 3 | 1 | 1324.0 | 81.0 | 0 |
| paxos / rolling-restart / metric | 16 × 3 | 3 | 1 | 871.8 | 532.7 | 0 |
| direct / scale / random | 128 × 3 | 3 | 1 | 1419.6 | 837.6 | 0 |
| paxos / scale / metric | 512 × 3 | 3 | 1 | 1044.1 | 6193.3 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 4 | 1 | 1691.2 | 2112.5 | 0 |
| raft / rolling-restart / metric | 16 × 3 | 3 | 1 | 1382.2 | 78.8 | 0 |
| paxos / scale / metric | 4 × 3 | 3 | 1 | 343.0 | 213.6 | 0 |
| raft / crash-recovery / metric | 128 × 3 | 3 | 1 | 1309.9 | 954.7 | 0 |
| raft / full-restart / metric | 16 × 3 | 3 | 1 | 1304.9 | 78.6 | 0 |
| paxos / one-way / metric | 16 × 3 | 3 | 1 | 863.0 | 540.5 | 0 |
| raft / scale / metric | 128 × 3 | 3 | 1 | 1416.2 | 890.4 | 0 |
| raft / one-way / metric | 16 × 3 | 3 | 1 | 1370.0 | 78.6 | 0 |
| direct / chaos / metric | 16 × 3 | 3 | 1 | 1444.3 | 106.8 | 0 |
| direct / membership-scale / metric | 1024 × 1 | 4 | 1 | 1772.5 | 2218.6 | 0 |
| raft / quorum-recovery / metric | 128 × 3 | 3 | 1 | 1200.8 | 953.7 | 0 |
| direct / asymmetric / metric | 16 × 3 | 3 | 1 | 1423.0 | 110.4 | 0 |
| paxos / scale / random | 512 × 3 | 3 | 1 | 1020.4 | 6318.2 | 0 |
| paxos / quorum-recovery / metric | 128 × 3 | 3 | 1 | 910.9 | 2552.6 | 0 |
| paxos / scale / metric | 128 × 3 | 3 | 1 | 1030.2 | 3319.3 | 0 |
| paxos / cpu / metric | 16 × 3 | 3 | 1 | 916.4 | 575.6 | 0 |
| paxos / crash-recovery / metric | 128 × 3 | 3 | 1 | 956.9 | 2271.4 | 0 |
| paxos / scale / static | 512 × 3 | 3 | 1 | 488.0 | 3012.4 | 0 |
| paxos / stress / metric | 1024 × 3 | 3 | 1 | 498.3 | 25741.0 | 1 |

## Recovery criteria

Service recovery requires three consecutive complete one-second bins at ≥90% of pre-fault throughput. Latency recovery additionally requires p95 ≤2× baseline in three nonempty bins. Values below are confirmation delays after actual restore; null means not demonstrated in the finite trial. Raw fault commands, readiness bounds and both qualifying-window start and confirmation end remain in each analysis JSON. Host clock offset is sampled, not continuously bounded.

- 0028-raft-crash-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.7671501464843757}; service + latency {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.7671501464843757}.
- 0035-raft-quorum-recovery-metric-r1: service {"window_start_s": 9, "confirmed_at_s": 12, "after_restore_s": 3.2636828613281246}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.263682861328125}.
- 0038-paxos-quorum-recovery-metric-r1: service {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.258742431640625}; service + latency {"window_start_s": 10, "confirmed_at_s": 13, "after_restore_s": 4.258742431640625}.
- 0041-paxos-crash-recovery-metric-r1: service {"window_start_s": 19, "confirmed_at_s": 22, "after_restore_s": 13.80378076171875}; service + latency {"window_start_s": 19, "confirmed_at_s": 22, "after_restore_s": 13.80378076171875}.

## Scope and findings

{
  "unanalysed": [],
  "findings": [
    {
      "trial": "0043-paxos-stress-metric-r1",
      "problems": [
        "Native trial runner did not pass: failed"
      ]
    }
  ]
}

Static 3/4/5-server placement adds physical compute; it is not dynamic membership. SIGKILL is not power loss. User-space peer proxies do not model all WAN behavior. Direct owner claims remain volatile across owner restart. Native timelines only expose the first three servers in 4/5-member runs, so aggregate process-resource comparisons for those cases are explicitly unavailable. Final retained-storage replay is reported separately in ../storage-audit.json.
