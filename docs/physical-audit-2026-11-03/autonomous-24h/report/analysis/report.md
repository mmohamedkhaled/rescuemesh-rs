# Independent 24-hour campaign analysis

Controller status: **aborted**. Independently analysed 29 executions; 1 executions could not be analysed.

This is a 24-hour wall-clock campaign window, including setup, fault control, collection and cooling. It is not 24 hours of continuous load on every engine. One-hour soaks are separate uninterrupted trials. Each repetition uses a fresh cluster.

Latencies are pooled from raw requests inside each trial, then condition means and two-sided 95% t intervals are calculated over repetitions. Three client streams are not three repetitions. A missing interval means insufficient repetitions. Late replies, failed requests and unmet plans are separate. No condition with an audit finding enters the charts.

| Engine / scenario / policy | Users × clients | Servers | Reps | Throughput mean | p99 mean ms | Findings |
|---|---:|---:|---:|---:|---:|---:|
| direct / membership-scale / metric | 1024 × 1 | 3 | 1 | 1501.0 | 2488.5 | 0 |
| raft / scale / random | 512 × 3 | 3 | 1 | 1462.3 | 3254.5 | 0 |
| direct / one-way / metric | 16 × 3 | 3 | 1 | 1434.8 | 110.4 | 0 |
| paxos / full-restart / metric | 16 × 3 | 3 | 1 | 832.7 | 525.0 | 0 |
| direct / scale / metric | 4 × 3 | 3 | 1 | 1396.1 | 61.1 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 5 | 1 | 1917.1 | 1803.8 | 0 |
| raft / scale / random | 128 × 3 | 3 | 1 | 1386.1 | 1421.0 | 0 |
| direct / cpu / metric | 16 × 3 | 3 | 1 | 1431.9 | 110.5 | 0 |
| raft / cpu / metric | 16 × 3 | 3 | 1 | 1409.5 | 75.9 | 0 |
| paxos / asymmetric / metric | 16 × 3 | 3 | 1 | 835.0 | 542.3 | 0 |
| raft / scale / static | 512 × 3 | 3 | 1 | 478.8 | 3065.4 | 0 |
| direct / rolling-restart / metric | 16 × 3 | 3 | 1 | 1429.3 | 109.7 | 0 |
| paxos / delay-loss-duplicate / metric | 16 × 3 | 3 | 1 | 840.0 | 530.9 | 0 |
| paxos / scale / random | 128 × 3 | 3 | 1 | 1001.5 | 1758.3 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 5 | 1 | 1429.2 | 3289.4 | 0 |
| raft / scale / static | 4 × 3 | 3 | 1 | 506.6 | 28.8 | 0 |
| paxos / membership-scale / metric | 1024 × 1 | 4 | 1 | 1153.2 | 4644.4 | 0 |
| raft / partition / metric | 16 × 3 | 3 | 1 | 1259.0 | 82.8 | 0 |
| paxos / rolling-restart / metric | 16 × 3 | 3 | 1 | 867.9 | 564.5 | 0 |
| direct / scale / random | 128 × 3 | 3 | 1 | 1415.7 | 885.2 | 0 |
| paxos / scale / metric | 512 × 3 | 3 | 1 | 1007.4 | 7287.8 | 0 |
| raft / membership-scale / metric | 1024 × 1 | 4 | 1 | 1689.5 | 2094.0 | 0 |
| raft / rolling-restart / metric | 16 × 3 | 3 | 1 | 1379.8 | 79.4 | 0 |
| direct / forced-snapshot / metric | 16 × 3 | 3 | 1 | 1413.8 | 110.5 | 0 |
| paxos / scale / metric | 4 × 3 | 3 | 1 | 340.3 | 226.0 | 0 |
| raft / crash-recovery / metric | 128 × 3 | 3 | 1 | 1283.5 | 978.4 | 0 |
| raft / full-restart / metric | 16 × 3 | 3 | 1 | 1267.9 | 78.2 | 0 |
| paxos / one-way / metric | 16 × 3 | 3 | 1 | 859.0 | 543.3 | 0 |
| raft / scale / metric | 128 × 3 | 3 | 1 | 1383.5 | 921.3 | 0 |

## Recovery criteria

Service recovery requires three consecutive complete one-second bins at ≥90% of pre-fault throughput. Latency recovery additionally requires p95 ≤2× baseline in three nonempty bins. Values below are confirmation delays after actual restore; null means not demonstrated in the finite trial. Raw fault commands, readiness bounds and both qualifying-window start and confirmation end remain in each analysis JSON. Host clock offset is sampled, not continuously bounded.

- 0026-raft-crash-recovery-metric-r1: service {"window_start_s": 12, "confirmed_at_s": 15, "after_restore_s": 6.703625976562501}; service + latency {"window_start_s": 12, "confirmed_at_s": 15, "after_restore_s": 6.703625976562501}.

## Scope and findings

{
  "unanalysed": [
    {
      "trial": "0030-raft-forced-snapshot-metric-r1",
      "error": "FileNotFoundError(2, 'No such file or directory')"
    }
  ],
  "findings": []
}

Static 3/4/5-server placement adds physical compute; it is not dynamic membership. SIGKILL is not power loss. User-space peer proxies do not model all WAN behavior. Direct owner claims remain volatile across owner restart. Native timelines only expose the first three servers in 4/5-member runs, so aggregate process-resource comparisons for those cases are explicitly unavailable. Final retained-storage replay is reported separately in ../storage-audit.json.
