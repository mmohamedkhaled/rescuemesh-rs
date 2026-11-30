# Phase 2 campaign: campaign3-tcp-20261129

```
[19:52:26] campaign in results/p2/campaign3-tcp-20261129: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[19:52:26] nodes: 127.0.0.1:7401,127.0.0.1:7402,127.0.0.1:7403 (local, a fresh cluster per run)
[19:52:26] load average: 28.39 17.82 14.30 26/1999 461701; cpus: 32
[19:52:26] git: aa681cb sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 272.7 ± 3.9 | 6.86 ± 0.20 | 22.9 ± 5.0 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 263.0 ± 2.6 | 8.04 ± 0.54 | 61.7 ± 4.9 | 0 ± 0 | 1000 ± 0 | 125.9 ± 3.0 | 2921 ± 78 | 80.1 ± 5.9 | 3.4 ± 0.7 | 3004.4 ± 0.7 | 1.0000 ± 0.0000 | 0.851 ± 0.009 | 16.4 ± 0.9 | 2082 ± 845 | 0 ± 0 | 64 ± 5 | 4056 ± 14 | 57 ± 6 | 0 ± 0 | 3.8 ± 0.8 | 2.66 ± 0.10 |
| phase2-noreport | 5 | 271.6 ± 3.0 | 7.09 ± 0.32 | 20.8 ± 2.0 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 1.2 ± 0.6 | 3006.0 ± 0.0 | 1.0000 ± 0.0000 | 0.950 ± 0.001 | 49.7 ± 1.1 | 4181 ± 367 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 2.1 ± 0.5 | 1.84 ± 0.05 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 264.4 ± 3.0 | 7.02 ± 0.22 | 35.2 ± 5.2 | 0 ± 0 | 35 ± 6 | 32.9 ± 3.0 | 30 ± 21 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.71 ± 0.05 |
| failover-p2 | 5 | 254.6 ± 1.6 | 8.54 ± 0.37 | 63.4 ± 4.4 | 0 ± 0 | 34 ± 3 | 64.6 ± 6.5 | 22 ± 9 | 1000 ± 0 | 127.5 ± 2.6 | 2968 ± 62 | 84.9 ± 7.0 | 3.8 ± 0.6 | 3004.6 ± 0.7 | 1.0000 ± 0.0000 | 0.856 ± 0.005 | 16.9 ± 0.6 | 1925 ± 411 | 0 ± 0 | 59 ± 10 | 4076 ± 15 | 52 ± 9 | 0 ± 0 | 4.0 ± 0.4 | 2.60 ± 0.05 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 272.3 ± 3.5 | 6.91 ± 0.21 | 24.9 ± 5.5 | 0 ± 0 | 100 ± 0 | 12.9 ± 1.7 | 296 ± 35 | 26.4 ± 15.4 | 1.6 ± 0.7 | 3002.5 ± 1.9 | 1.0000 ± 0.0000 | 0.259 ± 0.097 | 4.2 ± 0.4 | 33 ± 21 | 0 ± 0 | 5 ± 2 | 4012 ± 4 | 5 ± 2 | 0 ± 0 | 1.0 ± 0.2 | 1.82 ± 0.03 |
| peers500 | 5 | 270.3 ± 4.0 | 7.18 ± 0.23 | 42.7 ± 5.6 | 0 ± 0 | 500 ± 0 | 63.7 ± 1.9 | 1476 ± 34 | 65.8 ± 2.7 | 2.0 ± 0.0 | 3003.4 ± 0.7 | 1.0000 ± 0.0000 | 0.729 ± 0.019 | 9.8 ± 0.6 | 762 ± 153 | 0 ± 0 | 29 ± 6 | 4048 ± 20 | 26 ± 5 | 0 ± 0 | 3.2 ± 0.5 | 2.16 ± 0.02 |
| peers1000 | 5 | 263.3 ± 4.3 | 7.98 ± 0.26 | 61.2 ± 2.8 | 0 ± 0 | 1000 ± 0 | 128.6 ± 3.0 | 2954 ± 63 | 78.7 ± 3.0 | 3.6 ± 0.7 | 3004.6 ± 1.1 | 1.0000 ± 0.0000 | 0.856 ± 0.010 | 17.0 ± 1.2 | 2143 ± 963 | 0 ± 0 | 58 ± 9 | 4075 ± 13 | 50 ± 7 | 0 ± 0 | 3.7 ± 0.5 | 2.69 ± 0.02 |
| peers2000 | 5 | 226.8 ± 3.0 | 13.92 ± 0.69 | 115.3 ± 6.8 | 0 ± 0 | 2000 ± 0 | 254.8 ± 2.4 | 5886 ± 62 | 167.5 ± 4.3 | 22.2 ± 4.4 | 3050.0 ± 61.0 | 1.0000 ± 0.0000 | 0.843 ± 0.016 | 26.1 ± 1.1 | 953205 ± 94019 | 0 ± 0 | 120 ± 12 | 4136 ± 23 | 106 ± 16 | 0 ± 0 | 5.6 ± 0.9 | 3.96 ± 0.03 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 170.6 ± 15.5 | 163.43 ± 16.20 | 696.4 ± 73.6 | 0 ± 0 | 1000 ± 0 | 291.1 ± 4.6 | 7015 ± 71 | 1075.3 ± 85.5 | 1.6 ± 0.7 | 5.0 ± 0.0 | 0.4795 ± 0.0540 | 0.000 ± 0.000 | 687.6 ± 35.4 | 3165914 ± 95958 | 5 ± 13 | 785 ± 33 | 4942 ± 105 | 670 ± 32 | 0 ± 0 | 4.5 ± 0.3 | 5.08 ± 0.13 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 272.75 ± 3.90 → 263.01 ± 2.60: not worse |
| normal operation | p50 ms | 6.86 ± 0.20 → 8.04 ± 0.54: WORSE |
| normal operation | p99 ms | 22.93 ± 5.03 → 61.72 ± 4.85: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 272.75 ± 3.90 → 271.58 ± 2.96: not worse |
| peers without reports | p50 ms | 6.86 ± 0.20 → 7.09 ± 0.32: not worse |
| peers without reports | p99 ms | 22.93 ± 5.03 → 20.85 ± 2.03: not worse |
| worker silenced 5 s | throughput | 264.44 ± 2.97 → 254.55 ± 1.64: not worse |
| worker silenced 5 s | p99 ms | 35.16 ± 5.19 → 63.42 ± 4.40: WORSE |
| worker silenced 5 s | longest gap ms | 34.58 ± 5.95 → 33.50 ± 2.68: not worse |
| worker silenced 5 s | p99 during fault ms | 32.93 ± 2.99 → 64.65 ± 6.46: WORSE |
| worker silenced 5 s | recovery ms | 29.80 ± 20.78 → 22.40 ± 8.98: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 5 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 251 of 510
- finding: delivered to 34 of 72
- finding: delivered to 207 of 463
- finding: delivered to 32 of 73
- finding: delivered to 271 of 495
