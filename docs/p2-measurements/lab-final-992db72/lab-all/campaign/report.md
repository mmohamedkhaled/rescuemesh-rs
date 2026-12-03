# Phase 2 campaign: campaign

```
[21:39:48] campaign in results/lab/lab-992db72/campaign: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[21:39:48] nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001 (an existing cluster)
[21:39:48] load average: 0.02 0.31 1.01 2/1153 2525816; cpus: 24
[21:39:48] git:  sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 287.9 ± 5.0 | 4.53 ± 0.02 | 9.6 ± 3.6 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 285.0 ± 4.6 | 4.58 ± 0.01 | 45.3 ± 3.1 | 0 ± 0 | 1000 ± 0 | 128.2 ± 2.8 | 2963 ± 58 | 77.7 ± 14.2 | 2.4 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.078 ± 0.004 | 4.5 ± 0.0 | 278 ± 27 | 0 ± 0 | 62 ± 9 | 4061 ± 13 | 55 ± 7 | 0 ± 0 | 3.1 ± 1.0 | 1.92 ± 0.02 |
| phase2-noreport | 5 | 287.9 ± 5.1 | 4.57 ± 0.02 | 8.1 ± 0.8 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 2.8 ± 1.0 | 1.40 ± 0.03 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 286.6 ± 5.1 | 4.50 ± 0.03 | 24.9 ± 0.1 | 0 ± 0 | 27 ± 3 | 25.6 ± 0.3 | 29 ± 14 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.28 ± 0.02 |
| failover-p2 | 5 | 284.1 ± 4.5 | 4.57 ± 0.03 | 39.5 ± 8.2 | 0 ± 0 | 29 ± 5 | 39.6 ± 9.1 | 29 ± 9 | 1000 ± 0 | 126.0 ± 1.6 | 2921 ± 39 | 75.9 ± 11.2 | 2.6 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.074 ± 0.004 | 4.5 ± 0.0 | 259 ± 32 | 0 ± 0 | 57 ± 3 | 4038 ± 31 | 50 ± 3 | 0 ± 0 | 2.8 ± 1.0 | 1.88 ± 0.03 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 288.2 ± 5.4 | 4.52 ± 0.02 | 7.6 ± 0.4 | 0 ± 0 | 100 ± 0 | 12.9 ± 0.3 | 298 ± 10 | 23.6 ± 15.2 | 2.0 ± 0.0 | 3003.2 ± 1.0 | 1.0000 ± 0.0000 | 0.061 ± 0.016 | 4.4 ± 0.1 | 2 ± 2 | 0 ± 0 | 4 ± 4 | 4006 ± 0 | 3 ± 3 | 0 ± 0 | 2.6 ± 1.1 | 1.36 ± 0.02 |
| peers500 | 5 | 287.5 ± 4.7 | 4.54 ± 0.03 | 14.9 ± 9.0 | 0 ± 0 | 500 ± 0 | 64.0 ± 2.5 | 1479 ± 50 | 71.5 ± 21.9 | 3.0 ± 0.0 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.074 ± 0.005 | 4.5 ± 0.0 | 89 ± 10 | 0 ± 0 | 35 ± 8 | 4007 ± 1 | 30 ± 6 | 0 ± 0 | 2.2 ± 1.2 | 1.59 ± 0.03 |
| peers1000 | 5 | 285.0 ± 4.9 | 4.58 ± 0.01 | 44.0 ± 5.5 | 0 ± 0 | 1000 ± 0 | 128.8 ± 5.0 | 2970 ± 89 | 72.2 ± 9.1 | 2.0 ± 0.0 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.080 ± 0.004 | 4.5 ± 0.0 | 248 ± 56 | 0 ± 0 | 60 ± 4 | 4039 ± 12 | 50 ± 6 | 0 ± 0 | 2.8 ± 1.1 | 1.91 ± 0.03 |
| peers2000 | 5 | 276.8 ± 4.4 | 4.70 ± 0.01 | 63.2 ± 1.9 | 0 ± 0 | 2000 ± 0 | 255.0 ± 6.8 | 5892 ± 136 | 104.5 ± 8.3 | 3.0 ± 0.0 | 3010.6 ± 0.7 | 1.0000 ± 0.0000 | 0.074 ± 0.003 | 4.5 ± 0.0 | 960 ± 128 | 0 ± 0 | 114 ± 7 | 4065 ± 7 | 102 ± 8 | 0 ± 0 | 4.5 ± 0.8 | 2.63 ± 0.04 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 768.2 ± 35.4 | 22.37 ± 0.19 | 200.4 ± 6.3 | 0 ± 0 | 1000 ± 0 | 313.6 ± 6.0 | 7512 ± 117 | 432.8 ± 53.0 | 1559.2 ± 125.3 | 19221.8 ± 809.3 | 1.0000 ± 0.0001 | 0.822 ± 0.004 | 33.8 ± 1.2 | 397122 ± 21588 | 3215 ± 3026 | 838 ± 23 | 4221 ± 24 | 691 ± 25 | 0 ± 0 | 83.2 ± 54.1 | 6.74 ± 0.08 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 287.90 ± 4.97 → 284.97 ± 4.59: not worse |
| normal operation | p50 ms | 4.53 ± 0.02 → 4.58 ± 0.01: not worse |
| normal operation | p99 ms | 9.57 ± 3.59 → 45.25 ± 3.06: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 287.90 ± 4.97 → 287.87 ± 5.06: not worse |
| peers without reports | p50 ms | 4.53 ± 0.02 → 4.57 ± 0.02: not worse |
| peers without reports | p99 ms | 9.57 ± 3.59 → 8.10 ± 0.77: not worse |
| worker silenced 5 s | throughput | 286.57 ± 5.09 → 284.07 ± 4.55: not worse |
| worker silenced 5 s | p99 ms | 24.93 ± 0.09 → 39.51 ± 8.24: WORSE |
| worker silenced 5 s | longest gap ms | 27.16 ± 3.22 → 28.90 ± 5.12: not worse |
| worker silenced 5 s | p99 during fault ms | 25.58 ± 0.28 → 39.64 ± 9.06: WORSE |
| worker silenced 5 s | recovery ms | 28.60 ± 14.20 → 29.00 ± 8.87: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 3 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 430632 of 430687 (link drops: offline 3166043, inbox_full 1380592, queue_full 370465)
- finding: delivered to 428484 of 428541 (link drops: offline 3178137, inbox_full 1523724, queue_full 364610)
- finding: delivered to 429421 of 429422 (link drops: offline 3208740, inbox_full 1225696, queue_full 211964)
