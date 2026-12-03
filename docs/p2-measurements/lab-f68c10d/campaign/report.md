# Phase 2 campaign: campaign

```
[04:29:05] campaign in results/lab/d160-f68c10d/campaign: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[04:29:05] nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001 (an existing cluster)
[04:29:05] load average: 0.03 0.21 0.55 2/1146 2341587; cpus: 24
[04:29:05] git:  sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 288.3 ± 5.0 | 4.50 ± 0.03 | 9.2 ± 4.5 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 285.3 ± 4.6 | 4.56 ± 0.01 | 44.3 ± 4.7 | 0 ± 0 | 1000 ± 0 | 128.3 ± 2.1 | 2968 ± 39 | 74.8 ± 14.0 | 2.6 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.077 ± 0.003 | 4.5 ± 0.0 | 255 ± 62 | 0 ± 0 | 58 ± 9 | 4053 ± 23 | 49 ± 8 | 0 ± 0 | 3.2 ± 1.2 | 1.91 ± 0.03 |
| phase2-noreport | 5 | 288.0 ± 5.0 | 4.56 ± 0.01 | 8.0 ± 0.2 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 2.6 ± 1.1 | 1.39 ± 0.03 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 286.7 ± 4.7 | 4.48 ± 0.03 | 25.0 ± 0.3 | 0 ± 0 | 29 ± 4 | 26.8 ± 2.2 | 18 ± 6 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.27 ± 0.02 |
| failover-p2 | 5 | 284.3 ± 4.0 | 4.56 ± 0.03 | 38.5 ± 6.2 | 0 ± 0 | 27 ± 3 | 40.0 ± 9.8 | 32 ± 13 | 1000 ± 0 | 129.7 ± 3.6 | 2996 ± 73 | 79.5 ± 13.6 | 2.2 ± 0.6 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.077 ± 0.006 | 4.5 ± 0.0 | 269 ± 85 | 0 ± 0 | 59 ± 8 | 4047 ± 26 | 50 ± 10 | 0 ± 0 | 3.0 ± 1.1 | 1.88 ± 0.03 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 288.5 ± 4.8 | 4.49 ± 0.01 | 7.6 ± 0.4 | 0 ± 0 | 100 ± 0 | 12.4 ± 1.1 | 285 ± 27 | 35.5 ± 29.7 | 2.0 ± 0.0 | 3004.2 ± 0.6 | 1.0000 ± 0.0000 | 0.070 ± 0.012 | 4.5 ± 0.1 | 2 ± 1 | 0 ± 0 | 5 ± 2 | 4006 ± 1 | 4 ± 2 | 0 ± 0 | 2.6 ± 1.0 | 1.35 ± 0.02 |
| peers500 | 5 | 287.4 ± 5.2 | 4.51 ± 0.02 | 21.6 ± 12.8 | 0 ± 0 | 500 ± 0 | 63.7 ± 1.9 | 1471 ± 44 | 63.4 ± 5.9 | 3.0 ± 0.0 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.081 ± 0.011 | 4.6 ± 0.1 | 67 ± 15 | 0 ± 0 | 26 ± 6 | 4012 ± 12 | 23 ± 6 | 0 ± 0 | 2.2 ± 1.1 | 1.58 ± 0.01 |
| peers1000 | 5 | 285.1 ± 4.7 | 4.55 ± 0.01 | 44.4 ± 5.2 | 0 ± 0 | 1000 ± 0 | 130.0 ± 3.4 | 2991 ± 75 | 81.5 ± 18.1 | 2.4 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.072 ± 0.008 | 4.5 ± 0.1 | 234 ± 37 | 0 ± 0 | 56 ± 9 | 4041 ± 28 | 50 ± 10 | 0 ± 0 | 2.8 ± 1.0 | 1.90 ± 0.04 |
| peers2000 | 5 | 277.8 ± 4.0 | 4.68 ± 0.02 | 62.3 ± 0.9 | 0 ± 0 | 2000 ± 0 | 253.3 ± 3.5 | 5852 ± 75 | 104.5 ± 5.6 | 3.0 ± 0.0 | 3011.2 ± 2.0 | 1.0000 ± 0.0000 | 0.075 ± 0.006 | 4.5 ± 0.0 | 1067 ± 148 | 0 ± 0 | 125 ± 8 | 4088 ± 15 | 108 ± 10 | 0 ± 0 | 4.7 ± 0.9 | 2.60 ± 0.04 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 776.3 ± 26.1 | 22.26 ± 0.32 | 197.5 ± 5.5 | 0 ± 0 | 1000 ± 0 | 315.5 ± 6.8 | 7546 ± 120 | 428.9 ± 33.8 | 1615.6 ± 54.2 | 19373.5 ± 562.3 | 0.9999 ± 0.0002 | 0.820 ± 0.004 | 34.0 ± 1.2 | 423348 ± 49951 | 5005 ± 2532 | 832 ± 30 | 4197 ± 16 | 689 ± 30 | 0 ± 0 | 58.6 ± 38.9 | 6.73 ± 0.10 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 288.29 ± 5.05 → 285.26 ± 4.65: not worse |
| normal operation | p50 ms | 4.50 ± 0.03 → 4.56 ± 0.01: not worse |
| normal operation | p99 ms | 9.17 ± 4.50 → 44.28 ± 4.75: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 288.29 ± 5.05 → 288.04 ± 5.00: not worse |
| peers without reports | p50 ms | 4.50 ± 0.03 → 4.56 ± 0.01: not worse |
| peers without reports | p99 ms | 9.17 ± 4.50 → 7.98 ± 0.20: not worse |
| worker silenced 5 s | throughput | 286.72 ± 4.73 → 284.33 ± 4.04: not worse |
| worker silenced 5 s | p99 ms | 25.00 ± 0.32 → 38.49 ± 6.23: WORSE |
| worker silenced 5 s | longest gap ms | 29.22 ± 4.36 → 27.36 ± 2.79: not worse |
| worker silenced 5 s | p99 during fault ms | 26.78 ± 2.22 → 40.05 ± 9.79: WORSE |
| worker silenced 5 s | recovery ms | 18.20 ± 5.78 → 31.80 ± 13.44: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 4 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 443397 of 443483 (link drops: offline 3250156, inbox_full 1530818, queue_full 338348)
- finding: delivered to 438880 of 438885 (link drops: offline 3233080, inbox_full 1387143, queue_full 268530)
- finding: delivered to 448329 of 448465 (link drops: offline 3253965, inbox_full 1611198, queue_full 298839)
- finding: delivered to 429910 of 429934 (link drops: offline 3184558, inbox_full 1577448, queue_full 197418)
