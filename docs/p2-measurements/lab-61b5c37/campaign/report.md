# Phase 2 campaign: campaign

```
[22:06:09] campaign in results/lab/20261202-213620-61b5c37/campaign: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[22:06:09] nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001 (an existing cluster)
[22:06:09] load average: 0.14 0.37 0.97 2/1142 2078786; cpus: 24
[22:06:09] git:  sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 288.1 ± 4.9 | 4.52 ± 0.02 | 8.3 ± 1.7 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 285.2 ± 5.1 | 4.57 ± 0.01 | 44.5 ± 4.7 | 0 ± 0 | 1000 ± 0 | 128.9 ± 3.0 | 2977 ± 74 | 69.6 ± 5.8 | 2.6 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.076 ± 0.004 | 4.5 ± 0.0 | 234 ± 53 | 0 ± 0 | 67 ± 10 | 4054 ± 37 | 58 ± 6 | 0 ± 0 | 3.1 ± 1.0 | 1.92 ± 0.02 |
| phase2-noreport | 5 | 288.0 ± 4.8 | 4.57 ± 0.02 | 8.9 ± 2.3 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 2.7 ± 1.1 | 1.40 ± 0.04 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 279.1 ± 4.4 | 4.54 ± 0.01 | 26.3 ± 0.6 | 0 ± 0 | 32 ± 7 | 25.8 ± 0.5 | 26 ± 10 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.25 ± 0.02 |
| failover-p2 | 5 | 276.3 ± 4.6 | 4.60 ± 0.03 | 43.7 ± 1.5 | 0 ± 0 | 34 ± 5 | 39.4 ± 11.0 | 40 ± 21 | 1000 ± 0 | 127.1 ± 1.7 | 2940 ± 40 | 86.0 ± 13.2 | 2.0 ± 0.0 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.075 ± 0.004 | 4.5 ± 0.0 | 268 ± 23 | 0 ± 0 | 59 ± 9 | 4043 ± 15 | 51 ± 8 | 0 ± 0 | 3.0 ± 1.2 | 1.84 ± 0.02 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 288.2 ± 5.3 | 4.51 ± 0.01 | 8.0 ± 0.4 | 0 ± 0 | 100 ± 0 | 12.6 ± 1.1 | 290 ± 24 | 47.0 ± 56.5 | 2.0 ± 0.0 | 3004.2 ± 0.6 | 1.0000 ± 0.0000 | 0.071 ± 0.016 | 4.5 ± 0.1 | 3 ± 2 | 0 ± 0 | 8 ± 5 | 4007 ± 1 | 6 ± 5 | 0 ± 0 | 2.6 ± 1.1 | 1.36 ± 0.03 |
| peers500 | 5 | 287.3 ± 5.3 | 4.53 ± 0.01 | 21.6 ± 8.5 | 0 ± 0 | 500 ± 0 | 62.9 ± 2.2 | 1461 ± 41 | 64.1 ± 1.7 | 3.0 ± 0.0 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.073 ± 0.011 | 4.5 ± 0.1 | 54 ± 30 | 0 ± 0 | 32 ± 10 | 4011 ± 10 | 28 ± 9 | 0 ± 0 | 2.3 ± 1.3 | 1.59 ± 0.01 |
| peers1000 | 5 | 285.1 ± 5.0 | 4.57 ± 0.01 | 43.0 ± 7.0 | 0 ± 0 | 1000 ± 0 | 127.8 ± 2.5 | 2946 ± 56 | 76.6 ± 8.4 | 2.4 ± 0.7 | 3007.0 ± 0.0 | 1.0000 ± 0.0000 | 0.075 ± 0.004 | 4.5 ± 0.0 | 247 ± 35 | 0 ± 0 | 58 ± 15 | 4050 ± 22 | 50 ± 14 | 0 ± 0 | 2.9 ± 1.1 | 1.90 ± 0.02 |
| peers2000 | 5 | 277.3 ± 5.1 | 4.70 ± 0.02 | 63.4 ± 0.7 | 0 ± 0 | 2000 ± 0 | 254.3 ± 4.3 | 5892 ± 87 | 112.7 ± 5.5 | 3.0 ± 0.0 | 3011.0 ± 0.9 | 1.0000 ± 0.0000 | 0.074 ± 0.003 | 4.5 ± 0.0 | 999 ± 139 | 0 ± 0 | 129 ± 13 | 4077 ± 20 | 112 ± 11 | 0 ± 0 | 4.9 ± 1.6 | 2.63 ± 0.01 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 753.3 ± 17.5 | 22.48 ± 0.32 | 203.3 ± 5.8 | 0 ± 0 | 1000 ± 0 | 317.2 ± 2.3 | 7576 ± 36 | 442.9 ± 31.0 | 1607.6 ± 88.1 | 18925.3 ± 587.0 | 0.9999 ± 0.0001 | 0.817 ± 0.003 | 33.5 ± 1.1 | 422474 ± 33715 | 5516 ± 1033 | 836 ± 26 | 4213 ± 6 | 701 ± 24 | 0 ± 0 | 129.8 ± 63.0 | 6.70 ± 0.02 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 288.14 ± 4.89 → 285.15 ± 5.11: not worse |
| normal operation | p50 ms | 4.52 ± 0.02 → 4.57 ± 0.01: not worse |
| normal operation | p99 ms | 8.35 ± 1.72 → 44.54 ± 4.71: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 288.14 ± 4.89 → 288.03 ± 4.78: not worse |
| peers without reports | p50 ms | 4.52 ± 0.02 → 4.57 ± 0.02: not worse |
| peers without reports | p99 ms | 8.35 ± 1.72 → 8.89 ± 2.33: not worse |
| worker silenced 5 s | throughput | 279.07 ± 4.37 → 276.26 ± 4.60: not worse |
| worker silenced 5 s | p99 ms | 26.27 ± 0.56 → 43.66 ± 1.45: WORSE |
| worker silenced 5 s | longest gap ms | 32.32 ± 7.28 → 34.02 ± 5.23: not worse |
| worker silenced 5 s | p99 during fault ms | 25.82 ± 0.50 → 39.38 ± 10.97: WORSE |
| worker silenced 5 s | recovery ms | 26.40 ± 10.11 → 39.60 ± 21.01: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 5 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 434461 of 434463 (link drops: offline 3152648, inbox_full 1527028, queue_full 223572)
- finding: delivered to 437935 of 438034 (link drops: offline 3157961, inbox_full 1576737, queue_full 359917)
- finding: delivered to 443783 of 443785 (link drops: offline 3163627, inbox_full 1319642, queue_full 284811)
- finding: delivered to 437979 of 438059 (link drops: offline 3170076, inbox_full 1566890, queue_full 377813)
- finding: delivered to 436635 of 436676 (link drops: offline 3132446, inbox_full 1511911, queue_full 351547)
