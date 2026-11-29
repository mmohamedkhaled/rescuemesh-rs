# Phase 2 campaign: campaign-20261128

```
[22:41:29] campaign in results/p2/campaign-20261128: runs 5 x 20s (warm-up 3s), users 16, peers 1000, scale 100,500,1000,2000, resource clients 2000
[22:41:29] nodes: 127.0.0.1:7401,127.0.0.1:7402,127.0.0.1:7403 (local, a fresh cluster per run)
[22:41:29] load average: 32.85 32.89 31.92 39/2396 1507300; cpus: 32
[22:41:29] git: 73ba308 sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 679.4 ± 8.2 | 16.06 ± 0.32 | 125.2 ± 2.2 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 10.7 ± 1.2 | 788.80 ± 56.10 | 5663.1 ± 1247.5 | 0 ± 0 | 1000 ± 0 | 260.4 ± 23.4 | 7695 ± 437 | 6184.9 ± 131.2 | 4.4 ± 1.9 | 4539.6 ± 20.0 | 1.0000 ± 0.0000 | 0.906 ± 0.002 | 28.1 ± 0.5 | 21038 ± 1891 | 0 ± 0 | 159 ± 14 | 9484 ± 456 | 134 ± 19 | 1 ± 2 | 1213.6 ± 275.4 | 4.99 ± 0.32 |
| phase2-noreport | 5 | 640.4 ± 6.2 | 17.96 ± 0.56 | 123.7 ± 4.2 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 6.0 ± 0.0 | 4607.0 ± 0.0 | 1.0000 ± 0.0000 | 0.959 ± 0.001 | 110.4 ± 3.9 | 143700 ± 6584 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 6.5 ± 0.3 | 4.75 ± 0.04 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 622.5 ± 8.0 | 19.39 ± 0.65 | 116.7 ± 3.6 | 0 ± 0 | 14 ± 4 | 105.9 ± 3.5 | 38 ± 17 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 4.24 ± 0.06 |
| failover-p2 | 5 | 10.1 ± 1.7 | 867.33 ± 117.85 | 6070.6 ± 853.3 | 0 ± 0 | 2553 ± 649 | 6331.8 ± 796.8 | 37 ± 25 | 1000 ± 0 | 260.8 ± 23.9 | 7686 ± 494 | 6500.3 ± 316.5 | 4.4 ± 0.7 | 4537.8 ± 31.9 | 1.0000 ± 0.0000 | 0.907 ± 0.003 | 28.4 ± 0.8 | 20066 ± 4339 | 0 ± 0 | 161 ± 16 | 10112 ± 474 | 138 ± 29 | 1 ± 2 | 1086.3 ± 275.5 | 4.64 ± 0.23 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 589.3 ± 9.3 | 18.89 ± 0.89 | 139.1 ± 4.8 | 0 ± 0 | 100 ± 0 | 80.8 ± 3.6 | 1931 ± 57 | 170.1 ± 9.3 | 4.4 ± 0.7 | 4604.6 ± 0.7 | 1.0000 ± 0.0000 | 0.655 ± 0.020 | 10.4 ± 0.6 | 4289 ± 923 | 0 ± 0 | 35 ± 8 | 4100 ± 24 | 32 ± 5 | 0 ± 0 | 6.2 ± 1.1 | 4.85 ± 0.06 |
| peers500 | 5 | 145.1 ± 11.9 | 81.96 ± 8.79 | 455.7 ± 45.1 | 0 ± 0 | 500 ± 0 | 330.7 ± 7.3 | 7973 ± 105 | 736.6 ± 116.9 | 5.0 ± 0.0 | 4608.4 ± 3.8 | 1.0000 ± 0.0000 | 0.878 ± 0.005 | 26.5 ± 1.0 | 76920 ± 6414 | 0 ± 0 | 164 ± 16 | 4678 ± 169 | 143 ± 17 | 0 ± 0 | 241.9 ± 65.4 | 4.75 ± 0.05 |
| peers1000 | 5 | 10.2 ± 0.9 | 830.03 ± 141.25 | 5829.8 ± 1170.0 | 0 ± 0 | 1000 ± 0 | 259.3 ± 21.9 | 7638 ± 390 | 6822.7 ± 353.3 | 5.4 ± 4.0 | 4567.6 ± 20.2 | 1.0000 ± 0.0000 | 0.909 ± 0.002 | 28.8 ± 0.9 | 21885 ± 4076 | 0 ± 0 | 171 ± 18 | 9399 ± 380 | 151 ± 24 | 9 ± 16 | 1879.9 ± 635.6 | 5.03 ± 0.23 |
| peers2000 | 5 | 1.8 ± 0.3 | 2655.65 ± 861.27 | 10326.6 ± 689.5 | 0 ± 0 | 2000 ± 0 | 155.4 ± 9.2 | 7435 ± 176 | 18311.7 ± 2612.6 | 45.0 ± 28.0 | 3570.6 ± 158.2 | 1.0000 ± 0.0000 | 0.921 ± 0.003 | 29.7 ± 1.1 | 9165 ± 2452 | 0 ± 0 | 161 ± 12 | 21473 ± 3209 | 173 ± 43 | 94 ± 103 | 3504.0 ± 951.2 | 6.54 ± 0.17 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 26.4 ± 3.6 | 393.52 ± 113.79 | 6182.6 ± 1106.1 | 0 ± 0 | 1000 ± 0 | 132.5 ± 3.6 | 4047 ± 48 | 6440.5 ± 779.7 | 100.0 ± 14.6 | 5199.2 ± 163.9 | 1.0000 ± 0.0000 | 0.955 ± 0.002 | 71.5 ± 2.8 | 170889 ± 9029 | 0 ± 0 | 442 ± 23 | 10328 ± 476 | 504 ± 61 | 178 ± 160 | 2780.0 ± 478.4 | 3.74 ± 0.09 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 679.36 ± 8.25 → 10.70 ± 1.18: WORSE |
| normal operation | p50 ms | 16.06 ± 0.32 → 788.80 ± 56.10: WORSE |
| normal operation | p99 ms | 125.16 ± 2.24 → 5663.13 ± 1247.48: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 679.36 ± 8.25 → 640.44 ± 6.19: not worse |
| peers without reports | p50 ms | 16.06 ± 0.32 → 17.96 ± 0.56: WORSE |
| peers without reports | p99 ms | 125.16 ± 2.24 → 123.67 ± 4.19: not worse |
| worker silenced 5 s | throughput | 622.48 ± 7.95 → 10.05 ± 1.66: WORSE |
| worker silenced 5 s | p99 ms | 116.73 ± 3.58 → 6070.57 ± 853.32: WORSE |
| worker silenced 5 s | longest gap ms | 13.52 ± 3.55 → 2553.48 ± 648.93: WORSE |
| worker silenced 5 s | p99 during fault ms | 105.93 ± 3.54 → 6331.80 ± 796.82: WORSE |
| worker silenced 5 s | recovery ms | 37.60 ± 17.04 → 36.60 ± 25.44: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 0 findings (see checks.txt).

