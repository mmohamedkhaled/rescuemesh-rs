# Phase 2 campaign: campaign

```
[20:35:22] campaign in results/test-all/everything-f835711/campaign: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[20:35:22] nodes: 127.0.0.1:7400,127.0.0.1:7401,127.0.0.1:7402 (local, a fresh cluster per run)
[20:35:22] load average: 35.99 30.90 30.74 21/2374 1248156; cpus: 32
[20:35:22] git: f835711 sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 276.7 ± 5.2 | 6.54 ± 0.04 | 21.3 ± 10.5 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 270.5 ± 4.5 | 6.89 ± 0.09 | 56.8 ± 3.8 | 0 ± 0 | 1000 ± 0 | 127.2 ± 4.7 | 2937 ± 109 | 75.3 ± 5.0 | 3.0 ± 0.0 | 3009.0 ± 0.0 | 1.0000 ± 0.0000 | 0.076 ± 0.005 | 4.5 ± 0.0 | 253 ± 50 | 0 ± 0 | 61 ± 8 | 4063 ± 13 | 55 ± 8 | 0 ± 0 | 3.0 ± 0.4 | 2.74 ± 0.10 |
| phase2-noreport | 5 | 276.7 ± 4.8 | 6.59 ± 0.03 | 18.0 ± 5.5 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 1.2 ± 0.2 | 1.91 ± 0.03 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 268.0 ± 4.3 | 6.65 ± 0.03 | 32.1 ± 1.5 | 0 ± 0 | 30 ± 3 | 30.8 ± 1.6 | 25 ± 13 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.80 ± 0.03 |
| failover-p2 | 5 | 261.2 ± 4.0 | 7.15 ± 0.07 | 58.7 ± 5.1 | 0 ± 0 | 32 ± 3 | 56.6 ± 8.1 | 20 ± 11 | 1000 ± 0 | 127.1 ± 2.9 | 2948 ± 69 | 80.9 ± 5.3 | 3.0 ± 0.0 | 3009.0 ± 0.0 | 1.0000 ± 0.0000 | 0.075 ± 0.003 | 4.5 ± 0.0 | 224 ± 36 | 0 ± 0 | 61 ± 7 | 4136 ± 177 | 53 ± 4 | 0 ± 0 | 2.8 ± 0.7 | 2.65 ± 0.06 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 276.5 ± 4.7 | 6.56 ± 0.04 | 22.6 ± 10.8 | 0 ± 0 | 100 ± 0 | 13.1 ± 1.1 | 301 ± 24 | 32.0 ± 6.4 | 2.0 ± 0.0 | 3005.0 ± 1.2 | 1.0000 ± 0.0000 | 0.078 ± 0.021 | 4.5 ± 0.1 | 3 ± 4 | 0 ± 0 | 6 ± 2 | 4014 ± 11 | 6 ± 2 | 0 ± 0 | 1.0 ± 0.3 | 1.93 ± 0.05 |
| peers500 | 5 | 273.8 ± 5.3 | 6.70 ± 0.04 | 42.7 ± 4.3 | 0 ± 0 | 500 ± 0 | 63.8 ± 1.4 | 1472 ± 32 | 62.6 ± 5.9 | 3.0 ± 0.0 | 3008.0 ± 0.0 | 1.0000 ± 0.0000 | 0.077 ± 0.009 | 4.5 ± 0.1 | 89 ± 23 | 0 ± 0 | 33 ± 10 | 4031 ± 21 | 29 ± 9 | 0 ± 0 | 1.8 ± 0.3 | 2.28 ± 0.04 |
| peers1000 | 5 | 270.4 ± 3.6 | 6.89 ± 0.08 | 58.7 ± 3.2 | 0 ± 0 | 1000 ± 0 | 127.9 ± 3.1 | 2940 ± 73 | 76.0 ± 4.6 | 3.0 ± 0.0 | 3009.0 ± 0.0 | 1.0000 ± 0.0000 | 0.070 ± 0.008 | 4.5 ± 0.1 | 222 ± 56 | 0 ± 0 | 62 ± 4 | 4065 ± 10 | 55 ± 5 | 0 ± 0 | 2.5 ± 0.7 | 2.75 ± 0.08 |
| peers2000 | 5 | 247.2 ± 3.7 | 9.42 ± 0.34 | 94.8 ± 6.4 | 0 ± 0 | 2000 ± 0 | 255.1 ± 4.9 | 5918 ± 118 | 137.5 ± 4.3 | 8.6 ± 0.7 | 3049.6 ± 8.6 | 1.0000 ± 0.0000 | 0.076 ± 0.004 | 4.5 ± 0.0 | 962 ± 111 | 0 ± 0 | 125 ± 12 | 4132 ± 30 | 112 ± 9 | 0 ± 0 | 4.1 ± 0.2 | 4.05 ± 0.06 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 260.0 ± 4.7 | 98.02 ± 3.72 | 470.9 ± 9.4 | 0 ± 0 | 1000 ± 0 | 299.7 ± 6.9 | 7213 ± 121 | 935.3 ± 31.1 | 2907.6 ± 178.6 | 19913.1 ± 755.7 | 0.8818 ± 0.0063 | 0.759 ± 0.006 | 34.9 ± 2.1 | 798998 ± 87178 | 101513 ± 31626 | 817 ± 21 | 4608 ± 48 | 698 ± 23 | 0 ± 0 | 4.3 ± 0.1 | 6.04 ± 0.05 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 276.73 ± 5.18 → 270.49 ± 4.53: not worse |
| normal operation | p50 ms | 6.54 ± 0.04 → 6.89 ± 0.09: not worse |
| normal operation | p99 ms | 21.28 ± 10.45 → 56.79 ± 3.80: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 276.73 ± 5.18 → 276.68 ± 4.81: not worse |
| peers without reports | p50 ms | 6.54 ± 0.04 → 6.59 ± 0.03: not worse |
| peers without reports | p99 ms | 21.28 ± 10.45 → 18.01 ± 5.54: not worse |
| worker silenced 5 s | throughput | 267.97 ± 4.28 → 261.19 ± 3.97: not worse |
| worker silenced 5 s | p99 ms | 32.06 ± 1.55 → 58.73 ± 5.07: WORSE |
| worker silenced 5 s | longest gap ms | 30.22 ± 3.24 → 31.76 ± 3.21: not worse |
| worker silenced 5 s | p99 during fault ms | 30.80 ± 1.60 → 56.62 ± 8.13: WORSE |
| worker silenced 5 s | recovery ms | 25.00 ± 12.93 → 20.00 ± 10.68: not worse |

## Checks against the raw data

50 runs OK, 0 with a number the raw data does not give, 5 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 309556 of 350473 (link drops: offline 2477565, inbox_full 2220443, queue_full 1296877, reply 131072, down 8689)
- finding: delivered to 359235 of 411633 (link drops: offline 2427157, inbox_full 2025677, queue_full 1167089, reply 65536, down 6581)
- finding: delivered to 357189 of 403949 (link drops: inbox_full 2542228, offline 2465219, queue_full 1143833, reply 65215)
- finding: delivered to 364052 of 411530 (link drops: offline 2454212, inbox_full 2105111, queue_full 1083998, reply 65536, down 7731)
- finding: delivered to 345245 of 390478 (link drops: offline 2458105, inbox_full 2199375, queue_full 1322909, reply 65536, down 9342)
