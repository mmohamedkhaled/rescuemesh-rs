# Phase 2 campaign: campaign2-20261129

```
[00:01:04] campaign in results/p2/campaign2-20261129: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms), scale 100,500,1000,2000, resource clients 2000
[00:01:04] nodes: 127.0.0.1:7401,127.0.0.1:7402,127.0.0.1:7403 (local, a fresh cluster per run)
[00:01:04] load average: 32.32 32.94 33.76 39/2398 1587861; cpus: 32
[00:01:04] git: cc6061c sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 272.3 ± 4.4 | 6.89 ± 0.12 | 22.3 ± 5.2 | 0 ± 0 |

### phase2

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| phase2 | 5 | 258.5 ± 4.3 | 8.98 ± 0.23 | 63.5 ± 5.6 | 0 ± 0 | 1000 ± 0 | 126.7 ± 2.0 | 2919 ± 29 | 84.6 ± 5.7 | 2.0 ± 0.0 | 3003.0 ± 0.0 | 1.0000 ± 0.0000 | 0.854 ± 0.003 | 16.7 ± 0.3 | 341 ± 39 | 0 ± 0 | 54 ± 10 | 4074 ± 37 | 49 ± 9 | 0 ± 0 | 4.1 ± 0.3 | 2.59 ± 0.06 |
| phase2-noreport | 5 | 271.0 ± 4.1 | 7.16 ± 0.13 | 23.9 ± 3.9 | 0 ± 0 | 1000 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 5.0 ± 0.0 | 3964.0 ± 1081.2 | 1.0000 ± 0.0000 | 0.949 ± 0.001 | 48.9 ± 1.3 | 1063 ± 367 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 2.1 ± 0.4 | 1.80 ± 0.04 |

### failover

| label | runs | req/s | p50 ms | p99 ms | failed | longest gap ms | p99 during fault ms | recovery ms | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-p1 | 5 | 264.2 ± 3.0 | 7.14 ± 0.17 | 33.8 ± 2.4 | 0 ± 0 | 33 ± 4 | 34.7 ± 4.7 | 19 ± 11 | 0 ± 0 | 0.0 ± 0.0 | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0000 ± 0.0000 | 0.000 ± 0.000 | 0.0 ± 0.0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0.0 ± 0.0 | 1.66 ± 0.03 |
| failover-p2 | 5 | 249.8 ± 4.3 | 9.74 ± 0.30 | 65.9 ± 4.6 | 0 ± 0 | 32 ± 4 | 61.9 ± 11.2 | 42 ± 19 | 1000 ± 0 | 127.5 ± 4.2 | 2929 ± 75 | 92.0 ± 10.2 | 2.0 ± 0.0 | 3003.0 ± 0.0 | 1.0000 ± 0.0000 | 0.856 ± 0.012 | 17.0 ± 1.3 | 343 ± 168 | 0 ± 0 | 59 ± 13 | 4080 ± 34 | 51 ± 9 | 0 ± 0 | 4.8 ± 0.7 | 2.53 ± 0.05 |

### scale

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| peers100 | 5 | 271.7 ± 5.1 | 6.99 ± 0.20 | 28.4 ± 12.2 | 0 ± 0 | 100 ± 0 | 13.1 ± 1.3 | 307 ± 23 | 29.1 ± 25.7 | 5.0 ± 0.0 | 3002.5 ± 2.0 | 1.0000 ± 0.0000 | 0.223 ± 0.051 | 4.0 ± 0.2 | 5 ± 8 | 0 ± 0 | 5 ± 2 | 4027 ± 28 | 5 ± 2 | 0 ± 0 | 1.2 ± 0.3 | 1.80 ± 0.04 |
| peers500 | 5 | 266.8 ± 3.6 | 7.77 ± 0.27 | 44.1 ± 6.9 | 0 ± 0 | 500 ± 0 | 63.7 ± 2.4 | 1474 ± 46 | 66.7 ± 4.1 | 3.0 ± 1.2 | 3004.0 ± 0.9 | 1.0000 ± 0.0000 | 0.728 ± 0.017 | 9.7 ± 0.5 | 78 ± 45 | 0 ± 0 | 33 ± 5 | 4023 ± 10 | 28 ± 3 | 0 ± 0 | 2.9 ± 0.5 | 2.14 ± 0.05 |
| peers1000 | 5 | 257.6 ± 3.3 | 9.12 ± 0.09 | 65.5 ± 1.9 | 0 ± 0 | 1000 ± 0 | 127.0 ± 2.4 | 2958 ± 49 | 86.5 ± 3.4 | 2.0 ± 0.0 | 3002.8 ± 0.6 | 1.0000 ± 0.0000 | 0.851 ± 0.011 | 16.5 ± 1.2 | 397 ± 189 | 0 ± 0 | 60 ± 11 | 4073 ± 16 | 53 ± 8 | 0 ± 0 | 4.4 ± 0.5 | 2.60 ± 0.03 |
| peers2000 | 5 | 223.1 ± 4.2 | 14.98 ± 0.54 | 118.2 ± 5.9 | 0 ± 0 | 2000 ± 0 | 256.3 ± 4.1 | 5935 ± 112 | 179.6 ± 8.5 | 10.6 ± 2.4 | 3008.4 ± 9.8 | 1.0000 ± 0.0000 | 0.925 ± 0.003 | 31.0 ± 1.3 | 1578 ± 499 | 0 ± 0 | 112 ± 11 | 4153 ± 22 | 98 ± 10 | 0 ± 0 | 5.7 ± 0.3 | 3.93 ± 0.07 |

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 162.4 ± 10.7 | 171.97 ± 12.17 | 704.8 ± 37.4 | 0 ± 0 | 1000 ± 0 | 284.5 ± 3.3 | 6895 ± 74 | 1119.1 ± 56.0 | 4187.8 ± 1257.7 | 16951.4 ± 5776.4 | 0.2000 ± 0.5552 | 0.982 ± 0.004 | 219.5 ± 58.9 | 1553369 ± 1124112 | 4 ± 10 | 799 ± 28 | 4928 ± 86 | 693 ± 21 | 0 ± 0 | 4.6 ± 0.4 | 4.96 ± 0.05 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

| case | metric | without → with Phase 2 traffic |
|---|---|---|
| normal operation | throughput | 272.30 ± 4.36 → 258.50 ± 4.26: not worse |
| normal operation | p50 ms | 6.89 ± 0.12 → 8.98 ± 0.23: WORSE |
| normal operation | p99 ms | 22.31 ± 5.22 → 63.53 ± 5.62: WORSE |
| normal operation | failed | 0.00 ± 0.00 → 0.00 ± 0.00: not worse |
| peers without reports | throughput | 272.30 ± 4.36 → 271.02 ± 4.11: not worse |
| peers without reports | p50 ms | 6.89 ± 0.12 → 7.16 ± 0.13: not worse |
| peers without reports | p99 ms | 22.31 ± 5.22 → 23.94 ± 3.90: not worse |
| worker silenced 5 s | throughput | 264.24 ± 2.98 → 249.79 ± 4.28: not worse |
| worker silenced 5 s | p99 ms | 33.81 ± 2.44 → 65.90 ± 4.59: WORSE |
| worker silenced 5 s | longest gap ms | 32.60 ± 3.84 → 32.08 ± 3.53: not worse |
| worker silenced 5 s | p99 during fault ms | 34.71 ± 4.67 → 61.87 ± 11.23: WORSE |
| worker silenced 5 s | recovery ms | 19.00 ± 11.31 → 41.80 ± 18.65: not worse |

## Checks against the raw data

46 runs OK, 0 with a number the raw data does not give, 0 findings, 4 numbers not measured (see checks.txt).

- note: delivery not measured: no incident left in any view when the run ended
- note: delivery not measured: no incident left in any view when the run ended
- note: delivery not measured: no incident left in any view when the run ended
- note: delivery not measured: no incident left in any view when the run ended
