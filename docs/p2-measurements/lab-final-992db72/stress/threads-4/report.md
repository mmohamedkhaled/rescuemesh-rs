# Phase 2 campaign: stress2-k4

```
[22:55:03] campaign in results/stress2-k4: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[22:55:03] nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001 (an existing cluster)
[22:55:03] load average: 1.24 0.80 0.94 1/1144 2568947; cpus: 24
[22:55:03] git:  sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 736.7 ± 37.1 | 23.46 ± 0.87 | 202.0 ± 10.5 | 0 ± 0 | 1000 ± 0 | 316.9 ± 8.6 | 7589 ± 225 | 437.5 ± 33.7 | 3005.4 ± 0.7 | 20568.4 ± 227.5 | 1.0000 ± 0.0000 | 0.806 ± 0.005 | 28.7 ± 0.8 | 320360 ± 13067 | 0 ± 0 | 830 ± 36 | 4209 ± 17 | 684 ± 25 | 0 ± 0 | 56.8 ± 67.1 | 6.79 ± 0.02 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

## Checks against the raw data

5 runs OK, 0 with a number the raw data does not give, 0 findings, 0 numbers not measured (see checks.txt).

