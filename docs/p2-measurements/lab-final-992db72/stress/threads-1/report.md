# Phase 2 campaign: stress2-k1

```
[22:51:39] campaign in results/stress2-k1: runs 5 x 20s (warm-up 3s), users 16 (think 50 ms), peers 1000 (think 5000 ms) over tcp, scale 100,500,1000,2000, resource clients 2000
[22:51:39] nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001 (an existing cluster)
[22:51:39] load average: 0.39 0.25 0.84 1/1147 2568354; cpus: 24
[22:51:39] git:  sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### stress

| label | runs | req/s | p50 ms | p99 ms | failed | peers | peers' req/s | reports | report p99 ms | P2P p50 ms | P2P p99 ms | delivery | duplicates | frames/news | held | held dropped | crashes | crash retry p99 ms | aborts | refused Takes (servers) | changes_since p99 ms | server CPU cores |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| stress | 5 | 741.1 ± 33.5 | 23.16 ± 0.83 | 203.2 ± 9.0 | 0 ± 0 | 1000 ± 0 | 317.5 ± 10.6 | 7601 ± 212 | 407.1 ± 55.7 | 1556.4 ± 48.9 | 18794.1 ± 540.8 | 1.0000 ± 0.0000 | 0.819 ± 0.002 | 33.2 ± 0.6 | 386118 ± 50797 | 2074 ± 1651 | 832 ± 41 | 4209 ± 15 | 692 ± 39 | 0 ± 0 | 42.4 ± 39.8 | 6.77 ± 0.04 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

## Checks against the raw data

5 runs OK, 0 with a number the raw data does not give, 1 findings, 0 numbers not measured (see checks.txt).

- finding: delivered to 452652 of 452654 (link drops: offline 3226152, inbox_full 1395670, queue_full 264785)
