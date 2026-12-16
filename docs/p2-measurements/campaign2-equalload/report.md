# Phase 2 campaign: campaign2-20261129-equalload

```
[00:31:02] campaign in results/p2/campaign2-20261129-equalload: runs 5 x 20s (warm-up 3s), users 23 (think 50 ms), peers 1000 (think 5000 ms), scale 100,500,1000,2000, resource clients 2000
[00:31:02] nodes: 127.0.0.1:7401,127.0.0.1:7402,127.0.0.1:7403 (local, a fresh cluster per run)
[00:31:02] load average: 31.96 35.46 35.65 32/2404 1619630; cpus: 32
[00:31:02] git: cc6061c sources e3b0c44298fc untracked 0
```

Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' requests only; the peers' own reports are in the Phase 2 columns.

### baseline

| label | runs | req/s | p50 ms | p99 ms | failed |
|---|---|---|---|---|---|
| baseline | 5 | 369.8 ± 4.1 | 9.50 ± 0.52 | 55.2 ± 3.2 | 0 ± 0 |

## Does Phase 2 traffic make Phase 1 worse?

Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean without, or their 95% intervals overlap, or it is better. "Normal operation" and the silenced worker add the peers' own reports to the cloud's load (column peers' req/s); "peers without reports" adds only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).

## Checks against the raw data

5 runs OK, 0 with a number the raw data does not give, 0 findings, 0 numbers not measured (see checks.txt).

