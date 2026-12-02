# A returning server, before and after D160's fix

Ten alternating runs on one machine (2026-12-02): `old` is `61b5c37`, `new` is the same plus D160. Three
nodes, 16 users, 2,000 resource clients, 20 s measured after 3 s of warm-up, the worker of the moment
silent from second 6 to second 11 (`run.sh`). The machine was also running a mutation check of another
tree, so absolute times are not comparable with the lab's; old and new alternated under the same load.

`per-run.txt` is computed from `requests.csv` of each run (not kept: 5,000 rows each): mean latency over
the run, before the silence, during it, in the two seconds after the return, and later. `runs.csv` and
the per-second timelines are as `rm-load` wrote them.

| | Baseline | With the fix |
|---|---|---|
| Mean latency, 2 s after the return (ms) | 26.5 ± 2.5 | 5.1 ± 0.9 |
| p50, 2 s after the return (ms) | 26.3 ± 2.0 | 4.6 ± 1.3 |
| p95 of the run (ms) | 26.2 ± 1.9 | 10.1 ± 5.7 |
| p99 of the run (ms) | 31.6 ± 6.3 | 28.2 ± 4.0 |
| Mean of the run (ms) | 7.9 ± 1.4 | 6.2 ± 0.8 |
| Mean during the silence (ms) | 6.9 ± 1.2 | 6.6 ± 0.7 |
| Requests/s (16 users) | 273.1 ± 10.5 | 281.1 ± 2.9 |
| Requests of 20 ms or more within 2.1 s of the return, per run | 368-442 | 2-7 |
| ... within 0.5 s of the fault, before the suspicion, per run | 79-99 | 75-94 |
| Failed requests | 0 | 0 |

Mean ± 95% CI of five runs. The p99 is not changed by it: it is made by the requests of the 0.4 s before
the silent server is suspected, which wait out the bid window in both builds.
