# The election lab on five PCs (2026-12-03, commit `c7ce859`)

`scripts/election-lab.sh` (design log D161) on the lab PCs. PC 10.7.57.146, a server in every other lab run, was
unreachable from 13:05:24 that day, so 10.7.57.225 was the third server, and the clients were on two PCs
(10.7.57.215 and 10.7.57.21) and not three. Do not compare absolute numbers with the six-PC runs.

| File | What it is |
|---|---|
| `election.md` | election duration, queue, CPU and memory, five runs of 15 s per load (`light`: 16 users per client PC with 50 ms think time; the other names are the users per client PC) |
| `election-check.txt` | after each of the 25 runs: the three logs and the records of taken plans |
| `periodic.md` | every outage of the three 240 s runs with the agreed random silences, 16 users and 1,000 peers |
| `periodic-check.txt`, `periodic-replicas.txt` | each run recomputed from its raw rows; the replicas, outcomes and directory copies at the end |
| `demo-direct.txt` | the Phase 1 demonstration on these PCs |
| `demo-phase2.txt` | the Phase 2 demonstration **as first run**: scenarios 1, 5 and 6a show three problems that are fixed since (D161); the run after the fixes is in `../lab-demo-14f264b/` |
| `environment.txt`, `log.txt` | the PCs' load before the run; the steps |

Not in the repository: the raw rows and traces (330 MB).
