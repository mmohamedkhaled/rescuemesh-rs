# Both demonstrations on five lab PCs (2026-12-03, commit `14f264b`)

`scripts/election-lab.sh demo`, after the three fixes of design log D161 (the run before them:
`../lab-c7ce859-5pc/`). Servers 10.7.57.225, .18 and .72; the clients on 10.7.57.215; PC .146 was off. Every scenario
of `demo-direct.sh` (1, 1b, 2-6) and `demo-phase2.sh` (1-6) ran, no request failed, every comparison of
replicas, outcomes and directory copies agreed, and no scenario printed one of the symptoms the script looks for.
Scenario 3 (an offline peer) starts three servers of its own on the client PC.
