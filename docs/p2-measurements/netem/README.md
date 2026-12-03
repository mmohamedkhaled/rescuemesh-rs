# Real loss, delay, cuts and kills between containers (`scripts/netem-lab.sh`, design log D167-D173)

Three servers and one client machine (three in `p2p-three-machines`), each a Docker container with its own network
stack, on one laptop that other jobs shared (load average 23 to 33 of 32 threads): latencies are compared only with
each other. Every run was checked (`check.txt`: `tools/p2_check.py` recomputes every number from the raw rows;
`replicas.txt`: `rm-ctl check` and `rm-ctl dir check` after the link was healed). Paths of the machine are replaced
by `<scratch>`.

| Folder | What | Build |
|---|---|---|
| `final-992db72/` | the 16 conditions, one run of 30 s each (the report's table of conditions); raw rows in `raw.tar.gz` | `992db72` |
| `p2p-three-machines/` | 300 peers on three client machines, so that P2P crosses the bad links too, merged with `rm-load worlds` | D162-D171 and the client's deadline |
| `chaos-180s/` | two runs of 180 s of the random mix | the same |
| `ab-d168-d170/` | the log in the background before (`ab-e-*`) and after (`ab-g-*`) D168-D170 | `3a726ae`, then D168-D170 |
| `ab-d172-loss10/` | 10% loss, three runs of each: `h` one connection (D171), `j` two connections (chosen, D172), `k` and `l` the two alternatives that were not kept | |
| `ab-d173-cut30/` | a server and the client machine cut for 30 s: `j` before, `m` after D173 | |

The A/B folders keep each run's `summary.json`, `nodes_after.json` and `timeline.csv` and the scenario's `netem.md`.
