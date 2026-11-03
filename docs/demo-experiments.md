# Demo-day experiments and figures

Added 2026-11-03 for the Phase 1 demonstration (due 2026-11-04). This file says what was added to
the experiments and plots, how to run them on the demo machines, and what each figure shows.

Nothing here has been measured yet. The code builds and all tests pass (106, including two new
ones for the new `rm-load` options). The new experiments and figures have not been run end to end;
that happens on the demo machines.

## 1. The required scenarios and what supports each one

| Scenario | What must be shown | Live in the demo (`scripts/demo.sh`) | Measured (`scripts/experiments.sh`) |
|---|---|---|---|
| Normal cloud operation | Different peers are elected as load changes | Step 1, **now with load steps** 4 → 24 → 64 → 8 users | **new** `dynamic` |
| Load imbalance | The election moves work away from a loaded server | Step 2 (node 3 slowed) | `imbalance`, `cpuload`, **new** `hotspot`, **new** `dose` |
| Server failure | The elected server goes silent under load; service continues | Step 3 | `failure`, `periodic`, **new** `victim` |
| Server recovery | The server returns, rebuilds its state, then takes part again | Step 4, **now with a figure** of the catch-up | **new** `convergence` |
| Peer discovery | Register many users, query by zone/capability, same directory on every peer | **Not in Phase 1.** There is no user directory or query-by-zone yet; `docs/HANDOVER.md` lists it under Phase 2 | — |
| Scale/stress | Latency, throughput, election overhead, failure recovery, convergence | **New** step 6 (short sweep) | `scale`, `durability`, `prevote`, **new** `stress`, new views of `scale` |

## 2. What was added

### `rm-load` (three new options and more recorded data)

| Addition | What it does | Why |
|---|---|---|
| `--ramp S:U,S:U,...` | Changes the number of active users during one run, e.g. `0:4,10:24,20:64,30:8` | The project text asks to show different peers elected *as load conditions change*. A fixed user count cannot show that in one run |
| `--slow-plan S:N:X:MS,...` | Several slow periods in one run, e.g. node 1, then 2, then 3 | Shows the election following a hotspot, not only avoiding one fixed node |
| `injections.csv` | Every injection of a run (slow, burn, silence with the node actually chosen, user steps, transfer) with its time | Figures mark cause and effect on the same time axis |
| `nodes_timeline.csv`: `commit`, `silent`, `ready`, `eligible` | Added at the end of each sample, so existing readers are unaffected | Draws the recovery: silent, catching up, caught up, eligible again |

Two unit tests cover the parsing (`a_ramp_sets_the_active_users_by_time`, `a_slow_plan_lists_each_period`).

### `scripts/experiments.sh` (six new experiments)

Run one with `scripts/experiments.sh full <name>`, or all with `full`. `DEMO_RUNS` sets the
repetitions (10 in `full`, 2 in `quick`). Each run is sampled with `--sample-ms`.

| Experiment | Setup | Approx. time (`full`) |
|---|---|---|
| `dynamic` | 4 → 24 → 64 → 8 users over 40 s; metric vs random | 15 min |
| `hotspot` | 16 users; node 1, then 2, then 3 slowed by 60 ms for 8 s each; metric vs random | 13 min |
| `dose` | 16 users; node 3 slowed by 0, 10, 25, 50, 100, 200 ms (`DELAYS`); metric vs random | 40 min |
| `victim` | 32 users; 10 s silence of the coordinator or of a worker | 10 min |
| `convergence` | 32 users; coordinator silent 2, 5, 10, 15, 20 s (`OUTAGES`), sampled every 100 ms | 25 min |
| `stress` | 128, 256, 512, 1024 users (`STRESS_USERS`), 20 s each | 17 min |

### `scripts/plot.py` (new figures, same folder `<results>/figures/`)

New figures come from the new experiments, and also from the existing `scale`, `failure`,
`cpuload` and `periodic` results, so earlier result sets gain new figures without new runs.
It also writes `figures/key_numbers.md`, a table of the main findings to read out at the demo.

### `scripts/runfigs.py` and `scripts/plot_demo.py` (new)

`runfigs.py` draws a single run; both plot scripts use it. `plot_demo.py` turns the output of
`scripts/demo.sh` into one figure per scenario and prints the numbers to say out loud.

### `scripts/demo.sh`

- Step 1 uses `--ramp` (4 → 24 → 64 → 8 users), so the winners visibly change.
- Steps 1-3 record node samples (`--sample-ms`).
- New step 6: 4, 16, 64, 256 users, 3 runs each, with 95% confidence intervals.
- At the end it prints the `plot_demo.py` command.

## 3. Running it on the demo machines

```bash
cargo build --release

# Live demo against the three cloud machines (start rm-node on each first)
NODES=host1:7001,host2:7001,host3:7001 scripts/demo.sh        # or one step: ... scripts/demo.sh 3
python3 scripts/plot_demo.py results/demo

# Measurements (the cluster must be fresh; with remote NODES the script does not restart it)
NODES=host1:7001,host2:7001,host3:7001 scripts/experiments.sh full dynamic
NODES=... scripts/experiments.sh full convergence          # and hotspot, dose, victim, stress
python3 scripts/plot.py results/full
```

`scripts/experiments.sh quick` runs everything with 2 repetitions as a check before the long runs.
Check the load average first (`docs/known-issues.md`, item 9).

## 4. What each figure shows

The demo figures come from `plot_demo.py`. The others come from `plot.py`, which also draws every
figure it drew before.

### Normal operation

| Figure | What it shows | What to look for |
|---|---|---|
| `1_normal.png`, `dynamic_metric.png`, `dynamic_random.png` | Three panels on one time axis: requests won per second by each node (stacked); the bid cost each node advertises (lower wins); each node's queue. Dashed lines mark the user steps | Under **metric**, when a node's queue and cost rise, the other nodes take more of the wins in the next seconds; the winner changes with load. Under **random**, the split ignores the queues |
| `dynamic_phases.png` | Per load step: mean latency, and the gap between the largest and smallest share of work (95% CI) | Whether bidding keeps latency lower than random as load rises, and how evenly it spreads work at each step |

### Load imbalance

| Figure | What it shows | What to look for |
|---|---|---|
| `2_imbalance.png` | The slowed node shaded in its colour, with wins, costs and queues | Node 3's cost rises when the slowdown starts and its wins drop; they come back after it ends |
| `hotspot_metric.png`, `hotspot_random.png` | The slowness moves 1 → 2 → 3 | Under metric the wins move away from each slowed node in turn |
| `hotspot_share.png` | Share of incidents a peer wins while slowed vs while healthy (95% CI) | Metric: far below the even split (dashed line at 1/3) while slowed. Random: about 1/3 in both cases |
| `dose_response.png` | Share on the slow peer and p95 latency against the added delay, 0-200 ms | A graded response: the slower the peer, the less work it gets. Random stays flat, and its p95 grows with the delay |
| `cpuload_share.png`, `cpuload_p95.png` | Real CPU load (busy threads) on one peer | The `cpuload` results existed but had no figure; now they have one |

### Server failure

| Figure | What it shows | What to look for |
|---|---|---|
| `3_4_failure.png`, `victim_leader_timeline.png`, `victim_worker_timeline.png` | See "Server recovery" below; the top panel shows the service carrying on | The silent node's band drops to zero while the other two carry on; the total dips only briefly |
| `victim.png` | Coordinator vs worker failure, same 10 s silence: longest service gap, time without a coordinator, p99 during the fault, reassigned requests | Losing the coordinator costs an election; losing a worker needs none. The difference is the cost of the election |
| `failure_vs_outage.png` | Every run of the existing `failure` campaign (outage 2-20 s): service gap and catch-up time against outage length | The service gap stays flat however long the outage lasts (transparent continuation); catch-up grows with it |
| `failure_election_gap.png`, `failure_vote_msgs.png` | Time without a coordinator and vote messages per failure, by load | Election overhead per failure, as the requirements ask |

### Server recovery

| Figure | What it shows | What to look for |
|---|---|---|
| `3_4_failure.png`, `convergence_s<N>.png` | (1) completions by node; (2) log entries each node is behind the most advanced node; (3) the returning node's state: silent, catching up, caught up but not yet eligible, eligible. Dotted lines mark "back", "caught up", "eligible" and "first job", each timed from the return | The node falls behind while silent, replays the missing entries, and only takes work **after** it is caught up and `MarkEligible` commits. This is "state reconstruction before normal participation resumes" |
| `convergence_vs_outage.png` | Against outage length: time to catch up and time to the first completed job after returning, entries replayed, service gap (95% CI) | Catch-up time and entries replayed grow with the outage; the service gap does not. Every run's replicas are compared at the end (`key_numbers.md` lists how many matched) |

### Scale/stress

| Figure | What it shows | What to look for |
|---|---|---|
| `6_scale.png` | Demo sweep: throughput, p99, failed requests against users | Throughput rises, then flattens; no request fails |
| `stress.png` | The `scale` range plus 128-1024 users (shaded) | Where the coordinator saturates. Throughput plateaus and latency grows, but requests do not fail (closed-loop users wait instead of piling up) |
| `scale_knee.png` | p99 latency against throughput per policy | The "knee": beyond it, more users add latency, not throughput |
| `scale_littles_law.png` | Throughput × mean latency against users (should equal users with no think time) | A check that the latency and throughput measurements agree with each other |
| `scale_efficiency.png` | Requests per CPU-second of the three nodes | Where the cloud uses its CPU best, and what bidding costs in CPU compared with random and static |
| `scale_bytes_per_request.png` | Peer bytes per completed request: Raft replication, bids, votes | Election overhead in bytes, next to the replication cost it sits on top of |
| `scale_precision.png` | 95% CI half-width as % of the mean, for every scale point | Shows the data is statistically meaningful: under the 5% line means the number of runs was enough |
| `scale_latency_cdf.png` | Full latency distribution per load level (run 1, metric) | The whole tail, not only p50/p95/p99 |
| `periodic_<label>.png` | Election timeline of the self-injected failures (every 30 s) | Two failures per run, chosen by the peers, and the service carrying on through both |

## 5. Notes for the team

- Node colours changed slightly in all figures (node 2 `#eb6834`, node 3 `#1baf7a`): the old
  orange and green could not be told apart by red-blind readers.
- `plot.py` still takes all means and intervals from `rm-load aggregate`. The per-step and
  per-window shares (`dynamic_phases`, `hotspot_share`, the recovery times) are counted in Python
  from `requests.csv`, `injections.csv` and `nodes_timeline.csv`, with the same Student-t 95% rule.
- The recovery panel reads eligibility from the **coordinator's** sample, because a silent node's
  own view is stale.
- `--sample-ms` adds one status request per node per sample. Keep it off for runs whose throughput
  you compare with the earlier campaigns (`scale`, `durability`).
- Peer discovery cannot be demonstrated in Phase 1. Say so at the demo and point to Phase 2.
