# The Phase 2 campaign: how to run it, and what each run records

Design log D152 (the workload), D153 (the campaign), D150 (presumed abort). Results of the runs so far:
`docs/p2-measurements.md`.

## Running it

```bash
cargo build --release
tools/p2_campaign.sh                      # local: a fresh three-node cluster per run, ~40 min
RUNS=1 DURATION=8 PEERS=100 SCALE=50,100 tools/p2_campaign.sh results/p2/quick   # a 3-minute check
```

On the lab PCs, start the three cloud nodes in directory mode with `scripts/ssh-cluster.sh`, then on one
client PC:

```bash
NODES=pc28:7001,pc29:7001,pc30:7001 CLAIMS_ADVERTISE=<this PC>:7400 CLAIMS_LISTEN=0.0.0.0:7400 \
  tools/p2_campaign.sh results/p2/lab-<date>
```

| Variable | Default | Meaning |
|---|---|---|
| `RUNS` | 5 | repetitions of every experiment, alternated run by run |
| `DURATION`, `WARMUP` | 20, 3 | measured seconds, and seconds left out before them |
| `USERS` | 16 | Phase 1 users |
| `THINK_MS` | 50 | the users' think time: a fixed Phase 1 load below saturation (about 270 req/s on one machine); 0 makes them a saturating closed loop (campaign 1) |
| `PEERS` | 1000 | peers in `phase2`, `failover-p2` and `stress` |
| `PEER_THINK_MS` | 5000 | a peer's mean time between operations (1,000 peers report about 130 incidents/s); `stress` uses 300 |
| `SCALE` | 100,500,1000,2000 | peers in the `scale` experiment |
| `RESOURCE_CLIENTS` | 2000 | resource clients behind one listener |
| `CRASH` | 0.02 | share of the peers' reports whose client crashes before `Take` (phase2, scale) |
| `EXPERIMENTS` | all | any of `baseline,phase2,failover,scale,stress` |
| `NODES` | unset | an existing cluster; without it, a local one on `RM_BASE_PORT` (7401) |
| `P2P` | tcp | the peers' link: student 1's TCP link, or `sim` (the fake network of the first two campaigns) |
| `P2P_LISTEN`, `P2P_ADVERTISE` | unset | with tcp on the lab PCs: where this PC's peers listen (e.g. `0.0.0.0:7500`) and the address the other PCs reach it at |

What it writes, in `OUT`:
- `log.txt`: the settings, the commit and a hash of uncommitted source changes, the load average and the
  CPU count, and each run as it starts;
- `<experiment>/<label>_r<n>/`: one run (`requests.csv`, `peers.csv`, `summary.json`, `timeline.csv`,
  `injections.csv`, `nodes_after.json`), and `<experiment>/runs.csv`, one line per run;
- `checks.txt`: `tools/p2_check.py` on each run as it ends: `OK`, `DIFF` (a number its raw data does not
  give), `+FINDING` (a rule broken during the run) or `+NOTE` (a number that could not be measured);
- `report.md` (`tools/p2_summary.py`) and `figures/` (`tools/p2_figures.py`).

## The experiments

| Experiment | Label | What runs | Question |
|---|---|---|---|
| baseline | `baseline` | `USERS` users in directory mode | Phase 1 alone |
| phase2 | `phase2` | the users, and `PEERS` peers with the full mix (70% reports, 10% claims, 10% moves, 10% offline periods), 2% of reports crash before `Take` | Phase 1 with Phase 2 traffic, the peers' reports included |
| phase2 | `phase2-noreport` | the users, and `PEERS` peers without reports (claims, moves, offline periods) | Phase 1 with only the Phase 2 control traffic: subscriptions, row changes, `changes_since`, direct claims |
| failover | `failover-p1`, `failover-p2` | a worker silenced for 5 s a third into the window, without and with peers | failover and recovery with Phase 2 traffic |
| scale | `peers<N>` | the users and N peers | how Phase 1, the peers' reports and P2P change with N |
| stress | `stress` | twice the users with no think time, `PEERS` peers every 300 ms, 10% crashes before `Take`, 5% P2P loss, 30% of peers' operations offline periods | everything at once, past saturation |

The comparison is decided before the runs: with Phase 2 traffic, Phase 1 is "not worse" for a metric
if its mean is within 10% of the mean without, or the two 95% intervals overlap, or it is better.

## The columns of `runs.csv`

The first 75 columns are Phase 1's, in their places (`rm-load`'s `RUN_HEADER`; their meaning is in
`src/bin/rm-load.rs`, `RunSummary`). Phase 1's latency and throughput columns are the users' requests
only; the peers' reports are in the Phase 2 columns. After them:

| Column | Meaning |
|---|---|
| `presumed_aborts` | plans given up by their worker because no `Take` came within the take timeout (sum over the nodes, measured window) |
| `aborts_released` | of those, aborts the log accepted, after which the claims were released |
| `aborts_overruled` | aborts refused because the client's `Take` reached the log first |
| `takes_refused` | `Take`s answered with `TakeRefused` (a server can count one `Take` twice: refused, and undone) |
| `retries_after_abort` | client retries that started a new attempt after an abort (counted by each server that opened it) |
| `peers` | peers in the run |
| `peer_report_rps` | the peers' reports answered inside the window, per second: the cloud load they add |
| `peer_reports` | every report of the peers, warm-up included |
| `peer_report_p99_ms` | p99 of a peer's report through the cloud |
| `p2p_p50_ms`, `p2p_p99_ms` | time from a summary's creation to its receipt, straight from its sender (link resends included) |
| `p2p_delivery_ratio` | after the run and a quiet period: of every (incident, peer it was sent to), the share holding it at that version or later |
| `p2p_duplicate_rate` | summaries received that were not news, per summary received |
| `p2p_frames_per_news` | P2P frames on the wire (every copy, the link's acknowledgements included) per summary that was news |
| `held`, `held_dropped` | envelopes held for an offline receiver, and those dropped over the bound |
| `crashes` | the peers' clients that crashed before `Take` (D150) |
| `crash_retry_p99_ms` | p99 from the plan never taken to the plan of the client's retry |
| `peer_takes_refused` | taken plans the cloud later refused, as the peers' clients saw them |
| `reconnect_p99_ms` | p99 of the `changes_since` read a peer makes on its return |
| `claims_granted`, `claims_refused` | the peers' direct claims |

`summary.json` has everything above and more under `"peers"`: the operation counts, P2P latency
through the store, zone agreement, frames and bytes on the link (`transport`: `sim` or `tcp`), the
frames lost or dropped (`p2p_lost`) and, over TCP, why (`p2p_drops`: `inbox_full`, `queue_full`,
`down`, `stale_inbox`, ...), the speculative entries and conflicts left in the views. `peers.csv` has one line per peer operation: `t_ms` (from the end of the
warm-up), `peer`, `op` (`report`, `crash`, `crash_retry`, `claim`, `claim_refused`, `claim_none`,
`move`, `offline`), `ok`, `latency_ms` and `attempt` (for `offline`, the incidents its `changes_since`
read brought).

## What it does not show

- **P2P on the fake network in the first two campaigns.** They ran before student 1's TCP link was
  merged, on `SimLinks`: their P2P latencies are the fake wire's (1-5 ms per frame) plus the link's
  resends. From D159 the campaign runs P2P over the TCP link by default (`P2P=tcp`).
- **Dissemination was a stand-in in the first three campaigns** (D152): one hop, no forwarding, so
  zone agreement was low by design when the fanout was smaller than a zone. Since 2026-12-01 the
  workload tells a zone with role 2's split list (`--gossip`, D113), and the sender of what the link
  gave up on keeps it in role 3's pending store (`peer::pending`, D159); before, that store was a
  simple one of the workload's own.
- **One machine.** Locally, the three nodes, the users and the peers share one host. Check the load
  average in `log.txt` before reading anything into small differences.
