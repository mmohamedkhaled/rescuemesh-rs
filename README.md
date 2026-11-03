# RescueMesh — Phase 1

A three-peer cloud for simulated smart-campus emergency coordination (CSCE 4411, Fall 2026).
Phase 1 covers the Incident Processing and Coordination Service: election-based load
balancing, fault tolerance, recovery, and the tools to measure them.

Educational system only. All incidents, zones and resources are synthetic.

## Quick start

For the interactive local website, run `python dashboard/launcher.py` (or double-click
`dashboard/start.cmd`). Open `http://127.0.0.1:8765` to manage client workloads, cloud-peer faults,
repeated experiments, and result charts. See [the dashboard guide](dashboard/README.md).

The [completed local dashboard evaluation](docs/dashboard-audit-2026-10-20/report.md) records
702 verified controlled runs, 9,978,139 measured operations and 90 dedicated protocol trials.
No request failed or replica divergence was observed. The report includes load scaling,
resource fulfillment, retention, unsuccessful transfers, the election fix and its focused retest.
Three processes on one PC do not replace physical-machine or Phase 2 testing.

```bash
cargo build --release
cargo test --release            # unit and end-to-end checks
cargo run --release --example quickstart   # three peers in one process, one incident, its plan

scripts/cluster.sh start        # three nodes on 127.0.0.1:7001-7003
target/release/rm-ctl status
target/release/rm-load run --users 16 --duration 10
scripts/demo.sh                 # the Phase 1 demonstration scenarios
scripts/cluster.sh stop
```

Requires Rust 1.75 or newer. The figures script additionally needs Python 3 with matplotlib.
Builds and tests pass on Linux and Windows. The dashboard supports Windows directly; the shell scripts
require bash. For WSL2 measurements, keep the repository on the Linux file system rather than `/mnt`.
Log sync time can bound throughput, so each run records `fsync_ms` (a terminal smoothed sample).

The course's project description and the team's Phase 0 survey are referred to by file name
(`RescueMesh_Term_Project_v2.pdf`, `205_survey.pdf`) but are not part of this repository.

Where to read next: `docs/design-log.md` (every decision and why), `docs/known-issues.md` (open work
and results so far), `docs/phase1-status.md` (the Phase 1 requirements and the survey's plan, item by
item: done or missing), `docs/verification.md` (which test supports which claim), `docs/HANDOVER.md`
(how to work on the development machine, and what Phase 2 requires), `docs/physical-testing.md`
(the six-machine procedure), `docs/phase1-remaining-work.md` (what is left, divided among five students),
`docs/demo-experiments.md` (the demo-day experiments and what each figure shows).

## What is in the box

| Binary | Purpose |
|---|---|
| `rm-node` | One cloud peer |
| `rm-load` | Workload generator and experiment runner (many simulated users per process) |
| `rm-ctl`  | Inspect the cluster, inject faults and load, change shared configuration |
| `rm-dashboard-bridge` | JSON interface used by the local dashboard for existing client and admin operations |
| `rm-audit-log` | Read-only replay and completion-precondition audit of a stopped peer's retained log |

| Script | Purpose |
|---|---|
| `scripts/cluster.sh` | Start, stop, restart or wipe a local three-node cluster |
| `scripts/sim6.sh` | The same on six emulated machines (network namespaces) |
| `scripts/ssh-cluster.sh` | The same on three real cloud machines, over SSH; also deploys, compares clocks, collects event logs |
| `scripts/demo.sh` | Normal operation, load imbalance, server failure, server recovery, agreed fault |
| `scripts/experiments.sh` | The measurement campaigns (`quick` or `full`) |
| `scripts/plot.py` | Figures from the experiment results (and `figures/key_numbers.md`) |
| `scripts/plot_demo.py` | One figure per demonstration scenario from `scripts/demo.sh` |
| `tools/campaign.sh`, `tools/study.sh` | The full campaign and the parameter studies on the emulated machines |
| `tools/restart_campaign.sh`, `tools/after_campaign.sh`, `tools/rewait.sh` | Start the campaign again from the verified copy; run the newer studies when it ends; replace the waiting script |
| `tools/progress.sh` | Where a running campaign is: experiment, runs done, failed runs |
| `tools/analyse.sh`, `tools/inspect_runs.py`, `tools/fetch_results.sh` | Summaries, checks and figures for a finished campaign; the longest gaps of a run and what was open across them; copying results to Windows |
| `tools/overview/build.py` | Builds `docs/RescueMesh-Phase1-overview.pdf` (system, decisions, results, status, testing on six machines) from the results |
| `tools/try_transfer.sh`, `tools/try_new.sh` | A quick look at leadership transfer and at the newer measurements on a local cluster |
| `tools/verify_run.py` | Recompute a run's reported numbers from its raw request log |
| `tools/selfcheck.sh`, `tools/mutation_check.py` | Tests plus a measurement check on Linux; proof that each test fails without its fix |
| `tools/summ.py`, `tools/study_summ.py`, `tools/events.py` | Summaries of results and of the nodes' event logs |

## Examples

Small programs that show one part each. Run them with `cargo run --release --example NAME`; none
needs a cluster started beforehand, and each takes a few seconds.

| Example | What it shows |
|---|---|
| `quickstart` | Three peers in one process over loopback TCP: offer resources, report an incident, read the plan, retry the same request, query its status, see the work spread |
| `failover` | The coordinator goes silent under load: new coordinator, reassignment, every request answered once, the peer returns and catches up |
| `worker_election` | No cluster: cost of a bid, the bucketed tie rule, the two baselines, and how replicas re-check a winner |
| `conflicting_claims` | No cluster: the state machine alone. Two plans claim one resource, a late result from a replaced worker, a command applied twice, lease expiry by version |
| `planner` | No cluster: one plan in detail, the effect of hazards, and planner effort against time |
| `raft_in_memory` | Three Raft cores in one loop with a made-up clock and network: election, commit, a cut-off coordinator, pre-vote on its return |
| `election_baselines` | Classic Bully and the Chang-Roberts ring from the survey against Raft, in simulation: messages and time to replace a failed leader, and what Bully does when the old leader returns or is only slow |

## Architecture

```
 users (rm-load)                       cloud peers (rm-node x3)
 ┌──────────────┐  multicast request   ┌─────────────────────────────────────┐
 │ client       │ ───────────────────▶ │ net: framing, reconnect, silent gate │
 │ middleware   │ ◀─────────────────── │ node: one event loop                 │
 │ retry, dedup │   first reply wins   │  ├─ bidding   (worker election, N1)  │
 └──────────────┘                      │  ├─ raft      (coordinator, N2)      │
                                       │  ├─ sm        (replicated state)     │
                                       │  └─ planner pool (OS threads)        │
                                       └─────────────────────────────────────┘
```

Source layout, with the Phase 1 role (A to F) that owns each part. Who holds which role is in the team's
work-distribution document, which is not part of this repository:

| Module | Role | Contents |
|---|---|---|
| `src/net.rs`, `src/types.rs`, `src/util.rs` | A | Transport (messages are encoded on each link's own task), message types, clocks, PRNG |
| `src/raft/mod.rs` | B | Election, terms, votes, pre-vote, check-quorum, read index |
| `src/raft/storage.rs`, replication in `src/raft/mod.rs` | C | Log replication with a per-peer window, durable storage, snapshots, catch-up |
| `src/sm.rs`, `src/planner.rs` | D | Replicated state machine, response planner |
| `src/select.rs`, `src/loadmon.rs` | E | Cost function, tie rule, baselines, load measurements |
| `src/client.rs`, `src/stats.rs`, `src/bin/rm-load.rs` | F | Client middleware, workload, statistics |
| `src/node.rs` | all | The event loop that connects the parts; keep-alive traffic is handled before load |
| `src/baseline.rs` | B | Bully and ring elections from the survey, in simulation, for comparison only; not used by the node |

### Request path

1. The client middleware gives the request a stable ID and multicasts it to all three peers.
2. **Worker election.** Each eligible peer sends `BID(request, attempt, round, node, cost, sampleVersion, nonce)`
   to the others. When a peer holds every expected bid (or its bid window closes) it computes the winner:
   lowest `(cost bucket, nonce, node id)`.
3. Only the peer that believes it won proposes `AssignIfUnassigned`, attaching the bids as evidence.
   The command is ordered by Raft. Every replica re-checks the evidence when applying it; the first valid
   assignment to commit wins and later ones are no-ops.
4. The winner computes the response plan on its planner pool against a fresh snapshot of replicated state.
5. It proposes `CompleteIfCurrent(request, attempt, plan)`. The plan is accepted only if the attempt is
   still current and every resource it claims is unchanged since the snapshot. Accepting it leases the resources.
6. Peers that hold a waiting client connection reply. The client uses the first reply and counts the rest.

### Failure path

- A silent peer is suspected by the coordinator after `suspect-ms` without an acknowledgement, and
  `MarkIneligible` is committed. A suspicion can be wrong; a wrongly suspected peer just asks to be let back in.
- Open requests held by that peer are offered again: a new bid round for `attempt + 1`, then `ReassignIfCurrent`.
- If the silent peer was the coordinator, Raft elects another (randomized timeouts, pre-vote, majority of two).
- Work that stays assigned for longer than `work_timeout_ms` although its worker looks alive is offered again
  too. Only the coordinator notices, so it tells the others: under metric bidding with its own bid, or with
  `CallForBids` when it cannot bid (the work is its own); under the baselines it proposes `Reassign` for the
  computed winner.
- The old worker may still finish. Its `CompleteIfCurrent` names the old attempt and is rejected as stale,
  so each request has exactly one accepted completion.
- A returning peer catches up from the coordinator (log entries, or a snapshot if it is too far behind).
  Catch-up is paced: at most two batches beyond what the peer has acknowledged. While it catches up, the
  peer drops client requests and bids (the other two hold the same requests).
  It may bid again only after it has applied everything the coordinator had committed, and `MarkEligible` commits.
- Under overload a node handles Raft messages, pings and disk reports before client requests, bids and
  forwarded commands, so a busy node is slow for clients but does not look dead to its peers.

## Protocols and message formats

All messages are `bincode`-encoded Rust enums in a `[u32 length][payload]` frame over TCP.
They are defined in `src/types.rs` (`Frame`, `PeerMsg`, `ClientMsg`, `NodeReply`, `Command`) and
`src/raft/mod.rs` (`RaftMsg`).

| Peer message | Purpose |
|---|---|
| `Raft(...)` | Pre-vote, vote, append (also the heartbeat), snapshot, and their answers; `TimeoutNow` for a leadership transfer |
| `Bid` | One peer's cost for one attempt at one request; the first bid also announces the round |
| `CallForBids` | The coordinator announces a round for overdue work in which it has no bid of its own |
| `Forward` | A command sent to the coordinator for ordering |
| `Ping` / `Pong` | Round-trip time and reliability measurements for the bid |

| Timer | Default | Flag |
|---|---|---|
| Election timeout | random in 150–300 ms | `--election-min`, `--election-max` |
| Coordinator heartbeat | 50 ms | `--heartbeat` |
| Suspicion of a peer | 400 ms without acknowledgement | `--suspect-ms` |
| Bid window | 20 ms | `--bid-window` |
| Assignment not committed, bid again | 250 ms | `--assign-timeout` |
| Unapplied command re-sent | every 150 ms, 40 times | — |
| Work not completed, reassign | 5 s, on the coordinator's own clock | shared config `work_timeout_ms` |
| Client re-send | 1 s, doubling to 4 s, 60 s deadline | `rm-load --timeout-ms` |
| Resource lease | 1 s, on the coordinator's own clock | shared config `lease_ms` |
| Catch-up window | 2 batches of 512 entries beyond the acknowledged position | — |
| Snapshot | every 20,000 entries, plus a tenth per node ID so peers do not all snapshot at once | `--snapshot-every` |
| Request records kept for duplicate detection | 60 s | shared config `retain_ms` |

**Duplicates and retries.** Peer links are lossy by design (messages to an unreachable peer are dropped,
not queued). Everything that must survive loss is retried by its originator, and every replicated command
is conditional, so applying it twice is harmless:

| Command | Condition |
|---|---|
| `Assign` | request has no record yet; evidence shows the named worker won, and was produced under the policy, configuration version and bucket width in force |
| `Reassign` | `old_attempt` is current, request not completed, new worker differs and won |
| `Complete` | attempt is current, request not completed, every claimed resource version matches and is unleased |
| `ExpireLeases` | per resource: version unchanged since the expiry was proposed |
| `OfferResource` | request ID not seen before |
| `MarkEligible` / `MarkIneligible` | idempotent set operations |
| `FaultInject` | no fault pending and all peers eligible |
| `SetConfig` | version greater than the current one, and the settings are usable (`SharedConfig::validate`) |

**Shared configuration** (policy, cost weights, normalization limits, bucket width, lease time, planner
effort, fault period) lives in replicated state and changes through `SetConfig`, so all peers switch at the
same log position. Change it with `rm-ctl config ...`.

## Library code and our code

| Provided by a library | Written for this project |
|---|---|
| TCP sockets, timers, task scheduling (`tokio`) | Framing, reconnection, lossy peer links, silent mode, message accounting |
| Byte encoding (`serde`, `bincode`), JSON output (`serde_json`) | All message and command formats |
| | Raft: election, pre-vote, check-quorum, replication, flow control, commit, read index, snapshots |
| | Durable log format, checksums, torn-write recovery, log writer thread |
| | Worker election: cost function, bidding rounds, tie rule, baselines |
| | Replicated state machine, leases, idempotent commands |
| | Planner: Dijkstra, Hungarian matching, scenario voting |
| | Client middleware, workload generator, statistics, PRNG, argument parsing |

No consensus, RPC, load-balancing or statistics library is used. On Windows only, `windows-sys` supplies
the two system calls that read CPU time.

## Running on the six demo machines

The full procedure (network, clocks, choosing the planner effort, the demo, the experiments, Windows
lab machines, troubleshooting) is `docs/physical-testing.md`, also section 9 of the overview PDF. In short, from
one client machine with SSH access to the three cloud machines:

```bash
export CLOUD_HOSTS=you@10.0.0.1,you@10.0.0.2,you@10.0.0.3   # node 1, 2, 3 in order
export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001
export CLUSTER=scripts/ssh-cluster.sh MANAGED=1
scripts/ssh-cluster.sh deploy && scripts/ssh-cluster.sh clocks && scripts/ssh-cluster.sh start
scripts/demo.sh                      # or: RUNS=30 scripts/experiments.sh full imbalance
```

`ssh-cluster.sh` has the same commands as `cluster.sh` and `sim6.sh`, so the demo and experiment scripts
run unchanged. It has been tried against stand-in machines on one host, not yet on real ones.

By hand instead, on each of the three cloud machines (same `--cluster` string everywhere):

```bash
rm-node --id 1 --cluster 1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001 --data /var/tmp/rm --system-cpu
```

On each of the three client machines:

```bash
rm-load --nodes 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 run --users 200 --duration 60 --label clientA
```

The scripts accept the same node list: `NODES=10.0.0.1:7001,... scripts/demo.sh`.
`--system-cpu` makes the CPU term in the bid reflect the whole machine, which is what you want when each
peer has its own machine. The default (this process only) is for running three peers on one machine.

## Control and observation

```bash
rm-ctl status                               # role, term, commit, queue, cost, eligibility, work counts
rm-ctl check                                # replicas hold identical state (compares fingerprints)
rm-ctl json                                 # every counter, as JSON
rm-ctl silence --node 2 --ms 15000          # node 2 ignores all traffic for 15 s
rm-ctl slow --node 3 --delay-ms 60 --ms 20000   # node 3 becomes a slow worker
rm-ctl burn --node 1 --threads 4 --ms 20000     # CPU load on node 1
rm-ctl fault                                # peers agree on a random victim and duration (up to 20 s)
rm-ctl transfer --to 2                      # the coordinator hands its role to node 2: a planned change, no failure
rm-ctl chaos --drop 5 --dup 5 --ms 20000    # every node drops 5% of its peer messages and sends 5% twice, for 20 s
rm-ctl config --fault-period 30000          # do that automatically every 30 s
rm-ctl config --policy static               # metric | static | random
rm-ctl config --effort 600                  # make each plan more expensive
```

Each node writes a JSON-lines event log to `<data>/events.jsonl`: elections, coordinator changes,
suspicions, silence, recovery (with time, entries replayed and requests dropped meanwhile), reassignments,
snapshots, slow disk syncs, slow loop iterations, and `backlog` when more than 2,000 events are waiting.
`python3 tools/events.py <data>` prints the merged logs around the end of the last silence.

`silence` and `status` use a control channel that still works while a node is silent, so that a
simulated failure can be observed. Peer and client traffic is dropped in both directions.

## Emulating the six machines on one host

```bash
sudo scripts/sim6.sh start                 # 3 cloud nodes in namespaces c1-c3 (10.10.0.1-3), clients u1-u3
export NODES=10.10.0.1:7001,10.10.0.2:7001,10.10.0.3:7001 MANAGED=1 CLUSTER=scripts/sim6.sh
export RM_DATA=data-sim LOAD_PREFIX="scripts/sim6.sh run u1" CLIENT_CORES=6
scripts/demo.sh                      # the demonstration scenarios across the emulated machines
scripts/experiments.sh quick         # or: tools/campaign.sh (the full campaign), tools/study.sh (parameter studies)
```

Each machine has its own network stack, address, data directory and CPU cores, and links have a constant
0.2 ms delay. `SKEW_c1=+10` shifts one machine's clock if `faketime` is installed. Not emulated: separate
disks and memory, and per-machine `/proc/stat` (so run without `--system-cpu` here). `tools/campaign.sh`
and `tools/study.sh` read these variables from `/root/env6.sh`; create that file with the two `export`
lines above and `cd` to the repository.

## Experiments

```bash
scripts/experiments.sh quick        # a few minutes; verifies the pipeline
scripts/experiments.sh full         # 30 runs x ~10,000 requests per configuration
python3 scripts/plot.py results/full
```

| Experiment | Question |
|---|---|
| `scale` | Throughput and latency (mean, p50, p95, p99) against users, per policy; bid overhead |
| `imbalance` | With one slow peer, does each policy move work away from it? |
| `cpuload` | The same with real CPU load on one peer (busy threads on its cores) instead of an added delay |
| `failure` | Coordinator silent for 2–20 s: interruption, latency during the fault, reassignments, recovery time |
| `periodic` | The peers themselves agree on a victim every 30 s (silent up to 20 s): the project's own failure model |
| `prevote` | Election churn with and without pre-vote and check-quorum |
| `durability` | Cost of fsync |

Per run: `requests.csv` (every request), `timeline.csv` (per second, per worker), `summary.json`,
`nodes_after.json`. Per experiment: `runs.csv` (one line per run) and `aggregate.csv` (mean and 95%
confidence interval per configuration, each run counted as one sample). Runs use recorded seeds.

How to read `runs.csv`:
- `failed` counts every request that started in the measured window and was never answered;
  `answered_late` counts those answered only after the window closed (about one per user is normal).
- `max_gap_ms` is the longest time without a completed request, from the start of the injected fault
  (or over the whole window if none was injected) to the end of the window.
- A request counts as "during the fault" if it was open at any moment of it.
- `recovery_ms` and `recovery_entries` are valid only where `recovered` is 1.
- `coordinator_gap_ms` is the longest time a peer that stayed up was without a coordinator, on its own
  clock (it does not include the time to notice a failure; a node does not count its own silence). `bid_age_ms` is the mean time from a winning
  bid to the start of its work.
- `first_reassigned_done_ms` is the time from the start of the fault to the first answer for a request
  that was open then and had to be given to another worker (0 if none was).
- `cpu_cores` is the CPU the three nodes used during the measured window; `rss_mb` the largest resident
  memory of a node at the end (Linux only). `queue_spread` needs `--sample-ms`, which also writes
  `nodes_timeline.csv` (queue, CPU, memory, log size and retained records of every node over time).
- `chaos_dropped` and `chaos_duplicated` count peer messages lost and doubled on purpose (`--chaos-drop`, `--chaos-dup`).
- `consistent` is the comparison of state fingerprints after the run; `consistent_nodes` says how many
  nodes were compared.
- Compare throughput only between runs with similar `fsync_ms`.

`python3 tools/verify_run.py --all results/<dir>` recomputes the main numbers from `requests.csv`.

## Tests

```bash
cargo test --release --lib           # protocol and component tests
cargo test --release --test cluster  # three real nodes over loopback TCP
python tools/mutation_check.py       # remove each fix in turn; its test must fail (29 mutations, several minutes)
```

- `raft::tests` runs Raft on a simulated network with virtual time: delay, loss, silent nodes, restarts,
  snapshots, and disks that lose unsynced data on restart. It checks one leader per term, identical applied
  prefixes on all nodes, and convergence after the faults stop.
- `sm::tests` covers each conditional command, including a deliberate conflict (two plans claiming one
  resource), and two property tests over random command streams: replicas that apply the same log hold the
  same state, and applying any command twice changes nothing more.
- `tests/cluster.rs` covers the end-to-end scenarios: agreement between replicas, idempotent retry,
  coordinator failure under load, reassignment with one accepted completion, agreed fault injection lasting
  the agreed time, periodic agreed faults under load, restoring a node from a snapshot, load-aware
  selection avoiding a slow peer, overdue work moving to another peer (under a baseline policy, and when
  the overdue work is the coordinator's own), loss of a majority, a planned hand-over of the coordinator role,
  and peer links that lose and duplicate a tenth of the messages.
- `docs/verification.md` lists every claim with the test or measurement behind it, and what has none.

## Limitations

- Three fixed peers; no membership change. Progress needs two of them.
- The coordinator orders every command, so it is a throughput ceiling. Election of the worker is per
  request; election of the coordinator is amortized.
- A worker that is replaced may still finish its plan. The result is rejected, so the cost is wasted CPU, not inconsistency.
- "Communication delay" in the bid is round-trip time between peers, not to the originating client.
- A snapshot is sent as one message.
- With `--no-fsync`, an operating-system crash can lose acknowledged entries. Raft assumes that never
  happens. The leader now repairs such a node so it rejoins, but a committed entry may then exist on
  fewer than a majority, so do not rely on `--no-fsync` where power can fail.
- Work timeouts, lease expiry and fault duration are measured on the deciding node's own clock. Retention
  of completed requests (60 s) and the lifetimes of incidents and offers still compare clocks of different
  machines, so clocks should agree to within seconds.
- The control channel has no authentication: anyone who can reach a node's port can silence it or change
  the shared configuration. Peer messages are not authenticated either.
- Latency is measured with closed-loop users, so a stall delays the next request instead of piling requests up.
- Leases here are the cloud's reservations of resources for plans. Client-side claiming, discovery,
  P2P exchange and offline reconciliation are Phase 2.

## Credits

Design follows the team's Phase 0 survey (metric bidding for worker selection, Raft for coordination).
Raft is implemented from Ongaro and Ousterhout's description; pre-vote and check-quorum follow Ongaro's
dissertation and the etcd behaviour described by Jensen et al. Code was written with AI assistance
(Claude, Anthropic) as the project description permits; the team is responsible for understanding and
defending every part of it.
