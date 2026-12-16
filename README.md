# RescueMesh — integrated cloud and P2P submission

A three-peer cloud for simulated smart-campus emergency coordination (CSCE 4411, Fall 2026).
The cloud elects workers, maintains incident state and publishes a replicated presence directory.
Clients use the directory to exchange incident plans and resource offers over TCP. Resource owners
grant leases directly. Offline clients reconcile their logged actions when they reconnect.

The [integrated report](docs/report/rescuemesh.pdf) covers design, experiments, limitations and the six roles.
Its [LaTeX source](docs/report/rescuemesh.tex) builds with XeLaTeX from `docs/report/`.
The [course requirements audit](testing/submission-audit.md) maps the course PDF to implementation and evidence.
Run `cargo build --release`, then `scripts/test-all.sh phase2`. The [test index](testing/README.md) documents
the six-PC lab command. Lab output is under `results/lab/<run>/`.

For direct resource exchange use demo scenario 1 or `rm-load run` with directory mode,
`--p2p tcp --peers 10 --peer-zones 1 --peer-mix 40,30,0,0,30`. The fifth weight enables
advertisements. The summary counts advertisements sent, received and successful leases from P2P offers.

Educational system only. All incidents, zones and resources are synthetic.

**There is no coordinator.** The three peers order every command through a *shared log*: each
position (slot) of the log is decided by its own single-decree Paxos instance among the three peers,
and any peer may propose. The course requires that no peer act as a coordinator or leader of any
kind (design log D73). The earlier design, with a Raft coordinator, is kept at the git tag
`raft-final` and compared with this one in `docs/raft-vs-shared-log.md`.

**In directory mode the worker is chosen without the log** (branch `direct-bidding`, design log
D84-D94): the cheapest bidder starts planning at once, sends its plan straight to the client, and the
client's middleware takes the first plan that arrives and tells every server. The shared log only
records what happened, for a server that returns from a failure. The build with the log in the
request path is kept at the tag `log-in-path`; the comparison is in `docs/direct-bidding-measurements.md`.

## Quick start

For the interactive local website, run `python dashboard/launcher.py` (or double-click
`dashboard/start.cmd`). Open `http://127.0.0.1:8765` to manage client workloads, cloud-peer faults,
repeated experiments, and result charts. See [the dashboard guide](dashboard/README.md).

Flow Studio now includes directed component animations, cinema view and editable
beat pacing. See its [review rubric and iteration evidence](docs/animation-review-2026-11-03/iterations.md).
The [test results index](docs/testing-results.md) links test code, physical reports
and downloadable raw evidence. A fresh [eight-hour campaign](docs/physical-audit-2026-11-04/autonomous-8h/README.md)
has an **08:16:48–16:16:48 Cairo workload window on 4 November**, with independent
minute health checks and recorded hourly checkpoints. Failed stress requests
remain findings; verified load-only findings can continue after raw arithmetic,
convergence and acknowledgement checks. Safety and evidence errors still stop
the run. All 50 harness regressions pass in GitHub CI.
The [fixed-rate overload follow-up](docs/physical-audit-2026-11-04/openloop/README.md)
automatically follows that campaign and its audits. It schedules **45 fresh-cluster
trials** at **1k, 2k, 5k, 10k and 20k aggregate RPC starts/s**, across Raft, Paxos
and Direct with three repetitions. Each uses a 20-second target pulse and
120-second recovery probes. The [method and generator validation](docs/physical-openloop.md)
separate generated traffic, completions, timeouts, generator misses and
unobservable explicit server rejections. Actual coverage and findings are
published automatically in the linked report.
The [12-hour campaign](docs/physical-audit-2026-11-04/autonomous-12h/README.md)
stopped at **01:10:44 Cairo on 4 November**: 42 trials passed and a Paxos stress
trial recorded three failed requests. Its failed records, 43 independent analyses
and 136 clean retained-store audits are published; the 12-hour window and planned
one-hour soaks were not completed.
The [24-hour attempt](docs/physical-audit-2026-11-03/autonomous-24h/README.md)
stopped early after 29 passing trials and one Raft snapshot-harness error; its
failed case and incomplete coverage remain explicit.
The snapshot harness is now repaired: the [focused replacement](docs/physical-audit-2026-11-03/focused-30m/README.md)
passed **30/30 physical trials in 24m 15.7s**, including all three methods'
snapshot recovery, stress, crash/quorum recovery, partitions and full restart.
All 30 independent analyses and 90 stopped-store replays pass; the harness
regression suite runs automatically in GitHub CI.

The [completed local dashboard evaluation](docs/dashboard-audit-2026-10-20/report.md) (of the Raft build, tag `raft-final`) records
702 verified controlled runs, 9,978,139 measured operations and 90 dedicated protocol trials.
No request failed or replica divergence was observed. The report includes load scaling,
resource fulfillment, retention, unsuccessful transfers, the election fix and its focused retest.
Three processes on one PC do not replace physical-machine or Phase 2 testing.

The [2026-11-03 six-PC campaign](docs/physical-audit-2026-11-03/report.md) compares the Raft build,
the Paxos cloud path and direct directory bidding on three cloud PCs and three client PCs.
Its [procedure](docs/physical-campaign.md) retains raw requests, injected conditions and stopped
node storage. The dashboard’s **How it works** page (`/#flow`) traces the middleware, Incident
Processing and Coordination service, process IPC, worker pool, resource owners and recovery.

```bash
cargo build --release
cargo test --release            # unit and end-to-end checks
cargo run --release --example quickstart   # three peers in one process, one incident, its plan

scripts/cluster.sh start        # three nodes on 127.0.0.1:7001-7003
target/release/rm-ctl status
target/release/rm-load run --users 16 --duration 10
scripts/demo.sh                 # the Phase 1 demonstration scenarios
scripts/cluster.sh stop
scripts/demo-direct.sh          # the six scenarios in directory mode, without the log in the request path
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
| `rm-load` | Workload generator and experiment runner (many simulated users per process); `--peers N` adds the Phase 2 workload (D152) on `--peer-threads K` threads (D164), `rm-load crash` shows a client that crashes before `Take` (D150) |
| `rm-ctl`  | Inspect the cluster, inject faults and load, change shared configuration |
| `rm-dashboard-bridge` | JSON interface used by the local dashboard for existing client and admin operations |
| `rm-audit-log` | Read-only replay and completion-precondition audit of a stopped peer's retained log |
| `rm-dirbench` | The directory's measurements: query time, convergence, recovery after a silence, heartbeat cost, direct claims |

| Script | Purpose |
|---|---|
| `scripts/cluster.sh` | Start, stop, restart or wipe a local three-node cluster |
| `scripts/sim6.sh` | The same on six emulated machines (network namespaces) |
| `scripts/ssh-cluster.sh` | The same on three real cloud machines, over SSH; also deploys, compares clocks, collects event logs |
| `scripts/demo.sh` | Normal operation, load imbalance, server failure, server recovery, agreed fault |
| `scripts/demo-direct.sh` | The six demonstration scenarios in directory mode: normal operation, load imbalance, server failure, server recovery, peer discovery, scale and stress |
| `scripts/demo-phase2.sh` | The Phase 2 demonstration: one scenario per role (D154, D161) |
| `scripts/lab-all.sh` | Every Phase 2 test on the six lab PCs, from a laptop (`--dry-run` first) |
| `scripts/election-lab.sh` | Election duration and queues, the agreed periodic faults with peers, and both demonstrations, on one machine or the lab PCs (D161) |
| `scripts/overload-lab.sh` | Offered load beyond capacity on an independent schedule, with probes before and after; one machine (`LOCAL=1`) or the lab PCs (D162) |
| `scripts/netem-lab.sh` | Real packet loss, delay, cuts, splits, kills and a random mix between four Docker containers, without root (D167) |
| `scripts/link-lab.sh` | Loss, delay and cuts with `tc` on the lab PCs' own network; needs passwordless `sudo` for `tc` on the server PCs (D175) |
| `scripts/failover-ids.sh` | The agreed random faults under load; each request an outage interrupted, by ID, and the plan it was answered with (D174) |
| `scripts/experiments.sh` | The measurement campaigns (`quick` or `full`) |
| `scripts/plot.py` | Figures from the experiment results (and `figures/key_numbers.md`) |
| `scripts/plot_demo.py` | One figure per demonstration scenario from `scripts/demo.sh` |
| `tools/campaign.sh`, `tools/study.sh` | The full campaign and the parameter studies on the emulated machines |
| `tools/restart_campaign.sh`, `tools/after_campaign.sh`, `tools/rewait.sh` | Start the campaign again from the verified copy; run the newer studies when it ends; replace the waiting script |
| `tools/progress.sh` | Where a running campaign is: experiment, runs done, failed runs |
| `tools/analyse.sh`, `tools/inspect_runs.py`, `tools/fetch_results.sh` | Summaries, checks and figures for a finished campaign; the longest gaps of a run and what was open across them; copying results to Windows |
| `tools/overview/build.py` | Builds `docs/RescueMesh-Phase1-overview.pdf` (system, decisions, results, status, testing on six machines) from the results |
| `tools/try_new.sh` | A quick look at the newer measurements on a local cluster |
| `tools/compare.sh`, `tools/compare_summ.py` | Raft (tag `raft-final`) against the shared log: same machine, same harness; Markdown tables |
| `tools/dir_measure.sh` | The directory's measurements in quick mode, and incident service before and after it (`docs/directory-measurements.md`) |
| `tools/direct_compare.sh`, `tools/direct_summ.py` | The log in the request path (tag `log-in-path`) against recording in the background against no recording, alternating run by run; Markdown tables (`docs/direct-bidding-measurements.md`) |
| `tools/verify_run.py` | Recompute a run's reported numbers from its raw request log |
| `tools/p2_campaign.sh`, `tools/p2_check.py`, `tools/p2_summary.py`, `tools/p2_figures.py` | The Phase 2 campaign, each run checked against its raw data, the report and its figures (D153, `docs/p2-campaign.md`) |
| `tools/selfcheck.sh`, `tools/mutation_check.py` | Tests plus a measurement check on Linux; proof that each test fails without its fix |
| `tools/summ.py`, `tools/study_summ.py`, `tools/events.py` | Summaries of results and of the nodes' event logs |

## Examples

Small programs that show one part each. Run them with `cargo run --release --example NAME`; none
needs a cluster started beforehand, and each takes a few seconds.

| Example | What it shows |
|---|---|
| `quickstart` | Three peers in one process over loopback TCP: offer resources, report an incident, read the plan, retry the same request, query its status, see the work spread |
| `failover` | The busiest peer goes silent under load: nothing has to be elected, its work is reassigned, every request is answered once, the peer returns and catches up |
| `shared_log_in_memory` | Three shared-log cores in one loop with a made-up clock and network: a collision on a slot, a silent peer, catch-up, a gap filled |
| `directory_in_memory` | Three directory copies and a few clients with a made-up clock and network: registration, a lost update repaired by the next heartbeat, reordering, queries, two claimers for one resource, expiry, a returning copy |
| `worker_election` | No cluster: cost of a bid, the bucketed tie rule, the two baselines, and how replicas re-check a winner |
| `conflicting_claims` | No cluster: the state machine alone. Two plans claim one resource, a late result from a replaced worker, a command applied twice, lease expiry by version |
| `planner` | No cluster: one plan in detail, the effect of hazards, and planner effort against time |
| `raft_in_memory` | The earlier design, kept for comparison: three Raft cores in one loop: election, commit, a cut-off coordinator, pre-vote on its return |
| `election_baselines` | Classic Bully and the Chang-Roberts ring from the survey against Raft, in simulation: messages and time to replace a failed leader, and what Bully does when the old leader returns or is only slow |

## Architecture

```
 users (rm-load)                       cloud peers (rm-node x3)
 ┌──────────────┐  multicast request   ┌─────────────────────────────────────┐
 │ client       │ ───────────────────▶ │ net: framing, reconnect, silent gate │
 │ middleware   │ ◀─────────────────── │ node: one event loop                 │
 │ retry, dedup │   first reply wins   │  ├─ bidding   (worker election, N1)  │
 └──────────────┘                      │  ├─ paxos     (shared log, N2)       │
   │ own row, heartbeat, queries       │  ├─ sm        (replicated state)     │
   └─────────────────────────────────▶ │  ├─ directory (a full copy, memory)  │
                                       │  └─ planner pool (OS threads)        │
 resource clients (rm-load)            └─────────────────────────────────────┘
 ┌──────────────┐  own row, heartbeat ──▶ all three peers         │
 │ owner's row  │ ◀──── claim, release ─────────────────────────────┘ the worker peer
 │ claim table  │ ───── granted, refused ──────────────────────────▶  (or a user client)
 └──────────────┘
```

The directory (design log D77-D83, `docs/directory-design.md`) says who is online, where, what they
can do or provide, and where to reach them. Each peer keeps a full copy in memory; the copies stay the
same without the log, because only a client writes its own row and every peer keeps the highest
version it has heard. A resource is used by claiming it from the resource itself, which grants one
request at a time.

Source layout, with the Phase 1 role (A to F) that owns each part. Who holds which role is in the team's
work-distribution document, which is not part of this repository:

| Module | Role | Contents |
|---|---|---|
| `src/net.rs`, `src/types.rs`, `src/util.rs` | A | Transport (messages are encoded on each link's own task), message types, clocks, PRNG |
| `src/paxos/mod.rs` | B | The shared log: per-slot Paxos (acceptor, proposer, learner), gap filling, readiness, lost disk |
| `src/paxos/storage.rs`, catch-up in `src/paxos/mod.rs` | C | Durable promises, accepted values and chosen slots; snapshots; paced catch-up |
| `src/sm.rs`, `src/planner.rs` | D | Replicated state machine, response planner |
| `src/select.rs`, `src/loadmon.rs` | E | Cost function, tie rule, baselines, load measurements |
| `src/client.rs`, `src/stats.rs`, `src/bin/rm-load.rs` | F | Client middleware, workload, statistics |
| `src/node.rs` | all | The event loop that connects the parts; keep-alive traffic is handled before load |
| `src/baseline.rs` | B | Bully and ring elections from the survey, in simulation, for comparison only; not used by the node |
| `src/raft/` | B, C | Raft, the earlier design: kept for comparison only; not used by the node |
| `src/directory/` | Phase 2 | The directory copy, a client's own row, claims decided by the resource (no I/O), and their TCP links (`net.rs`) |

### Request path

1. The client middleware gives the request a stable ID and multicasts it to all three peers.
2. **Worker election.** Each eligible peer sends `BID(request, attempt, round, node, cost, sampleVersion, nonce)`
   to the others. When a peer holds every expected bid (or its bid window closes) it computes the winner:
   lowest `(cost bucket, nonce, node id)`.
3. Only the peer that believes it won proposes `AssignIfUnassigned`, attaching the bids as evidence.
   The command goes into the shared log: the peer runs Paxos for the next empty slot (two round trips to
   a majority). Every replica re-checks the evidence when applying it; the first valid assignment in the
   log wins and later ones are no-ops.
4. The winner computes the response plan on its planner pool against a fresh snapshot of replicated state.
5. It proposes `CompleteIfCurrent(request, attempt, plan)`. The plan is accepted only if the attempt is
   still current and every resource it claims is unchanged since the snapshot. Accepting it leases the resources.
6. Peers that hold a waiting client connection reply. The client uses the first reply and counts the rest.

**Directory mode** (`rm-node --resources directory`; the default is `cloud`, the steps above). Nothing
in the request path waits for the shared log (design log D84-D92):

1. The client middleware multicasts the request, as above.
2. **Bidding.** Each server that received it bids, as above, but the candidates are its own list of
   working servers: itself, and each peer it does not suspect that has said it is ready (a flag in
   `Alive`). A bid also names the server the attempt leaves out. A server decides when it holds every
   candidate's bid, or after the 20 ms window.
3. **The winner starts planning at once.** No `Assign`: the server that decides it is the cheapest
   enqueues the plan. The others keep listening: a bid that arrives after the decision makes each
   compute the winner again, and a planning server that is no longer the winner stops (its queued
   or running plan is cancelled and its claims released), unless its plan is already out.
4. The winner plans from its copy of the directory: every resource whose owner shows it free, minus
   those it is claiming or holds and those refused to this request.
5. It claims each resource of the plan from its owner. Once every claim is granted, with at least
   500 ms of the leases left, it sends the plan **straight to the client**. After a refusal it releases
   the rest and plans again without that resource.
6. **The client takes the first plan that arrives**, and before handing it to the application sends
   `Take` to all three servers (re-sent until each acknowledges). The taken worker keeps its leases;
   every other server stops and releases. A later plan is answered with `NotTaken`. A server that
   already knows the outcome answers a bid for it with `AlreadyTaken`.
7. The log records `Started` and `Taken` in the background (`rm-node --record background`, the
   default; `--record off` records neither), so that a returning server can catch up.

### Failure path

- Every peer sends `Alive` to the others every 50 ms. A ready peer that hears nothing from an eligible peer
  for `suspect-ms` proposes `MarkIneligible`; both other peers may, and the second copy is a duplicate.
  A suspicion can be wrong; a wrongly suspected peer just asks to be let back in.
- Open requests held by that peer are offered again: a new bid round for `attempt + 1`, then `ReassignIfCurrent`.
- Nothing has to be elected: the two remaining peers are a majority and keep choosing slots. A slot that a
  dead proposer left half-decided (a *gap*) is first fetched from a peer that has it, and after 150 ms (plus
  50 ms per node ID) re-run with a no-op; Paxos makes the re-run finish any value that may have been chosen.
- Work that stays assigned for longer than `work_timeout_ms` although its worker looks alive is offered again
  too: every eligible peer except the worker opens the round on its own clock; under the baselines each
  proposes `Reassign` for the computed winner (a second copy is stale).
- The old worker may still finish. Its `CompleteIfCurrent` names the old attempt and is rejected as stale,
  so each request has exactly one accepted completion.
- A returning peer catches up from the `Alive` of the others: chosen slots, or a snapshot if it is too far
  behind. Catch-up is paced: at most two batches beyond what the peer has acknowledged. It is *ready* once it
  has applied what the first peer it heard from had chosen; until then it votes but proposes nothing of its
  own, bids on nothing and answers no reads, and it drops client requests and bids (the others hold them).
  Then `MarkEligible`, then bidding again.
- A node whose queue is full says so to the others (`NoBid`) and refuses a request that no server has room
  for (`Busy`, with a time to wait); the last room is kept for critical incidents (severity 4 and 5). The
  middleware asks again (`OnBusy::Retry`, the default) or tells the application (`OnBusy::Fail`;
  `rm-openloop --on-busy fail`). Directory mode only; `rm-node --overload reject|decline|silent` (D162).
- Frames from outside the cluster, in another server's name, or naming a worker outside it are ignored (D166).
- Under overload a node handles the shared log, `Alive`, pings and disk reports before client requests and
  bids, so a busy node is slow for clients but does not look dead to its peers.

**Directory mode** (D88): nothing is agreed. A server that has not heard from a peer for 400 ms suspects
it on its own, stops counting it as a candidate, and bids again, as attempt + 1 leaving it out, every
request it believes that peer was working on and whose outcome it does not know. A peer that has not
suspected it yet joins (the bid names the server left out). If the suspected server was alive after
all, it keeps planning; the client takes whichever plan arrives first, so a wrong suspicion costs
duplicate work only. Work another server won that is not confirmed within 5 s (on this server's
clock; 10, 20, 40 s for later attempts) is bid again without it. A returning server catches up from the log, which tells it every
outcome it missed, and is a candidate again once it says it is ready. `MarkIneligible` and
`MarkEligible` are still written to the log, as records. Owners never let a later attempt, or another
server on the same attempt, take or share an item a claim holds (D89, D93), so a plan the client took
keeps its resources until its leases end.
- In directory mode only `Alive` and catch-up stay ahead of the load; the Paxos phases wait behind
  bids, client requests and finished plans, because nothing in the request path waits for them.

## Protocols and message formats

All messages are `bincode`-encoded Rust enums in a `[u32 length][payload]` frame over TCP.
They are defined in `src/types.rs` (`Frame`, `PeerMsg`, `ClientMsg`, `NodeReply`, `Command`) and
`src/paxos/mod.rs` (`PaxosMsg`).

| Peer message | Purpose |
|---|---|
| `Paxos(Prepare / Promise / Reject)` | Phase 1 for one slot and ballot `(round, node)`; a promise carries the value accepted so far, if any |
| `Paxos(Accept / Accepted)` | Phase 2: the value (a batch of up to 512 commands) for one slot |
| `Paxos(Chosen / Compacted)` | A slot is decided (the value is left out for peers that accepted it); a slot already in a snapshot |
| `Paxos(Alive)` | Every 50 ms to each peer: `chosen_upto`, `applied`, highest slot and round seen, and whether the sender is ready. Liveness, catch-up, readiness |
| `Paxos(CatchUp / Slots / Snapshot)` | Ask for chosen slots from a position; up to 512 slots per batch, two batches beyond the acknowledged position; or the snapshot |
| `Bid` | One peer's cost for one attempt at one request; the first bid also announces the round. Directory mode: it also names the server the attempt leaves out |
| `AlreadyTaken` | Directory mode: the answer to a bid for a request whose outcome this server knows (the plan the client took) |
| `Ping` / `Pong` | Round-trip time and reliability measurements for the bid |
| `Dir(SnapshotReq / SnapshotReply)` | A peer returning from a silence asks both others for their directory tables; rows carry ages, not timestamps |

| Directory and claim message | From, to | Purpose |
|---|---|---|
| `Dir(Update(Publish(row)))` | client to all three peers | Its own row after a change (version + 1), or as a heartbeat (same version) |
| `Dir(Update(Leave))` | client to all three peers | Going offline; a higher version than its last row |
| `Dir(Query) / Dir(QueryResult)` | client to all three, first answer used | Who is online, in zone Z, with capability C (in zone Z) |
| `Claim(Claim / Release)` | worker peer or user client to the resource's listener | Claim one resource for `(request, attempt, plan, claimer)`, or release it; a release counts only if it names the holder, claimer included (D93) |
| `Claim(Granted / Refused)` | resource back to the claimer | Time left on the lease and the owner's row version; or why not (held by another claim, also of the same request; superseded; no such item) |
| `Take` / `TakeAck` | client to all three peers, and back | Directory mode: the plan the client took, sent before the application gets it and re-sent until acknowledged (in cloud mode acknowledged and ignored) |
| `NotTaken` | client to the peer whose plan came later | The plan that was taken instead; that peer releases its claims |

Message counters keep their earlier names so results of both designs read the same way: `vote` counts
Paxos phase 1, `append` phase 2, `Chosen` and catch-up, `snapshot` snapshot transfers, `ping` also `Alive` (D74).

| Timer | Default | Flag |
|---|---|---|
| `Alive` to each peer | every 50 ms | — |
| Paxos phase timeout, then resend | the same message, under the same ballot, to the silent servers after 200, 400, 800, then every 1,600 ms (D168) | — |
| Paxos rejection, then retry | after a random 5–50 ms, doubling, with a higher ballot; a proposer that has lost `n` slots in a row goes `n` rounds higher (D170) | — |
| Gap filled with a no-op | 150 ms + 50 ms per node ID after it is seen, if no peer has the slot | — |
| Suspicion of a peer | 400 ms without any message from it | `--suspect-ms` |
| Periodic jobs on every ready peer | every 50 ms; `Gc` after 5 s + 1 s per node ID without one | — |
| Status read and resource offer turn | rank from a hash of the request ID: 0, 100 or 200 ms | — |
| Lost disk: vote again | caught up from both peers, then 2 s | — |
| Bid window | 20 ms; 1.25 round trips + 5 ms on a long network, at most 200 ms (D169) | `--bid-window` |
| Assignment not committed, bid again | 250 ms (directory mode: a round nobody could bid in is opened again) | `--assign-timeout` |
| Unapplied command re-sent | every 150 ms, 40 times | — |
| Work not completed, reassign | 5 s, on each peer's own clock; doubled with each attempt, to 40 s (D165) | shared config `work_timeout_ms` |
| Client re-send | 1 s, doubling to 4 s, 60 s deadline | `rm-load --timeout-ms` |
| Directory mode: `Take` re-sent to a peer that has not acknowledged | as the client re-send, until the request's deadline | `rm-load --timeout-ms` |
| Directory mode: another peer records `Taken` if it is not applied | 100 ms times (1 + its rank from the request ID) | — |
| Directory mode: a suspected peer heard again counts as a wrong suspicion | within 2 s of the suspicion | — |
| Directory mode: own records of outcomes kept | 60 s; requests never confirmed, 120 s | shared config `retain_ms` |
| Resource lease | 1 s on the clock of the worker holding it; others expire it after 2 s | shared config `lease_ms` |
| Catch-up window | 2 batches of up to 512 slots beyond the acknowledged position | — |
| Snapshot | every 20,000 slots, plus a tenth per node ID so peers do not all snapshot at once | `--snapshot-every` |
| Request records kept for duplicate detection | 60 s | shared config `retain_ms` |
| Directory heartbeat (a client re-sends its row) | 2 s | `--dir-heartbeat-ms` (nodes and `rm-load`) |
| Directory row deleted without a word from its client | 6 s, on each peer's own clock | `--dir-expiry-ms` |
| A deleted row's key remembered | 30 s | — |
| A copy answers queries and takes work after starting or restoring | one heartbeat | — |
| Claim re-sent, then given up | every 200 ms, 5 sends | — |
| Claimed plan proposed only with this much lease left | 500 ms (at most half the lease) | `--claim-margin-ms` |
| Plan again after a refused claim | a random 10-60 ms; at most 3 more plans, then escalate | — |

**Duplicates and retries.** Peer links are lossy by design (messages to an unreachable peer are dropped,
not queued). Everything that must survive loss is retried by its originator, and every replicated command
is conditional, so applying it twice is harmless:

| Command | Condition |
|---|---|
| `Assign` | request has no record yet; evidence shows the named worker won, and was produced under the policy, configuration version and bucket width in force |
| `Reassign` | `old_attempt` is current, request not completed, new worker differs and won |
| `Complete` | attempt is current, request not completed, every claimed resource version matches and is unleased |
| `CompleteClaimed` | attempt is current, request not completed, one owner and item per plan item and none twice (the owners hold the leases). Proposed only by the build before D84 |
| `Started` | none: a record; a copy of the open record is a duplicate, anything else is counted (D90) |
| `Taken` | none: a record; a copy (equal plan, worker and attempt) is a duplicate, a different one is `Conflict` and changes nothing |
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
| | The shared log: per-slot Paxos, durability rule, gap filling, catch-up, snapshots, readiness, lost-disk rule |
| | Durable log format, checksums, torn-write recovery, log writer thread |
| | Raft (the earlier design, kept for comparison): election, pre-vote, check-quorum, replication, read index |
| | Worker election: cost function, bidding rounds, tie rule, baselines |
| | Replicated state machine, leases, idempotent commands |
| | Directory: per-row versions and incarnations, heartbeats, expiry, restore by merge, queries, subscriptions; claims decided by the resource, all-or-nothing claim rounds |
| | Planner: Dijkstra, Hungarian matching, scenario voting |
| | Client middleware, workload generator, statistics, PRNG, argument parsing |

No consensus, RPC, load-balancing or statistics library is used. On Windows only, `windows-sys` supplies
the two system calls that read CPU time.

## Running on the six demo machines

The full procedure (network, clocks, choosing the planner effort, the demo, the experiments, Windows
lab machines, troubleshooting) is `docs/physical-testing.md`, also section 9 of the overview PDF. In short, from
one client machine with password-less SSH to the other five:

```bash
export CLOUD_HOSTS=you@10.0.0.1,you@10.0.0.2,you@10.0.0.3   # node 1, 2, 3 in order
export CLIENT_HOSTS=you@10.0.0.4,you@10.0.0.5,you@10.0.0.6  # the load machines
export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001
export CLUSTER=scripts/ssh-cluster.sh MANAGED=1
scripts/ssh-cluster.sh deploy && scripts/ssh-cluster.sh clocks && scripts/ssh-cluster.sh start
scripts/demo.sh                      # or: RUNS=30 scripts/experiments.sh full imbalance
scripts/ssh-cluster.sh load r1 --users 200 --duration 60   # rm-load on the three client machines at once
scripts/ssh-cluster.sh fetch results/physical               # their results, one folder per machine
```

`deploy` copies the working tree, without the files git ignores, and builds on all six machines. It works from
any machine that has the repository, such as a laptop when the lab machines cannot clone it.
`ssh-cluster.sh` has the same commands as `cluster.sh` and `sim6.sh`, so the demo and experiment scripts
run unchanged. For directory mode, set `NODE_FLAGS="--system-cpu --resources directory"` before `start`:
`load` then hosts `DIR_CLIENTS` (default 700) resource clients on each client machine and gives the servers that
machine's LAN address. `demo.sh` and `experiments.sh` run cloud mode only. The isolated physical campaign
and its retained evidence are documented in `docs/physical-campaign.md`.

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
rm-ctl status                               # chosen and applied slots, state, queue, cost, eligibility, work, collisions
rm-ctl check                                # replicas hold identical state (compares fingerprints)
rm-ctl json                                 # every counter, as JSON
rm-ctl silence --node 2 --ms 15000          # node 2 ignores all traffic for 15 s
rm-ctl slow --node 3 --delay-ms 60 --ms 20000   # node 3 becomes a slow worker
rm-ctl burn --node 1 --threads 4 --ms 20000     # CPU load on node 1
rm-ctl fault                                # peers agree on a random victim and duration (up to 20 s)
rm-ctl chaos --drop 5 --dup 5 --ms 20000    # every node drops 5% of its peer messages and sends 5% twice, for 20 s
rm-ctl config --fault-period 30000          # do that automatically every 30 s
rm-ctl config --policy static               # metric | static | random
rm-ctl config --effort 600                  # make each plan more expensive
rm-ctl dir status                           # each node's directory copy (rows, hash, settled) and its workers' claims
rm-ctl dir query --kind pump --zone 35      # who provides a pump in zone 35, from every node's copy
rm-ctl dir check                            # the three copies hold the same rows (same hash)
rm-ctl direct                               # directory mode: candidates, suspicions, late bids, Take, outcomes known, log backlog
```

In directory mode `rm-ctl check` also compares the servers' records of which plan each client took.

A directory-mode run: start the nodes with `--resources directory`, then
`rm-load run --users 16 --resource-clients 2000` (resource clients and users behind one listener; on
several machines add `--claims-listen 0.0.0.0:7100 --claims-advertise <this host>:7100`).

Each node writes a JSON-lines event log to `<data>/events.jsonl`: gap fills, a lost disk,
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
| `failure` | One peer silent for 2–20 s (the busiest worker, and a random peer): interruption, latency during the fault, reassignments, recovery time |
| `recovery` | The busiest worker silent for 10 s under load: time to catch up and slots caught up |
| `periodic` | The peers themselves agree on a victim every 30 s (silent up to 20 s): the project's own failure model |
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
- `proposals`, `slots_lost` (collisions: a proposer's slot went to another peer's value), `paxos_rejects`,
  `gap_fills`, `catchup_slots` and `catchup_snapshots` describe the shared log; the Raft build had
  `elections`, `leader_changes` and `coordinator_gap_ms` instead. `bid_age_ms` is the mean time from a winning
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

**Everything in one command.** Each level includes the ones above it:

```bash
scripts/test-all.sh quick        # the Rust suite, as GitHub CI runs it (about 6 min)
scripts/test-all.sh ci           # everything GitHub CI runs (about 15 min)
scripts/test-all.sh phase2       # + the Windows type-check, the dissemination sweep, the examples, the
                                 #   whole demo, the no-P2P bench, a short campaign, the offline measurement
scripts/test-all.sh              # + the mutation check of every Phase 2 group (about 2 hours)
scripts/test-all.sh everything   # + the Phase 1 mutation check and the full local campaign (about 3.5 hours)
scripts/test-all.sh --list       # the steps; --only and --skip pick some
```

Each run writes `results/test-all/<date-time>/summary.txt` (PASS, FAIL or SKIP for each step, with a
note) and exits with 1 if a step failed. On Windows: `powershell -ExecutionPolicy Bypass -File
scripts\test-all.ps1`. On the six lab PCs, from a laptop: `scripts/lab-all.sh` (see its `--help`). It
deploys, starts the cloud, runs student 2's dissemination tests, student 1's bench, student 3's
offline measurement, the campaign and student 1's lab tests of the link, fetches the results and fills
in the results sheet.

The parts, one by one:

```bash
cargo test --release --lib           # protocol and component tests
cargo test --release --test cluster  # three real nodes over loopback TCP
cargo test --release --test directory  # the directory and claims on three real nodes
cargo test --release --test direct     # directory mode without the log in the request path, on three real nodes
cargo test --release --test directory_roles  # student 5's API used as the other Phase 2 roles will use it
python tools/mutation_check.py       # remove each fix in turn; its test must fail (397 mutations, several hours)
python tools/mutation_check.py --group p2-directory   # only student 5's Phase 2 work (39 mutations)
cargo test --release --test p2_link_cross   # the Phase 2 workload over SimLinks and over the TCP link (role 6's cross-test of role 1)
cargo test --release --test hostile         # frames no server sends: forged, mangled, random, at the servers, owners and peers
python tools/mutation_check.py --group p2-hardening # the overload, hostile-frame, Paxos-resend and bid-window rules (47 mutations)
cargo test --release --test p2_integration  # Phase 2 parts together: an offline client's reconnection fills its incident view
python tools/mutation_check.py --group p2-integration # only student 6's Phase 2 work (53 mutations)
```

- `paxos::tests` runs the shared log on a simulated network with virtual time: delay, loss, duplication,
  silent nodes, restarts, compaction, lost disks, and disks that lose unsynced data on restart, over 400
  random seeds. After every message it checks that no slot is chosen with two values and that every node's
  applied log is a prefix of the others'. `raft::tests` still checks the Raft core kept for comparison.
- `sm::tests` covers each conditional command, including a deliberate conflict (two plans claiming one
  resource), and two property tests over random command streams: replicas that apply the same log hold the
  same state, and applying any command twice changes nothing more.
- `tests/cluster.rs` covers the end-to-end scenarios: agreement between replicas, idempotent retry,
  any one peer silent under load (each in turn), reassignment with one accepted completion, agreed fault
  injection lasting the agreed time, periodic agreed faults under load, restoring a node from a snapshot,
  load-aware selection avoiding a slow peer, overdue work moving to another peer (under a baseline policy,
  and of any peer), loss of a majority, a returning peer going from not ready to ready to eligible, a status
  read that sees an earlier completion, and peer links that lose and duplicate a tenth of the messages.
- `directory::tests` runs three directory copies and many clients on a simulated network (delay up to
  200 ms, 10% loss, 5% duplication, a silent copy, restarts) over 200 seeds, and claims with several
  claimers over another 200; `tests/directory.rs` runs registration, queries, a silenced copy, expiry, a
  zone move, two claimers, and plans that use only granted resources on three real nodes.
- `node::direct::tests` and `tests/direct.rs` cover directory mode without the log in the request path:
  the winner starts at once, late bids stop a plan, the client takes one plan, a server that knows the
  outcome answers a re-bid, re-bids on suspicion leave the suspect out, a returning server catches up,
  and no plan the client took loses a resource (D84-D93). A plan the client never takes is given up and
  its resources released once the log accepts that, and a late `Take` is refused (D150).
- `peer::state::tests` checks that a peer's incident view comes out the same whatever the order and the
  source of its updates (1,000 random histories, four orders each, with copies and expiry), and
  `peer::workload::tests` that every zone converges under loss and offline periods (D151, D152).
- `docs/verification.md` lists every claim with the test or measurement behind it, and what has none.

## Limitations

- Three fixed peers; no membership change. Progress needs two of them.
- Every slot costs two round trips to a majority and two disk syncs, and peers that propose at the same
  moment collide on the same slot: the losers retry in the next one (counted as `slots_lost`). A slot carries
  a batch of commands, which absorbs much of that under load. A proposer that loses often starts higher, so
  the same ones do not lose for ever (D170).
- At 10% packet loss on every link, or a round trip above 200 ms, the log (which nobody waits for) lags
  behind the answers for as long as it lasts (known issues 23 and 24).
- A slot left half-decided by a peer that died pauses applying until it is fetched or filled (about 150-250 ms).
- A peer that lost its disk does not vote until it has caught up from both others and waited 2 s; it can still
  have forgotten a vote given just before the loss (the same class of limit as `--no-fsync`).
- A worker that is replaced may still finish its plan. The result is rejected, so the cost is wasted CPU, not inconsistency.
- Directory mode: duplicate planning can happen (a late bid after a plan was sent, a wrong suspicion);
  the servers' lists of working servers can differ for a short time; a plan whose client never sends
  `Take` is given up after 2 s and its resources released once the log accepts that (presumed abort,
  D150), and a `Take` later than that is refused; the consistency check covers confirmed requests only.
- "Communication delay" in the bid is round-trip time between peers, not to the originating client.
- A snapshot is sent as one message.
- With `--no-fsync`, an operating-system crash can lose promises and accepted values a peer had already
  reported. Paxos assumes that never happens, so do not rely on `--no-fsync` where power can fail.
- Work timeouts, lease expiry and fault duration are measured on the deciding node's own clock. Retention
  of completed requests (60 s) and the lifetimes of incidents and offers still compare clocks of different
  machines, so clocks should agree to within seconds.
- The control channel has no authentication: anyone who can reach a node's port can silence it or change
  the shared configuration. Peer messages are not authenticated either.
- Latency is measured with closed-loop users, so a stall delays the next request instead of piling requests up.
- In cloud mode, leases are the cloud's reservations of resources for plans. In directory mode the
  resources hold their own leases. Client subscriptions to the directory, subscribed zones and the
  "changes since" read are built on the branch `p2-directory` (design log D140-D145,
  `docs/directory-design.md`, section 9); P2P exchange, dissemination and offline reconciliation are
  later Phase 2 work.
- The directory copies can differ for up to one heartbeat (2 s); a lost `Leave` lingers until expiry
  (6 s); a resource must be online to be claimed; one `rm-load` process may host many simulated
  clients behind one listener. The directory is measured on one laptop only (`docs/directory-measurements.md`). See `docs/known-issues.md`.

## Credits

Design follows the team's Phase 0 survey (metric bidding for worker selection); ordering moved from a Raft
coordinator to a leaderless shared log (D73). The shared log is multi-instance Paxos without a
distinguished proposer, from Lamport's "Paxos Made Simple". Raft (kept for comparison) is implemented
from Ongaro and Ousterhout's description; pre-vote and check-quorum follow Ongaro's dissertation and the
etcd behaviour described by Jensen et al. Code was written with AI assistance
(Claude, Anthropic) as the project description permits; the team is responsible for understanding and
defending every part of it.

The expanded **How it works** page has nine animated component workbenches,
36 internal stages, and editable calculations. See the
[distributed-system coverage ledger](docs/distributed-system-coverage.md) for
directed partition enumeration, TCP and persistence checks, physical resilience
reproduction, and explicit remaining limits.
