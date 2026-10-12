# Handover for the next Claude session

Written 2026-10-12, updated the same day after a third audit. Read this first, then
`docs/known-issues.md` (results and open items) and `docs/design-log.md` (decisions D1-D62, with reasons). The project text is
`RescueMesh_Term_Project_v2.pdf`; the team's Phase 0 survey is `205_survey.pdf`. Both PDFs are in the
working folder but are not in the repository (see section 6).

## 1. What this is

RescueMesh is the CSCE 4411 (Fall 2026) term project: a three-peer cloud for simulated smart-campus
emergency coordination, in Rust. The user is one of a team of six. Names and roles were in
`PHASE1_WORK_DISTRIBUTION.md`, which was removed from the working folder on Oct 12 at about 20:50 (not
by a Claude session), after it was pointed out that it would publish the members' names. Do not
put it back into the repository. A copy from before is still in WSL (`~/rm-test`, `~/rm`).

| Phase | Due | Scope | State |
|---|---|---|---|
| 0 | Oct 4 (past) | Election-algorithm survey | Done by the team |
| 1 | **Nov 4, 8 PM** | Cloud, incident service, load balancing, fault tolerance, stress tests | Code done; measurements and report not finished (section 5) |
| 2 | **Dec 5, 8 PM** | Discovery, P2P, offline reconciliation, integration | Not started (section 7) |

Grading stresses documented design decisions and measured evidence over a working demo. Keep the
design log current: every decision, alternative and reversal, with the reason and the number that
motivated it. The course also requires version control with a clear history, and **nothing has
been committed yet** (see section 6).

## 2. Where things are

The repository is `E:\rescuemesh-rs\rescuemesh-rs` (the outer `E:\rescuemesh-rs` is just a folder).

| Path | Contents |
|---|---|
| `src/raft/mod.rs` | Raft core, no I/O: election, pre-vote, check-quorum, replication with a per-peer window, read index, snapshots |
| `src/raft/storage.rs` | Log, vote and snapshot files; the writer thread (`WalStorage`); in-memory storage for tests |
| `src/raft/tests.rs` | Simulated network with virtual time, loss, reordering, power loss |
| `src/node.rs` | The node's event loop: bidding, applying commands, failure detection, recovery, admin |
| `src/sm.rs` | Replicated state machine (deterministic; time only from commands) |
| `src/select.rs`, `src/loadmon.rs` | Cost function, tie rule, baselines; load measurements |
| `src/planner.rs` | Dijkstra + Hungarian matching + scenario voting |
| `src/net.rs`, `src/client.rs`, `src/types.rs` | Transport, client middleware, all message and command types |
| `src/bin/` | `rm-node`, `rm-load` (workload and experiment runner), `rm-ctl` (control) |
| `scripts/` | `cluster.sh` (local), `sim6.sh` (emulated machines), `demo.sh`, `experiments.sh`, `plot.py` |
| `tools/` | `campaign.sh`, `study.sh` (experiments on the emulated machines); `launch.sh` (sync, build, start one of them detached); `summ.py`, `study_summ.py`, `events.py` (summaries); `verify_run.py`, `selfcheck.sh`, `mutation_check.py` (checks, see `docs/verification.md`); `hunt2.sh`, `skew.sh` and small helpers used while debugging |
| `tests/cluster.rs` | Thirteen end-to-end tests on three real nodes over loopback |
| `src/baseline.rs` | Bully and ring elections from the survey, in simulation only (D56) |
| `examples/` | Seven small programs (`quickstart`, `failover`, `worker_election`, `conflicting_claims`, `planner`, `raft_in_memory`, `election_baselines`); `examples/common/mod.rs` starts three peers in one process |
| `results/` | Git-ignored. `sim-full/` holds the first emulated campaign (older code; see section 5) |

Tests: 79 unit, 1 in `rm-ctl`, 7 in `rm-load`, 13 end-to-end. They pass on Windows and on Linux, release
and debug. The end-to-end suite passed 40 release and 20 debug runs in a row on Windows after the flaky
assertion was changed (D52). `tools/mutation_check.py`: 29 mutations.

## 3. How the system works, in one page

- A client multicasts a request with a fixed ID to all three peers and uses the first reply.
- **Worker election (per request).** Each eligible peer sends a bid (cost from six load
  measurements, plus a random nonce). Winner = lowest `(cost bucket, nonce, node id)`. Only the peer
  that believes it won proposes `Assign`, with the bids as evidence; every replica re-checks it.
- **Coordinator election (rare).** Raft, written for this project. The coordinator only orders
  commands; it does not automatically do the work.
- The winner plans on a thread pool and proposes `Complete(request, attempt, plan)`. It is accepted
  only if the attempt is current and every claimed resource version is unchanged; then the
  resources are leased.
- **Failure.** A silent peer is suspected after 400 ms, marked ineligible through the log, and its
  open requests are re-bid as attempt + 1. A late result from the old worker is rejected as stale.
  Work that is merely overdue (5 s) is offered again by the coordinator alone, which must tell
  the others (`CallForBids`, or a `Reassign` it proposes for the winner under the baselines; D49).
- **Recovery.** A returning peer catches up from the coordinator, proves it has applied what the
  coordinator had committed, and asks to be marked eligible again.
- Invariants that must survive any change: the Raft core does no I/O; the event loop does no file
  I/O; the state machine uses no local clock, randomness or floats; nothing is revealed to a peer
  before it is on disk (entries, term and vote); every replicated command is conditional so a
  duplicate is harmless.

## 4. The machine and how to run things

- Windows 11, 24 logical cores, 64 GB. Rust and Python (`python`, not `python3`) are on Windows.
- Linux is WSL2 Ubuntu, running as root. **Measure only there.** `%UserProfile%\.wslconfig` was
  raised to 20 cores / 40 GB; the original is `.wslconfig.bak`.
- The Linux working copy is `~/rm` (synced from the Windows checkout with rsync; never run from
  `/mnt/e`, its fsync is unrepresentative). `~/rm-test` is a second copy for running tests without
  touching binaries that an experiment is using.
- **Another job shares the WSL VM**: a mutation-testing run under `/root/pmuw` (z3, vvp, python),
  using 6-8 cores, load average 7-13. It is the user's. Do not stop it. It makes tail latencies
  pessimistic; each campaign logs the load average.

Everyday commands (from the repository on Windows):

```bash
cargo test --release                      # Windows
wsl -d Ubuntu -- bash -lc 'bash /mnt/e/rescuemesh-rs/rescuemesh-rs/tools/launch.sh study.sh'   # sync, build, start a tool detached
wsl -d Ubuntu -- bash -lc 'cd ~/rm && python3 tools/summ.py results/sim-full'
```

The emulated six machines (`scripts/sim6.sh`, needs root): namespaces `c1`-`c3` (10.10.0.1-3, four
cores each) and `u1`-`u3` (clients), a bridge, a constant 0.2 ms link delay. `/root/env6.sh` (only in
the WSL image) sets `NODES`, `MANAGED=1`, `CLUSTER=scripts/sim6.sh`, `RM_DATA=data-sim` and
`LOAD_PREFIX="scripts/sim6.sh run u1"`; recreate it from the README if the image is lost.

Traps that cost time in earlier sessions:

1. `wsl ... bash -lc '... $VAR ...'` loses `$VAR`: it is expanded before bash sees it. Put anything
   with variables in a script file and run the file.
2. `pkill -f pattern` inside `bash -lc '...'` kills that shell too, because the pattern is in its own
   command line. Put it in a script file.
3. Processes started from a `wsl` command die when that command returns. Start long jobs with
   `setsid` (`tools/launch.sh` does) and keep one `wsl -- sleep 86400` running in the background.
4. Git Bash rewrites arguments that look like paths (`/mnt/e/...` becomes `C:/Program Files/Git/mnt/...`).
   Pass them inside the quoted `bash -lc '...'` string.
5. Python on Windows writes CRLF. Open files with `newline=''` when editing by script, or the bash
   scripts break with "env: use -[v]S". Check with `grep -c $'\r'`.
6. `tc netem` drops packets beyond 1000 queued and reorders them when given jitter. Both look
   exactly like protocol bugs (elections, stalls). `sim6.sh` already avoids both; check
   `nstat -az TcpRetransSegs` in a namespace before blaming the protocol (D27).
7. Under `faketime` (clock skew) a node is a child of the wrapper. `sim6.sh stop` handles that now;
   if a start ever fails with "Address already in use", a node from an earlier run is still alive (D46).
8. Bash heredocs that contain Python with many quotes failed in this tool more than once. Write the
   script to a file (scratchpad) and run the file.
9. Foreground tool calls time out at 10 minutes. Poll long jobs with `until grep -q done log; do sleep 30; done`.
10. Log sync time bounds throughput and drifted between 2 ms and 8 ms on this disk. Compare runs
   only at similar `fsync_ms` (a column in `runs.csv`).

## 5. Phase 1: what is finished and what is not

Finished: the cloud, both elections, planner, fault injection (manual, agreed, periodic), recovery,
client middleware, workload generator, experiment scripts, figures, the emulated machines, and three
audits with fixes (D23-D52), parameter studies, an audit of the measurement code, seven examples, and the
work on the gaps against the survey (D53-D57: configuration check, leadership transfer, Bully and ring
baselines in simulation, two new measurements) and on the rest of its plan (D59-D61: lossy links,
CPU/memory/queue sampling, the first reassigned completion, cold starts; D62 says what was left out and why).

**The third audit (Oct 12, about 17:00-17:40)** read everything again and fixed: a snapshot that
wiped entries a follower had acknowledged (D47), an acknowledgement that could leave before a
term write was on disk (D48), overdue work that never moved under the baselines or when it was
the coordinator's own (D49), a duplicated conflict that planned a request twice (D50, no test),
and smaller things (D51). It changed sources in the Windows checkout and in `~/rm-test` only.

**The crash (Oct 12, 19:32).** The machine went down without a clean shutdown. It destroyed
`src/node.rs` (restored from `~/rm-test`) and killed the campaign in `prevote` (D58). Since then:
- `~/rm` holds the current code. The campaign was started again at 20:08 with
  `tools/restart_campaign.sh`: results in `results/sim-final2`, log `results/campaign.log`.
  `results/sim-final` is the first, incomplete attempt on older code; keep it for comparison.
- `tools/after_campaign.sh` is waiting in the background. When the log says "campaign done" it
  runs the `bucket`, `election`, `transfer`, `lossy`, `growth` and `coldstart` studies into
  `results/study2`. If the list of studies changes, sync `~/rm-test` and run `tools/rewait.sh` there.
- A hidden `wsl -- sleep 259200` on Windows keeps the Linux VM alive. If the machine restarts
  again, nothing resumes by itself: run `wsl -d Ubuntu -- bash /root/rm-test/tools/restart_campaign.sh`.
- **Do not run `tools/launch.sh` while the campaign is running: it kills it.**
- **Do not run `tools/selfcheck.sh` with changed code before the studies have started**: it rewrites
  `~/rm-test`, and `after_campaign.sh` copies `~/rm-test` into `~/rm` before it runs them.
- `/root/pmuw`, the user's other job, was also stopped by the crash. It was not restarted by us; it
  came back by itself (`pmu-heavy2.service`) and loads the machine more than before.
- `tools/progress.sh` (run inside WSL) prints which experiment is running, how many runs are done
  and whether any failed. At 20:50 `imbalance` was finished (90 runs) and `failure` had started,
  with no failed run. Expected end: Oct 13, between about 16:00 and 20:00, then about an hour of
  studies. That is an estimate; `scale` and `durability` have never been run at this size.

**In progress when this was written (Oct 12, evening)**
- The full campaign, `tools/campaign.sh`, was started in `~/rm` with results in `results/sim-final`
  and log `results/campaign.log`: imbalance, failure, periodic, prevote, scale and durability at 30
  runs each and every load, then the weights comparison at 30 runs (`results/study30`). It takes
  most of a day. Check for "campaign done"; then:
  `python3 tools/summ.py results/sim-final`, `python3 tools/verify_run.py --all results/sim-final`,
  `python3 scripts/plot.py results/sim-final`, `python3 tools/study_summ.py results/study30`,
  and copy the results (without `requests.csv`) to the Windows checkout as was done for `sim-full`.
  Look for lines "RUN FAILED" in the log. (Paths in this list say `sim-final`; the campaign that
  counts is now `sim-final2`, and `results/study2` has the three newer studies.)
- The parameter studies are finished and written up (design log D42-D46). `results/study` in WSL.

**Not done**
1. **Read and write up the campaign** when it finishes; replace the numbers in
   `known-issues.md` that come from `results/sim-full` (older code, and its `p99_during_fault_ms`
   is too low, D39).
2. **A decision on the default cost weights** (D42). The data favours 250/100/50/500/50/50. It was
   left to the team; if adopted, change `SharedConfig::default` and rerun `imbalance`.
3. **Real machines.** Nothing has run on more than one physical machine. Not emulated: separate
   disks, memory, `/proc/stat` (so nodes ran without `--system-cpu`).
4. **Resource metrics.** The project text asks for CPU, memory, network and queue behaviour "where
   relevant". Messages and bytes per class, queue length and cost are in the node status; memory
   and CPU over time are not recorded per run.
5. **The Phase 1 report** and each member's contribution section. The material is in `README.md`,
   the design log, `known-issues.md` and `verification.md`; figures in `results/*/figures`.
6. **A work distribution for Phase 2.** The Phase 1 one covered what remains of Phase 1 only, and is no longer in the folder (section 1).
7. Untested settings: suspicion timeout at 64 users; imbalance caused by CPU shortage or a slow
   disk rather than slow plans (D42, D43).
8. Open by decision, to state in the report: the control channel is unauthenticated; the delay
   term in the bid is peer-to-peer, not to the client; `--no-fsync` plus power loss is unsafe;
   retention and expiry times still assume clocks within seconds (D44); latency is measured with
   closed-loop users, so a stall delays the next request instead of piling requests up.

The requirements of the project text and the plan in the team's survey are checked item by item in
`docs/phase1-status.md`; it also lists where the code differs from the survey's proposal and which
parts of the survey's evaluation plan have not been run (Bully and ring baselines, bucket width,
election timeouts, leadership transfer, bid age). Keep it current.

How to check your own work here: `docs/verification.md` (tests per claim, `tools/selfcheck.sh`,
`tools/mutation_check.py`, `tools/verify_run.py`).

## 6. Version control

State on Oct 12, 21:00: branch `main` has **no commits yet**; 69 files are ready to be tracked. The
remote `origin` is `github.com/mmohamedkhaled/rescuemesh-rs`.

**The user commits and pushes themselves.** They asked for the commands, not for the commit: do
not run `git commit` or `git push`. Commit messages must **not** carry a "Co-Authored-By: Claude"
line or any other Claude Code attribution. The commands they were given split the tree into
several commits in the order the work was done; the course requires a clear history.

The repository **will be public at some point**, so `.gitignore` keeps out:
- build output, node data (`data/`, `data-*/`), `results/`, logs and tool leftovers;
- `RescueMesh_Term_Project_v2.pdf`, the course's project description, which is not ours to publish;
- `205_survey.pdf`, because its cover page lists the six team members' student IDs. A copy without
  the IDs could be published; the user has not decided.
- `CLAUDE.md` and `.claude/`, at the user's request. `CLAUDE.md` stays in the working folder and is
  still read by each session; it is just not published.

No file that will be tracked contains a student ID or a team member's name (searched for both).
This file and `known-issues.md` describe the development machine and how sessions are
run; nothing in them is secret, but they are written for the team, not for outside readers.

The crash of Oct 12 (section 5, D58) is the practical reason to commit soon: an uncommitted tree
lost a source file and was saved only by a second copy.

## 7. Phase 2: what the project text requires

Due Dec 5. All of it must integrate with the Phase 1 cloud.

| Requirement | Notes from the project text |
|---|---|
| Replicated Discovery/Presence service | Directory of online users: ID, role, zone, endpoint, capabilities. Register on start; refresh by lease/heartbeat. Queries: who is online, in a zone, with a capability. Must handle delayed heartbeats, expired and duplicate registrations, server failure, state reconstruction, a user changing zone. Consistent on all three peers. |
| Direct P2P after discovery | The cloud must not carry the peer payload while both peers are reachable. |
| Dissemination | Zone subscriptions; incident summaries and acknowledgements; duplicate suppression and a bounded forwarding policy (no broadcast storms). |
| Offline support | A peer may hold a best-effort pending update for an offline peer, with retention limits and a rule for obsolete updates. Offline clients log selected updates locally and reconcile on reconnection under a documented policy. Speculative actions must be labelled. |
| Claiming and conflicts | Resources and tasks claimable by time-limited lease. Two delayed or disconnected clients may both believe they hold a claim. If it cannot be resolved safely, the item goes into a visible reconciliation state. At least one deliberate conflict must be demonstrated. |
| Demo scenarios | Peer discovery; direct P2P exchange; offline peer; conflicting claim; scale/stress including the new parts. |
| Measurements | Discovery query latency and presence-table convergence; P2P delivery latency, duplicate rate, forwarding overhead; reconciliation delay and number and type of conflicts. |

What Phase 1 already gives Phase 2 (verified in the code):
- A replicated, deterministic state machine with conditional commands and snapshots (`src/sm.rs`).
  New replicated tables go here as new `CmdKind` variants.
- Leases with versions and `ExpireLeases(resource, version)` driven by the coordinator's timer.
  Today a lease is the cloud reserving a resource for a plan; a client-side claim is a new command.
- Request IDs with duplicate detection, the multicast client with retry (`src/client.rs`), the
  workload generator, the experiment and figure pipeline, the emulated machines.
- `ClientOp::GetStatus` shows how a linearizable read is served (Raft read index).

Design questions to settle with the team before writing code (suggestions, not decisions):
- **Presence heartbeats through the log are expensive.** Every committed entry costs a disk sync on
  three peers, and the coordinator's event loop is the throughput ceiling (about one core per node).
  Thousands of users refreshing every few seconds would compete with incident traffic. Options:
  commit only registration, zone change and expiry, and let the peer a client is connected to keep
  the heartbeats in memory and report expiries; or batch many refreshes into one command. Measure
  before choosing; the survey and the design log should record why.
- **Discovery reads**: linearizable through the coordinator (correct, slower) or served by any
  peer from its applied state (fast, briefly stale). The project text says "sufficiently consistent".
- **Conflict policy for claims**: version numbers, as the cloud already uses for plans, detect a
  stale claim at commit. Offline clients need more: a claim made offline carries the version it
  saw, and a mismatch on reconnection puts the item into a `Reconciling` state. That state does not
  exist yet (`IncidentStatus` has only `Open` and `Planned`).
- **P2P transport**: peers are processes on three client machines, so endpoints are `host:port`.
  The frame format in `src/net.rs` can be reused; a peer needs a listener, which `rm-load`'s
  simulated users do not have today.
- **Dissemination**: hop limit plus a seen-set of message IDs is the simplest bounded scheme; the
  measurements required (duplicate rate, forwarding overhead) fall straight out of it.
- Clients are currently simulated inside `rm-load` as tasks. Phase 2 clients have state (local log,
  subscriptions, peer links), so they probably become a `client` module plus a small frontend, with
  `rm-load` driving many of them.

Start Phase 2 the way Phase 1 was planned: agree the new message and command types first, then a
walking skeleton (register, query, one direct message), then the hard parts (offline log, conflict).

## 8. Working with this user

- They ask for broad outcomes ("finish what is not done", "audit the whole implementation") and
  expect the work to be carried through, including long experiments. Report what was measured, what
  was not, and what is still open; they follow up on the "not finished" list.
- Keep reports short and in plain words, with the numbers. Say when a result is from the emulation
  or is disturbed by the other job on the machine.
- Do not commit, and do not stop processes that are not yours, without being asked.
