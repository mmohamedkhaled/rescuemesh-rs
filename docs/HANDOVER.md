# Handover for the next Claude session

**Update of 2026-11-17: Phase 2 is divided among six students.** The plan is in
`docs/phase2-work-distribution.md`. It covers six roles, the shared contract (types) to agree by
Nov 19, milestones up to Dec 5, a block of design-log numbers per student (D100-D159), and the
branch rules. All of Phase 2 builds on the final Phase 1 build: the shared log, direct bidding and
the directory with publish-subscribe. It uses directory mode only. On 2026-11-17 the branches
`shared-log`, `pubsub-middleware`, `direct-bidding` and `physical-testing-flow-20261103` were
already merged into `main`. `ipc-rpc-tests` (15 commits, D99) was not merged; it merges cleanly and
is to be merged first. The local `main` on the `E:` checkout was fast-forwarded to `origin/main`
(`a4ed442`).

**Update of 2026-12-02: student 5's lab tests are ready to run, not yet run (D146).** One command from a
laptop, `scripts/p2-dir-lab.sh all`, with the plan for the tester in
`docs/p2-directory-lab-test-plan.md`. A dry run on one WSL machine passed every step.

**Update of 2026-11-20: the review of `p2-directory` is fixed (D145; committed since).** The branch
holds student 5's work in 9 commits after `a4ed442`. A review on 2026-11-17 found twelve problems
(`docs/student5-work.md`, section 7). Each now has a test that failed before its fix, and the
fixes are in the working tree, uncommitted:
- the merged view counts the servers that hold each row;
- a connection holds a bounded number of pushes;
- a half-closed client gets its answers again;
- subscriptions pass a server's silence;
- cut clients unsubscribe and resubscribe reliably;
- `changes_since` sees a collected plan, and ignores duplicate records.

Also new:
- `tests/directory_roles.rs`, which uses the API as students 1, 2, 3, 4 and 6 will;
- the mutation group `python tools/mutation_check.py --group p2-directory` (39 entries).

Found in Phase 1 code and left alone: a node drops a command it cannot get chosen within 6 s
(`retry_pending`). With one server silent and another restarting, a background `Taken` record can be
lost (D145; `docs/known-issues.md`, item 15).

The API the other students build on is unchanged in shape by D145; four behaviours changed, and six
additions are proposed but not decided (`docs/known-issues.md`, item 16). What each role can rely on,
and how to work around what is missing, is in `docs/directory-design.md`, section 9 ("For the other
roles").

**Also on 2026-11-17: student 5's first part is built, on the local branch `p2-directory`
(committed since).** It is what students 2 and 3 depend on:
- client subscriptions to the directory (`Client::dir_subscribe`, `directory/watch.rs`, D140);
- subscribed zones in the row and `Query::Listening` (D141), with resource-owner checkpoints moved to
  version 2 and version 1 still read;
- the "changes since" read (`Client::changes_since`, `node/changes.rs`, D142).

The usage is in `docs/directory-design.md`, section 9.

Later the same day (D144):
- client-side fault injection at three levels (`Client::set_cut`, `ClientHost::disconnect`,
  `sim6.sh`/`ssh-cluster.sh link`), and `rm-load --cut-at`/`--offline-at`;
- `rm-ctl dir subs|watch` and `changes`;
- the dashboard's directory panel;
- two subscription fixes;
- the first directory campaign on the emulated machines (`results/p2-dir/campaign1`, from
  `tools/p2_dir_measure.sh`), which kept the heartbeat and expiry at 2,000 / 6,000 ms.

The lab PCs are still to do. D143 records the user's choice of presumed
abort for D92; it is built on `p2-integration` (D150). The tests pass on Linux (`~/rm-p2`; `~/rm-p2-base` is a
worktree of `a4ed442` for comparisons). On Windows they pass
except `persistent_owner_restart_preserves_a_grant_even_with_shorter_new_leases`, which fails the
same way on unchanged `a4ed442` (os error 33, a Windows file-lock error), so it is not caused by
this work. Run `cargo test --release --no-fail-fast` on Windows: without it cargo stops at that
failure and skips the end-to-end suites. The scripts and tools show as mode-only changes (100755 in git, which this Windows
checkout cannot keep); they are not edits.

**Update of 2026-11-02: the worker is chosen without the log (directory mode).** After a meeting on
2026-11-01 the instructor asked that the cheapest bidder start planning at once, with no round
through the log. The branch `direct-bidding` (on `pubsub-middleware`; design log D84-D94) does that in
directory mode: the winner plans at once and sends its plan to the client; the client's middleware
takes the first plan and tells every server (`Take`); a later plan gets `NotTaken`; a server that
knows the outcome answers a re-bid with `AlreadyTaken`; each server re-bids a suspected server's work
on its own suspicion; the log only records `Started` and `Taken` in the background (`--record
background|off`). Owners no longer let a newer attempt, or another server on the same attempt, take or
share a hold (D89, D93; both are changes to the claim protocol, the first approved by the user). The
code is mostly in `src/node/direct.rs`; tests in `node::direct::tests` and `tests/direct.rs`; the six
scenarios in `scripts/demo-direct.sh`; the comparison with the tag `log-in-path` (the build before,
worktree `../rescuemesh-log-in-path`) in `docs/direct-bidding-measurements.md`. Open: the user chooses
between option A (built) and option B (no Paxos for the records) from that measurement; the lab PCs.
On this laptop (2026-11-01) the repository is `C:\Users\...\Desktop\rescuemesh-rs`; build in
WSL with `CARGO_TARGET_DIR` on the Linux disk (`~/rm-target-direct`, and `~/rm-target-lip` for the
baseline worktree); WSL's `/tmp` does not survive between `wsl.exe` calls.

**Update of 2026-11-01: the directory.** The branch `pubsub-middleware` (on top of `shared-log`) adds
the Phase 2 discovery/presence service and claims decided by the resources: design log D77-D83,
`docs/directory-design.md` (how it works, with examples), `docs/directory-integration.md` (what
changed in which file). A node uses it to plan only with `--resources directory`. Quick
measurements on one laptop: `docs/directory-measurements.md` (D83); the physical PCs are still to do
(`docs/known-issues.md`, item 13).

**Update of 2026-10-31: there is no coordinator any more.** The instructor requires that the three
peers have no coordinator or leader of any kind, so Raft was replaced by a leaderless shared log
(each log slot decided by single-decree Paxos, any peer proposes) on the branch `shared-log`; Raft
is kept at the tag `raft-final` and in `src/raft/` for comparison. Read design log D73-D76 first, then
`docs/raft-vs-shared-log.md`. Where this file says "coordinator" it describes the Raft build. On the
laptop used on 2026-10-31 (the repository at `C:\Users\...\Desktop\rescuemesh-rs`), Rust exists only
inside WSL Ubuntu: build and test with `CARGO_TARGET_DIR` on the Linux disk and the sources read from
`/mnt/c/...`, and run measurements from a copy on the Linux disk (`~/rm-shared`, `~/rm-raft`).

Written 2026-10-12, last updated 2026-10-19 after the final campaign was read. Read this first,
then `docs/known-issues.md` (results and open items), `docs/design-log.md` (decisions D1-D72, with
reasons) and `docs/phase1-remaining-work.md` (what is left, divided among five students). The project text is
`RescueMesh_Term_Project_v2.pdf`; the team's Phase 0 survey is `205_survey.pdf`. Both PDFs are in the
working folder but are not in the repository (see section 6).

Completed on 2026-10-20: the separate Windows dashboard audit has 702 verified controlled runs,
9,978,139 measured operations, 90 protocol trials and 2,106 stopped retained-log checks. The
report, figures, CSV and PDF are in `docs/dashboard-audit-2026-10-20/`. D70 records measurement
fixes; D71 corrects the pre-vote ballot deadline; D72 records final results and limitations.
The measured original executables were preserved through their 642-run matrix; 60 focused
post-fix runs use a separately fingerprinted rebuild. All 104 Rust tests, 14 dashboard tests
and both real-data and interactive Chromium workflows pass. Raw evidence stays in ignored
`dashboard/runtime/audit-20261020/` on the Windows laptop. No evaluation helpers remain active;
the local dashboard remains available. This historical handover also describes older WSL
measurements and paths. Six physical machines, the team's formal report and Phase 2 remain.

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
| `src/paxos/mod.rs` | The shared log, no I/O: per-slot Paxos (acceptor, proposer, learner), gap filling, `Alive`, paced catch-up, snapshots, readiness, lost disk |
| `src/paxos/storage.rs`, `src/paxos/tests.rs` | Durable promises, accepted values and chosen slots; simulated network with loss, duplication, restarts, power loss |
| `src/raft/mod.rs` | Raft core (kept for comparison, unused by `rm-node`): election, pre-vote, check-quorum, replication, read index, snapshots |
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
| `tests/cluster.rs` | Seventeen end-to-end tests on three real nodes over loopback |
| `tests/directory.rs`, `tests/direct.rs`, `tests/directory_roles.rs` | The directory and claims (16), directory mode without the log (5), and student 5's API used as the other Phase 2 roles will (5), each on three real nodes |
| `src/baseline.rs` | Bully and ring elections from the survey, in simulation only (D56) |
| `examples/` | Seven small programs (`quickstart`, `failover`, `worker_election`, `conflicting_claims`, `planner`, `raft_in_memory`, `election_baselines`); `examples/common/mod.rs` starts three peers in one process |
| `results/` | Git-ignored. `sim-full/` holds the first emulated campaign (older code; see section 5) |

Tests on 2026-11-20 (`p2-directory` with the D145 fixes): 241 library, 8 `rm-audit-log`, 2 `rm-ctl`,
2 `rm-dirbench`, 9 `rm-load`, 1 `rm-openloop`; end to end 17 cluster, 5 direct, 16 directory,
5 directory_roles, 1 tracing. All pass on Linux. On Windows all pass except the os error 33 test
(section at the top). `tools/mutation_check.py`: 138 mutations, all caught; `--group p2-directory`
runs student 5's 39. (In October: 79 unit and 13 end-to-end tests; the end-to-end suite passed 40
release and 20 debug runs in a row on Windows after the flaky assertion was changed, D52.)

## 3. How the system works, in one page

- A client multicasts a request with a fixed ID to all three peers and uses the first reply.
- **Worker election (per request).** Each eligible peer sends a bid (cost from six load
  measurements, plus a random nonce). Winner = lowest `(cost bucket, nonce, node id)`. Only the peer
  that believes it won proposes `Assign`, with the bids as evidence; every replica re-checks it.
- **Ordering without a coordinator.** A shared log: each slot is decided by single-decree Paxos among
  the three peers; any peer proposes the next empty slot (two round trips to a majority). Until
  2026-10-31 this was a Raft coordinator (tag `raft-final`).
- The winner plans on a thread pool and proposes `Complete(request, attempt, plan)`. It is accepted
  only if the attempt is current and every claimed resource version is unchanged; then the
  resources are leased.
- **Failure.** A peer nobody has heard from (`Alive` every 50 ms) for 400 ms is suspected by the
  others, marked ineligible through the log, and its open requests are re-bid as attempt + 1. A late
  result from the old worker is rejected as stale. Work that is merely overdue (5 s) is re-bid by
  every eligible peer except its worker, on its own clock (D74). Nothing has to be elected.
- **Recovery.** A returning peer catches up from the others' `Alive`, is ready once it has applied
  what the first peer it heard from had chosen, and asks to be marked eligible again.
- Invariants that must survive any change: the shared-log core (like the Raft core) does no I/O;
  the event loop does no file I/O; the state machine uses no local clock, randomness or floats;
  nothing is revealed to a peer before it is on disk (promises and accepted values); every replicated
  command is conditional so a duplicate is harmless; no peer has a lasting special role.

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
11. The scripts are executable (100755) in git, and the Windows checkout on `E:` cannot keep that
   bit, so `git status` lists them as modified with no content change. Because of this, `git stash
   pop` refuses to run ("would be overwritten"). Use `git -c core.filemode=false stash pop`, which
   worked on 2026-11-17. Better still, compare against another commit in a separate worktree
   (`git worktree add --detach DIR COMMIT`) than by stashing.
12. A measurement under heavy client-link loss must not read the servers' status over the faulty
   link. TCP backs off, and the status calls time out together with the heartbeats being measured.
   `rm-dirbench expiry --during/--after` puts the fault on only for the measured window (D144).

## 5. Phase 1: what is finished and what is not

**Finished:** the cloud, both elections, the planner, fault injection (manual, agreed, periodic),
recovery, leadership transfer, client middleware, workload generator, experiment and analysis
scripts, the emulated machines, three audits with fixes (D23-D52), the work on the survey's gaps
(D53-D62), seven examples, the final measurements (D63-D66), the tooling for real machines (D67), and on Oct 20 a test for D50, a
fix to `coordinator_gap_ms`, the `cpuload` experiment and the election-overhead numbers (D69).

**State on Oct 20.** Nothing is running in WSL.
- **Final results.** `results/sim-final2`: the full campaign, used for `prevote`, `scale` and
  `durability`. `results/sim-final3`: `imbalance`, `failure` and `periodic`, repeated on a quiet
  machine with the new default weights. `results/sim-final4`: `cpuload` (D69). The studies are in `results/study2`, `study3` and
  `study30`. No failed request; every run verified against its raw data.
- **Where the results live.** In WSL under `~/rm/results`, with summaries (no per-request logs)
  copied to `results/` in the Windows checkout by `tools/fetch_results.sh`. `tools/analyse.sh DIR`
  prints every summary; `tools/inspect_runs.py` looks inside single runs.
- **The overview PDF.** `docs/RescueMesh-Phase1-overview.pdf` is built from those copies by
  `python tools/overview/build.py`. It is git-ignored at the user's request; the generator is
  tracked. `tools/overview/render.sh` renders its pages to PNG for checking.
- **Older result sets.** `results/sim-final` (the attempt cut short by the crash) and
  `results/sim-full` (the first campaign, older code) are kept only for comparison.
- **The other job.** `pmu-heavy2.service` belongs to the user and was not running on Oct 19. When
  it runs it loads 6-15 cores; check the load average before measuring (D64).
- **Default cost weights.** They changed to 250/100/50/500/50/50 (D63); the team should confirm it.

**Not done** (divided in `docs/phase1-remaining-work.md`)
1. **Physical machines.** Nothing has run on real hardware. Procedure: `docs/physical-testing.md`.
   `scripts/ssh-cluster.sh` has only been tried against stand-in machines.
2. **The Phase 1 report** and each member's contribution section.
3. **Demo rehearsal** on the six machines.
4. **Election timeout on real machines:** re-test 100-200 ms against 150-300 ms (D65).
5. **Planner effort** for the lab hardware.
6. **A work distribution for Phase 2.**
7. **Open by decision, to state in the report:**
   - the control channel and peer messages are unauthenticated;
   - the delay term in the bid is peer-to-peer, not to the client;
   - `--no-fsync` plus power loss is unsafe;
   - retention and expiry times still assume clocks within seconds (D44);
   - latency is measured with closed-loop users;
   - the items of the survey left out (D62).

The requirements of the project text and the plan in the team's survey are checked item by item in
`docs/phase1-status.md`; it also lists where the code differs from the survey's proposal and which
parts of the survey's evaluation plan have not been run (Bully and ring baselines, bucket width,
election timeouts, leadership transfer, bid age). Keep it current.

How to check your own work here: `docs/verification.md` (tests per claim, `tools/selfcheck.sh`,
`tools/mutation_check.py`, `tools/verify_run.py`).

## 6. Version control

State on Oct 19: the work up to Oct 12 is committed and pushed to `origin`
(`github.com/mmohamedkhaled/rescuemesh-rs`) in twelve commits. Later changes were given to the user
as further commit commands.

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

Since 2026-11-01 (D77-D83): the discovery/presence service and claiming are built. Heartbeats do
not go through the log: each peer keeps a full copy in memory, each row has one writer (its client),
and the highest `(incarnation, version)` wins (D77). Queries are answered by any peer from its copy
once settled. Claims are decided by the resource itself (D78). Not built: P2P exchange,
dissemination, offline support, the reconciliation state. The questions below were written
before that work and are kept as written.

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
  saw, and a mismatch on reconnection puts the item into a `Reconciling` state. Phase 2 added that
  state: `IncidentStatus::Reconciling` (design log D100).
- **P2P transport**: peers are processes on three client machines, so endpoints are `host:port`.
  The frame format in `src/net.rs` is reused (`Frame::P2p`, D100). Phase 2's listener is
  `peer::net::TcpLinks` (D102). `peer::host::PeerHost` (D103) puts many peers' claims and P2P on
  one address; `rm-load --p2p tcp` hosts its simulated users in it (D159).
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
