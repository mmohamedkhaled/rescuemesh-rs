# Phase 1: the remaining work, for five students

Written 2026-10-19. Phase 1 is due **Wednesday, November 4, 8 PM**, which is 16 days away.

## Where things stand

The system is built, tested and measured.

- **Tests:** 100 tests pass on Windows and Linux.
- **Measurements:** two campaigns on six emulated machines, 1,621 runs with no failed request and identical replicas in every run.
- **Studies:** the parameter studies (weights, bucket width, election timeouts, transfer, lossy links, growth, cold starts) have been run.
- **Design log:** every decision is in `docs/design-log.md`.
- **Overview:** `tools/overview/build.py` builds an overview PDF of the system, the decisions, the results and the six-machine procedure. Run `python tools/overview/build.py`; the PDF is not in the repository.

What is left falls into three kinds of work:

- **Run it on six physical machines.** Nothing has run on real hardware yet.
- **Write the Phase 1 report.** It has not been started.
- **Prepare and rehearse the demo.**

The work below is split into five roles of about equal size. Each student owns one area of the system. For that area they:

1. understand it well enough to defend it at the demo;
2. measure it on the real machines;
3. write its report sections;
4. present its demo scenario.

Write your name next to a role; any two students can swap roles.

## The five roles

### Student 1: Shared-log agreement and fault tolerance

Name: ______________________

*Changed on 2026-10-31:* the instructor requires that the cloud have no coordinator, so Raft was replaced
by a leaderless shared log (design log D73-D76). This role now owns the shared log. Raft stays at the
tag `raft-final` as the design that was replaced, and its results are the comparison.

**Own and explain:**
- The shared log: per-slot Paxos, ballots, durability rule, gap filling, catch-up, readiness, lost disk
  (`src/paxos/mod.rs`, `src/paxos/storage.rs`, `src/paxos/tests.rs`).
- Failure detection: `Alive` every 50 ms, suspicion after 400 ms, `MarkIneligible`.
- Agreed fault injection (`FaultInject`, `fault_period_ms`), now proposed by any peer.
- Why Raft was replaced, and the alternatives that were considered (D73), with the comparison
  (`docs/raft-vs-shared-log.md`).
- Bully and the ring baselines (`src/baseline.rs`).
- Design log D9, D11-D12, D25, D73-D76 (and D10, D23, D47, D48, D54, D56 for the Raft design).

**Existing results to analyse:**
- `docs/raft-vs-shared-log.md`: both designs on the same machine and harness.
- `failure`, `periodic` of the Raft build (`results/sim-final3`), as the earlier design.

**On the physical machines:**
- Run the `failure` experiment at 8, 32 and 64 users (`SILENCE_NODES="worker any"`).
- Measure collisions (`slots_lost`) and the time a returning peer needs to catch up.

**Report sections:**
- Agreement among the peers without a coordinator: the shared log, and why it replaced Raft.
- Fault model, failure detection, failover behaviour.
- Agreement cost: messages, round trips, collisions; the comparison with Raft.
- Behaviour before, during and after a failure.

**Demo scenario:** server failure (`scripts/demo.sh 3`, or `rm-ctl silence`), plus an agreed fault (`rm-ctl fault`).

### Student 2: Replication, recovery and consistency

Name: ______________________

**Own and explain:**
- Durable storage of the shared log and the writer thread (`src/paxos/storage.rs`).
- Snapshots and paced catch-up.
- How a returning node proves it is current (the readiness bookmark, D74).
- The replicated state machine and its conditional commands (`src/sm.rs`).
- One accepted completion per request.
- Design log D11, D14-D19, D24, D31-D33, D44, D53.

**Existing results to analyse:**
- Recovery time against entries replayed (`failure`: `recovery_ms`, `recovery_entries`).
- `durability`.
- The 10-minute `growth` run: memory, log size, retained records.
- The lossy-link study.

**On the physical machines:**
- Run the `durability` experiment. Real disks differ most from the emulation, which shared one disk.
- Measure recovery after silences of 2, 10 and 20 s.

**Report sections:**
- Recovery protocol: what is copied, replayed or reconstructed, and how the node knows it is current.
- State convergence.
- Consistency model for incidents, resources, leases and assignments.
- Idempotency and duplicate handling.
- The cost of durability.

**Demo scenario:** server recovery (`scripts/demo.sh 4`). Show the node going from "syncing" to "ready" to eligible, and `rm-ctl check` reporting CONSISTENT.

### Student 3: Load balancing and the incident service

Name: ______________________

**Own and explain:**
- Worker election by bids: the six measurements, the cost function, the bucketed tie rule, the static and random baselines (`src/select.rs`, `src/loadmon.rs`).
- The planner: Dijkstra, Hungarian matching, scenario voting, the effort knob (`src/planner.rs`).
- Design log D4-D8, D35, D42, D43, D49, D63.

**Existing results to analyse:**
- `imbalance` (`sim-final3`).
- `scale`, the three policies on a healthy cluster (`sim-final2`).
- The 30-run weights comparison (`study30`, `study3`).
- The bucket-width study (`study2`).
- `cpuload` (`sim-final4`): bidding against real CPU load on one peer (D69).
- Bid age (`bid_age_ms`, `sim-final3`): about 6 ms at 8 users, 22 ms at 32 and 70 ms at 64. Bids are older under load, so the choice is made on staler measurements; explain what that costs.

**On the physical machines:**
- Choose the planner effort for the lab hardware (overview PDF, section 9.3).
- Run `imbalance` (an added delay) and `cpuload` (real CPU load from busy threads, `scripts/experiments.sh full cpuload`). On the emulated machines bidding gave the loaded peer 20% of the work and 722 against 587 requests per second for random (D69); check that it holds on real hardware.

**Report sections:**
- Load-balancing policy.
- Justification of the six metrics and of the weights.
- Measured comparison of metric bidding with the two baselines. Bidding wins clearly with a slow peer (751 against 96 and 30 requests per second) and not on a healthy cluster; say so.
- The incident planning service and its computational load.

**Demo scenarios:** normal operation (`scripts/demo.sh 1`) and load imbalance (`scripts/demo.sh 2`).

### Student 4: Six-machine deployment and the system architecture

Name: ______________________

**Own and explain:**
- The node's event loop and why keep-alive traffic goes first (`src/node.rs`).
- Transport and framing; lossy links (`src/net.rs`).
- Message types and the control channel (`src/types.rs`, `rm-ctl`).
- The cloud-node parallelization model: one event loop, network tasks, the log-writer thread, the planner pool.
- Design log D2, D3, D20-D22, D26, D28, D29, D59.

**Set up the six physical machines.** Follow the overview PDF, section 9.

- **Book the machines.** Choose Linux, or the native Windows procedure in section 9.7. A node inside WSL cannot be reached from other machines.
- **Prepare the network.** Fixed addresses for the cloud machines, firewall rule for port 7001.
- **Synchronise the clocks.** chrony or NTP on all six.
- **Set up SSH.** Key access from client machine 4 to the three cloud machines.
- **Deploy and start the cloud.**
  ```bash
  scripts/ssh-cluster.sh deploy
  scripts/ssh-cluster.sh clocks
  scripts/ssh-cluster.sh start
  rm-ctl status
  rm-ctl check
  ```
- **Record the environment.** CPU, cores, memory, disk, kernel and clock offsets, so the report can describe the test bed.
- **Report what failed.** `ssh-cluster.sh` has only been tried against stand-in machines. Anything that breaks on real ones should be fixed or written down.

**Report sections:**
- System architecture and the process/node model.
- Protocols and message formats, with timeouts, retries and duplicate handling.
- Which functions come from libraries and which we wrote.
- The cloud-node parallelization model.
- The test bed.

**Demo:** owns the setup. Starts the cluster, shows `rm-ctl status`, and keeps the machines running for everyone else's scenario.

### Student 5: Experiments, stress testing and the report as a whole

Name: ______________________

**Own and explain:**
- The client middleware: multicast, stable request IDs, retry with backoff, first answer wins (`src/client.rs`).
- The workload generator and experiment runner (`src/bin/rm-load.rs`).
- Statistics (`src/stats.rs`).
- The verification tools: `tools/verify_run.py`, `tools/mutation_check.py`, `tools/inspect_runs.py`.
- Design log D21, D37-D41, D45, D52, D60, D61, D64, D66.

**Existing results to analyse:**
- The complete result set: `tools/analyse.sh`, `scripts/plot.py`, the figures.
- The three outliers and their explanation (D66).
- The emulated against the quiet-machine campaigns (D64).

**On the physical machines, with Student 4:**
- Run `scripts/experiments.sh quick` first.
- Then run `scale` from three client machines at the same time (overview PDF, section 9.5).
- Verify every result set: `python3 tools/verify_run.py --all`.
- Compare the real-machine numbers with the emulation.

**Report sections:**
- Test plan and use cases, including failures and conflicts.
- Experimental methodology.
- Raw-data description.
- Plots and tables.
- Limitations: closed-loop users, the emulation, the other job on the host.
- The client parallelization model.

**Edit the report as one document:** one voice, one set of figures, consistent numbers. Also collect the "design decisions that changed" section from everyone; the design log has them.

**Demo scenario:** scale/stress, with load from three client machines and the live `rm-ctl watch`.

## For everyone

- Read `README.md`, then your entries in `docs/design-log.md`.
- Run `cargo run --release --example quickstart` and the example for your area:

  | Student | Example |
  |---|---|
  | 1 | `shared_log_in_memory`, `election_baselines` (`raft_in_memory` for the earlier design) |
  | 2 | `conflicting_claims`, `failover` |
  | 3 | `worker_election`, `planner` |
  | 4 | `failover` |
  | 5 | `quickstart` |

- **Everyone must be able to explain the whole architecture** at the demo. One walkthrough session covers it.
- **Write your own contribution paragraph** for the report: your role, what you did, which sections you wrote.
- **Review in pairs:** 1 with 2, 3 with 5, 4 with 5. Each section is read by one other student before it goes to Student 5.
- **Add any new decision to `docs/design-log.md`**, with the reason and the number.
- **Ask the instructor early** (Student 5, by Fri Oct 23), because the project text leaves these open:
  - what is submitted, and how: report format and length, repository link or archive;
  - whether the command-line client (`rm-load`, `rm-ctl watch`) is an acceptable client frontend;
  - whether the large campaign on emulated machines, plus a smaller set on the six real machines, meets the "statistically meaningful" requirement;
  - that the contribution section covers five members (the text says four).
- **Commit your work with a clear message.** The repository is public, so no student IDs, course PDFs or personal data.

## Timeline

| Date | Milestone | Who |
|---|---|---|
| Wed Oct 21 | Everyone has read their area and run their example; roles have names | all |
| Fri Oct 23 | Six machines booked; network, clocks and SSH ready; cluster starts with `ssh-cluster.sh` | 4 |
| Sun Oct 25 | Planner effort chosen; all five demo scenarios work on the real machines | 3, 4, then all |
| Tue Oct 27 | Walkthrough of the whole architecture, about two hours | all |
| Wed Oct 28 | Real-machine experiments done and verified; results committed as summaries, not raw logs | 1, 2, 3, 5 |
| Fri Oct 30 | Every report section drafted and reviewed by its pair | all |
| Sun Nov 1 | Report assembled; figures and numbers checked against the results | 5 |
| Mon Nov 2 | Full demo rehearsal on the six machines, timed | all |
| Tue Nov 3 | Final read of the report; contribution paragraphs in | all |
| Wed Nov 4, 8 PM | Submit | 5 |

## How the load compares

| Student | Code to defend | Real-machine work | Report sections | Demo |
|---|---|---|---|---|
| 1 | Shared-log agreement, faults, baselines | `failure`; collisions | 4 | Server failure, agreed fault |
| 2 | Replication, storage, state machine | `durability`; recovery after 2/10/20 s | 4 | Server recovery |
| 3 | Bidding, metrics, planner | Effort calibration; `imbalance` x2 | 4 | Normal operation, imbalance |
| 4 | Event loop, transport, types | Setting up all six machines | 4 + test bed | Setup and support |
| 5 | Client, workload, statistics, verification | Quick run, `scale` from three clients, verification | 5 + editing | Scale/stress |

Students 4 and 5 carry more coordination and less code to defend; Students 1-3 defend the most intricate code. If a role turns out heavier than expected, move one report section to the student with the lightest load.

## Not part of Phase 1

Phase 2 (discovery, peer-to-peer exchange, offline reconciliation) is due **December 5** and needs its own split. Its requirements and first design questions are in `docs/HANDOVER.md`, section 7.
