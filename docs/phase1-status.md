# Phase 1: what is required, what is done, what is missing

Written 2026-10-12; updated 2026-10-20 (design log D53-D69) and 2026-10-31 (no coordinator, D73-D76).
The 2026-11-03 physical follow-up is recorded in [the six-PC report](physical-audit-2026-11-03/report.md)
and [its procedure](physical-campaign.md); consult its explicit completion status and limits.
The earlier survey evaluation and remaining-work list below predate that campaign.

Phase 1 is due **Wednesday, November 4, 8 PM**.

Sources: the project text (`RescueMesh_Term_Project_v2.pdf`), the team's Phase 0 survey
(`205_survey.pdf`), and the state of the code. (The two PDFs are kept out of the repository; ask a
team member for them.) Section 1 checks the project text. Section 2
checks the survey: whether the algorithms it chose were used, where the code differs, and which
parts of its evaluation plan have been run. Section 3 is what is still missing from the survey,
in one place. Section 4 is the list of what is left for Phase 1, in order.

Marks: **Done**, **Partly** (what is missing is said), **Not done**.

## 0. Change of 2026-10-31: no coordinator

The instructor requires that the three cloud peers have no coordinator or leader of any kind. Raft
was therefore replaced by a **leaderless shared log**: each slot of the log is decided by its own
single-decree Paxos instance among the three peers, and any peer proposes (design log D73-D76,
branch `shared-log`). Raft stays at the tag `raft-final` as the replaced design. This departs from
the survey's choice of "full Raft agreement for N2" (section 2 below), for a reason the survey could
not know; the report must say so ("changes in decisions and why").

| Before (Raft, tag `raft-final`) | Now (shared log) | Where |
|---|---|---|
| A coordinator orders every command | Any peer proposes; each slot is chosen by a majority | `src/paxos/`, D73 |
| The coordinator suspects silent peers, expires leases, moves overdue work, collects garbage, injects faults | Every ready peer does, with offsets; every command is conditional, so copies are harmless | `Node::duties`, D74 |
| Failure detection: no acknowledgement to the coordinator for 400 ms | No message at all (`Alive` every 50 ms) for 400 ms | D74 |
| A returning peer is ready after applying what the coordinator had committed | ... after applying what the first peer it hears from had chosen | D74 |
| Status reads: read index at the coordinator | A no-op through the log as a barrier, by whichever peer's turn it is | D74 |
| Leadership transfer, election timeouts, pre-vote | Not applicable (no coordinator) | D74 |
| Checked by `raft::tests` | Checked by `paxos::tests` (400 random seeds) and the mutation check | `docs/verification.md` |

The demo scenarios pass on the shared log (D76). The Raft-specific rows below (elections, timeouts,
transfer, cold starts, coordinator gap) describe the Raft build and its results.

---

## 1. Against the project text

### 1.1 The six Phase 1 items

| Requirement | State | Notes |
|---|---|---|
| Three-node cloud and the Incident Processing and Coordination Service | Done | The plan combines severity, age, distance, resource availability and capability, as the text asks |
| Distributed election for workload assignment; justify the load metrics | Done | Six metrics; the weights chosen from 30-run measurements (D42, D63); bidding against two baselines measured with and without a slow peer |
| Concurrent request processing; document the client and cloud-node parallelization models | Partly | Implemented. Described in the README and module comments; not yet written in a report |
| Inject server failures of up to 20 s; transparent continuation | Done | The peers agree on a victim themselves, periodically (D12); clients never name a peer |
| Server rejoin and state recovery | Done | Log replay or snapshot; a peer must prove it is caught up before it takes work (D11) |
| Stress across increasing client loads; statistically meaningful data | Done (emulated) | 1,621 runs on six emulated machines, 30 per configuration, 1 to 128 users; no failed request; every number recomputed from the raw data. Physical comparisons are now recorded separately in `physical-audit-2026-11-03/report.md` |

### 1.2 Design points the text calls out

| Requirement | State |
|---|---|
| Requests in flight at the time of a failure are detected, retried or completed | Done: suspicion after 400 ms, reassignment as a new attempt, client retry; overdue work also moves (D49) |
| Duplicate execution prevented or made harmless | Done: every command is conditional; one accepted completion per request (D15) |
| The recovery protocol says what is copied or replayed and how a node knows it is current | Done (D11, D14, D31) |
| Every state-changing operation has an unambiguous identifier | Done |
| Incident, resource and assignment records carry the fields listed in the text | Done |
| A client is not hardwired to one server | Done: multicast, first answer wins (D21) |
| Measure failover time and recovery time under different loads | Done: at 8, 32 and 64 users (`sim-final3`) |

### 1.3 Demonstration scenarios that belong to Phase 1

| Scenario | State |
|---|---|
| Normal cloud operation: different peers elected as load changes | Done (`scripts/demo.sh`, step 1) |
| Load imbalance | Done (step 2, an added delay); also measured with real CPU load on one peer (`cpuload`, D69) |
| Server failure during active workload | Done (step 3) |
| Server recovery | Done (step 4) |
| Scale/stress | Partly: scripts done; results wait for the campaign |
| **All of them on six physical machines** | **See dated physical evidence.** The 2026-11-03 campaign covers the three cloud / three client deployment; its report states which trials and repetitions completed |

### 1.4 Measurements

| Required | State |
|---|---|
| Latency: mean, median, p95, p99 | Collected |
| Throughput against the number of concurrent clients | Collected |
| Election frequency, duration, message overhead | Done (D69): one election per fault, about 7 vote messages (250-290 bytes), 12 ms without a coordinator after giving up on the old one; no election in 630 healthy runs; bidding about 5.7 messages per request |
| Load distribution and whether the policy is fair and effective | Done: shares per peer in every run; a slow or CPU-loaded peer gets 3% or 20% of the work under bidding, 33% under random (D64, D69) |
| Behaviour before, during and after an injected failure | Collected (`sim-final3`) |
| Recovery and convergence time after a rejoin | Collected |
| CPU, memory, network, queue behaviour | Done since D60: `cpu_cores` and `rss_mb` in every `runs.csv`; queue, memory and log size over time with `rm-load --sample-ms`. Memory is read on Linux only |
| Results checked against raw data, summarized and plotted | Done: `tools/analyse.sh`, `scripts/plot.py`, the overview PDF |

### 1.5 Engineering and report

| Requirement | State |
|---|---|
| Shared design log with alternatives and reversals | Done (D1-D69) |
| Message formats, error handling, timeouts, retries, state ownership defined | Done (README) |
| Workload generator and fault-injection controls | Done |
| Clear which functions come from libraries and which we wrote | Done (README table) |
| Version control with a clear history | Done | Public repository; course PDFs, personal data and results kept out |
| **Phase 1 report** | **Not started.** The material exists in the README, the design log, `known-issues.md` and `verification.md` |
| **Contribution section for each member** | **Not started** |
| Every member can explain the architecture at the demo | For the team. The seven programs in `examples/` are a way in |

---

## 2. Against the Phase 0 survey

### 2.1 Were the chosen algorithms used?

Yes. The survey concludes with "metric bidding for N1 and full Raft agreement for N2 and shared
records" (section 9), and that is what the code does.

| The survey proposed | In the code | State |
|---|---|---|
| Cost of a server, Equation (1): weighted sum of queue, CPU, delay, service time, I/O and reliability, each in [0, 1] | `select::cost_micros`, `loadmon::components` | Used. Integers (millionths) in place of real numbers, so that every replica computes the same value (D6) |
| Tie rule, Equation (2): bucket the cost, then order by (bucket, nonce, node ID) | `select::winner_metric` | Used as written |
| `BID(requestId, attempt, nodeId, cost, sampleVersion, nonce)` | `types::Bid` | Used, plus a `round` number for a retry before any assignment commits |
| The assignment carries the bid set, the missing bids and the configuration version; the state machine checks distinct eligible bidders, costs in [0, 1], the winner by Equation (2), and the configuration version | `Selection::Metric`, `select::validate` | Used. The configuration version, bucket width and policy are checked since D53 |
| Raft for a fixed group of three: terms, votes and the log survive restart; full log replication, snapshots, catch-up | `src/raft/` | Used until 2026-10-31; **replaced** by the leaderless shared log (`src/paxos/`, D73) at the instructor's request. Kept for comparison |
| A recovering peer becomes a worker only after its state is reconstructed and confirmed | `Node::check_ready`, `MarkEligible` | Used |
| PreVote and CheckQuorum, "to evaluate after the basic protocol works" | Both implemented and on by default; the `prevote` experiment compares | Used and evaluated (D10) |
| Authoritative reads: commit an entry of the new term, then confirm leadership with a majority | `Raft::read_index` | Replaced on the shared log by a no-op barrier through the log (D74) |
| `AssignIfUnassigned`, `ReassignIfCurrent`, `CompleteIfCurrent`, `ExpireIfVersion` | `CmdKind::{Assign, Reassign, Complete, ExpireLeases}` | Used. Expiry is batched |
| One accepted completion, not one execution | `sm::complete` | Used (D15) |
| Deduplication records kept in replicated state with an explicit retry horizon | `retain_ms`, 60 s | Used (D19) |
| The coordinator orders updates but does not automatically win the worker election | Yes | Used (D1) |
| Baselines for comparison: static ID and uniform random, on the same agreement layer | `Policy::{StaticId, Random}` | Used (D7) |
| Bully and compare-and-forward baselines "tested under their own assumptions" | `src/baseline.rs`: classic Bully and Chang-Roberts, in simulation | Done in simulation (D56); see 2.3 |
| Leadership transfer, tested separately from hard failure | `Raft::transfer_leadership` (Raft build only) | Implemented, tested and measured on the Raft build (D54): longest gap 29 ms against 206 ms for a failure. Not applicable to the shared log |

### 2.2 Where the code differs from what the survey wrote

The report should say that the proposal was changed here, and why.

| The survey said | The code does | Why / where recorded |
|---|---|---|
| "Any peer may submit the proposed winner for agreement" | Only the peer that believes it won proposes | One log entry per request in place of three (D4). Exception: for overdue work under the baselines a peer that sees it overdue proposes for the winner (D49, D74) |
| The communication term is delay (and the project text also mentions reliability towards the originating client) | Round-trip time between peers, not to the client | Stated as a limit (design log section 8, "Not fixed, by decision"). **Still open** |
| I/O term is `1 - b_i`, with `b_i` the available I/O capability | Normalized log-sync time (a slow disk costs more) | Same direction; the only I/O a peer does is the log |
| Election timeouts "chosen from measured communication and scheduling delays"; 150-300 ms "is an example, not an automatic RescueMesh setting" | 150-300 ms is the default | Measured at five ranges (D65): 100-200 ms shortens the outage with no extra elections on emulated machines; to be re-tested on real machines before the default changes |
| For a status query "any contacted peer forwards the query to the current coordinator" | Only the coordinator answers; the others ignore it | The client multicasts, so the coordinator always receives the query itself; forwarding would add a hop |
| A conflicting version causes "retry or visible reconciliation" | Retry three times, then commit a plan that claims nothing and escalates | The visible reconciliation state belongs to client-side claims in Phase 2 (`IncidentStatus` has only `Open` and `Planned`) |

Closed since the first version of this file: the state machine now checks the configuration
version, the bucket width and the kind of evidence against the configuration in force (D53).

### 2.3 The survey's evaluation plan (section 8.5): what has been run

| Planned | State |
|---|---|
| Static-ID, uniform-random and metric-bid ranking on the same agreement layer and workloads | Done (`scale`, `imbalance`, `cpuload`) |
| At least 30 runs per configuration, at least 10,000 requests per run, warm-up, recorded seeds, run-level confidence intervals | Running (`results/sim-final2`) |
| Balanced and uneven load: throughput, worker distribution, p50/p95/p99 | Done |
| One node silent for up to 20 s, including the coordinator; reassignment; reconstruction before eligibility | Done (`failure`, `periodic`) |
| A returning old coordinator or worker cannot commit a conflicting update or publish a superseded result | Done by tests (simulation and end to end) |
| Vary load, metric weights, collection window | Done (`scale`, D42, D43) |
| Bully and compare-and-forward baselines under their own assumptions | **Done in simulation** (D56): message counts match the survey's hand-worked cases (2 and 5 for Bully, 5 for the ring's worst case); stale takeover and two leaders under a false suspicion are shown. **Not** built into the running cloud |
| Leadership transfer tested separately from hard failure | **Done** (D54, `results/study2`): longest gap 29 ms for a transfer against 206 ms for a failure |
| Bid age | **Measured** (`bid_age_ms`, `sim-final3`): about 6 ms at 8 users, 9 ms at 16 with a slow peer, 22 ms at 32 and 70 ms at 64. Bids get older as load grows; the report should discuss it |
| Coordinator replacement time recorded separately | **Measured** since D55 (`coordinator_gap_ms`): how long the peers that stayed up were without a coordinator, on their own clocks; 12 ms on average after a coordinator failure. It does not include the time to notice the failure. Wrong in `periodic` runs until D69 |
| Loss of majority: updates stop, service resumes with a quorum | **Done**: simulation test and, since D57, an end-to-end test on three real nodes |
| Vary the bucket width | **Done** (D57, D65): 0.01-0.2 the same; 1.0 gives a slow peer a third of the work; 0.05 kept |
| Vary the election timeouts | **Done** (D65): 50-100, 75-150, 100-200, 150-300 and 500-1000 ms, coordinator silent for 8 s |
| Queue spread between peers | **Measured** since D60 when a run is sampled (`queue_spread`, `nodes_timeline.csv`) |
| Delay, loss, duplication and reordering | Loss and duplication: **done** on the running system (D59, study `lossy`): 0-10% costs latency and throughput, never correctness. Reordering: simulation only |
| Three simultaneous candidates: split votes, extra terms, time to a coordinator | Simulation tests (20 seeds) and **done** on the running system (D61, study `coldstart`): 30 of 30 cold starts elected in term 1, after 205 ms on average |
| Long runs and growing request count: retained log, bid and deduplication space, coordinator utilization | **Done** (D60, study `growth`): memory, log size and retained records flat after two minutes of a 10-minute run |
| Worker failover time "from fault injection to a committed replacement assignment"; first accepted completion of an affected request | The second is **measured** since D61 (`first_reassigned_done_ms`). The commit time of the replacement itself is not recorded; it precedes that by one plan |
| "If metric bids do not improve load distribution enough to offset their cost, we will revise the choice" | Answered so far in favour of bidding (640 against 474 req/s at 16 users on the emulated machines, older code); to be confirmed by the campaign |

---

## 3. What is still missing from the survey

Everything the survey proposed or planned that the project does not yet have, in one list.
Six items were open after the first pass; each was judged on whether the survey promised it and
whether it is worth doing (design log D59-D62).

**Judged and not done (state it in the report)**
1. **Delay and reliability towards the originating client** in the bid. Not promised: the survey
   says "communication delay" without saying to whom, and the project text says the criteria
   "may include" it. Not worth it here: all clients share a LAN with all peers, it needs a
   client ping protocol, and the term weighs 5% (D62).
2. **Bully and the ring in the running cloud.** They are simulations only, because neither
   replicates state (D56).
3. **A visible reconciliation state** for conflicts that cannot be resolved. Phase 2.
4. **Reordering on the running system.** One TCP link does not reorder; the simulation covers it.
5. **The commit time of a replacement assignment.** The first answer for a reassigned request is
   measured instead (D61).

**Built, tested and measured** (`results/study2`, `study3`; design log D63-D66)

| Study | Answer |
|---|---|
| `bucket` | 0.01-0.2 behave the same; 1.0 (the nonce alone) gives a slow peer a third of the work. 0.05 kept |
| `election` | Outage roughly proportional to the timeout (151 ms at 100-200 against 222 at 150-300); extra elections at 50-100. 150-300 kept until re-tested on real machines (D65) |
| `transfer` | A planned hand-over interrupts service for 29 ms against 206 ms for a failure |
| `lossy` | 1-10% lost and doubled peer messages cost latency and throughput, never correctness |
| `growth` | Memory, log size and retained records flat after two minutes of a 10-minute run |
| `coldstart` | 30 of 30 cold starts elected a coordinator in term 1, after 205 ms on average |

`coordinator_gap_ms`, `bid_age_ms`, `first_reassigned_done_ms`, `cpu_cores` and `rss_mb` are in
every run of `sim-final3`; the report should use them.

**Changed on purpose (state it in the report, section 2.2)**
Who proposes the winner; who answers a status query; the I/O term.

---

## 4. What is left for Phase 1, in order

The work is divided among five students, with a timeline, in `docs/phase1-remaining-work.md`.

1. **Run on the six physical machines** (`docs/physical-testing.md`): the demo scenarios first,
   then `imbalance`, `cpuload`, `failure`, `scale` and `durability`, and the election-timeout re-check (D65).
2. **Choose the planner effort** for the lab hardware.
3. **Write the report**, including the deviations in 2.2, the items left out in section 3, and
   each member's contribution section.
4. **Rehearse the demo** on the six machines; every member must be able to explain the architecture.
5. **Confirm the new default cost weights** as a team (D63).
