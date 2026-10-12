# Phase 1: what is required, what is done, what is missing

Written 2026-10-12, 19:15; rewritten the same day after the gaps against the survey were
worked on (design log D53-D62). Phase 1 is due **November 4, 8 PM**.

Sources: the project text (`RescueMesh_Term_Project_v2.pdf`), the team's Phase 0 survey
(`205_survey.pdf`), and the state of the code. (The two PDFs are kept out of the repository; ask a
team member for them.) Section 1 checks the project text. Section 2
checks the survey: whether the algorithms it chose were used, where the code differs, and which
parts of its evaluation plan have been run. Section 3 is what is still missing from the survey,
in one place. Section 4 is the list of what is left for Phase 1, in order.

Marks: **Done**, **Partly** (what is missing is said), **Not done**.

---

## 1. Against the project text

### 1.1 The six Phase 1 items

| Requirement | State | Notes |
|---|---|---|
| Three-node cloud and the Incident Processing and Coordination Service | Done | The plan combines severity, age, distance, resource availability and capability, as the text asks |
| Distributed election for workload assignment; justify the load metrics | Partly | Implemented with six metrics, and justified in the design log (D5-D8, D35, D42). The default weights are still an open team decision (D42) |
| Concurrent request processing; document the client and cloud-node parallelization models | Partly | Implemented. Described in the README and module comments; not yet written in a report |
| Inject server failures of up to 20 s; transparent continuation | Done | The peers agree on a victim themselves, periodically (D12); clients never name a peer |
| Server rejoin and state recovery | Done | Log replay or snapshot; a peer must prove it is caught up before it takes work (D11) |
| Stress across increasing client loads; statistically meaningful data | Partly | The campaign was cut short by a machine crash at 19:32 (D58) and was started again at 20:08 on the current code: `results/sim-final2`, 30 runs of about 10,000 requests per configuration, 1 to 128 users. It takes most of a day |

### 1.2 Design points the text calls out

| Requirement | State |
|---|---|
| Requests in flight at the time of a failure are detected, retried or completed | Done: suspicion after 400 ms, reassignment as a new attempt, client retry; overdue work also moves (D49) |
| Duplicate execution prevented or made harmless | Done: every command is conditional; one accepted completion per request (D15) |
| The recovery protocol says what is copied or replayed and how a node knows it is current | Done (D11, D14, D31) |
| Every state-changing operation has an unambiguous identifier | Done |
| Incident, resource and assignment records carry the fields listed in the text | Done |
| A client is not hardwired to one server | Done: multicast, first answer wins (D21) |
| Measure failover time and recovery time under different loads | Partly: collected at 8, 32 and 64 users by the campaign; not yet read and written up |

### 1.3 Demonstration scenarios that belong to Phase 1

| Scenario | State |
|---|---|
| Normal cloud operation: different peers elected as load changes | Done (`scripts/demo.sh`, step 1) |
| Load imbalance | Done (step 2) |
| Server failure during active workload | Done (step 3) |
| Server recovery | Done (step 4) |
| Scale/stress | Partly: scripts done; results wait for the campaign |
| **All of them on six physical machines** | **Not done.** Everything has run on one host, as processes or as emulated machines |

### 1.4 Measurements

| Required | State |
|---|---|
| Latency: mean, median, p95, p99 | Collected |
| Throughput against the number of concurrent clients | Collected |
| Election frequency, duration, message overhead | Partly: counts and bytes are in `runs.csv`; duration is now there too as `coordinator_gap_ms` (D55); not analysed |
| Load distribution and whether the policy is fair and effective | Collected |
| Behaviour before, during and after an injected failure | Collected |
| Recovery and convergence time after a rejoin | Collected |
| CPU, memory, network, queue behaviour | Done since D60: `cpu_cores` and `rss_mb` in every `runs.csv`; queue, memory and log size over time with `rm-load --sample-ms`. Memory is read on Linux only |
| Results checked against raw data, summarized and plotted | **Not done** until the campaign finishes |

### 1.5 Engineering and report

| Requirement | State |
|---|---|
| Shared design log with alternatives and reversals | Done (D1-D62) |
| Message formats, error handling, timeouts, retries, state ownership defined | Done (README) |
| Workload generator and fault-injection controls | Done |
| Clear which functions come from libraries and which we wrote | Done (README table) |
| **Version control with a clear history** | **Not done: nothing is committed** (the tree is ready: 69 files, `.gitignore` set for a public repository). The crash of Oct 12 destroyed one source file, which was recovered only because a second copy existed (D58) |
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
| Raft for a fixed group of three: terms, votes and the log survive restart; full log replication, snapshots, catch-up | `src/raft/` | Used, written for this project |
| A recovering peer becomes a worker only after its state is reconstructed and confirmed | `Node::check_ready`, `MarkEligible` | Used |
| PreVote and CheckQuorum, "to evaluate after the basic protocol works" | Both implemented and on by default; the `prevote` experiment compares | Used and evaluated (D10) |
| Authoritative reads: commit an entry of the new term, then confirm leadership with a majority | `Raft::read_index` | Used |
| `AssignIfUnassigned`, `ReassignIfCurrent`, `CompleteIfCurrent`, `ExpireIfVersion` | `CmdKind::{Assign, Reassign, Complete, ExpireLeases}` | Used. Expiry is batched |
| One accepted completion, not one execution | `sm::complete` | Used (D15) |
| Deduplication records kept in replicated state with an explicit retry horizon | `retain_ms`, 60 s | Used (D19) |
| The coordinator orders updates but does not automatically win the worker election | Yes | Used (D1) |
| Baselines for comparison: static ID and uniform random, on the same agreement layer | `Policy::{StaticId, Random}` | Used (D7) |
| Bully and compare-and-forward baselines "tested under their own assumptions" | `src/baseline.rs`: classic Bully and Chang-Roberts, in simulation | Done in simulation (D56); see 2.3 |
| Leadership transfer, tested separately from hard failure | `Raft::transfer_leadership`, `rm-ctl transfer`, `rm-load --transfer-at` | Implemented and tested (D54); the measurement is queued |

### 2.2 Where the code differs from what the survey wrote

The report should say that the proposal was changed here, and why.

| The survey said | The code does | Why / where recorded |
|---|---|---|
| "Any peer may submit the proposed winner for agreement" | Only the peer that believes it won proposes | One log entry per request in place of three (D4). Exception: for overdue work under the baselines the coordinator proposes for the winner (D49) |
| The communication term is delay (and the project text also mentions reliability towards the originating client) | Round-trip time between peers, not to the client | Stated as a limit (design log section 8, "Not fixed, by decision"). **Still open** |
| I/O term is `1 - b_i`, with `b_i` the available I/O capability | Normalized log-sync time (a slow disk costs more) | Same direction; the only I/O a peer does is the log |
| Election timeouts "chosen from measured communication and scheduling delays"; 150-300 ms "is an example, not an automatic RescueMesh setting" | 150-300 ms is the default | The study that varies them is queued (D57). Until it is read, the default is unjustified |
| For a status query "any contacted peer forwards the query to the current coordinator" | Only the coordinator answers; the others ignore it | The client multicasts, so the coordinator always receives the query itself; forwarding would add a hop |
| A conflicting version causes "retry or visible reconciliation" | Retry three times, then commit a plan that claims nothing and escalates | The visible reconciliation state belongs to client-side claims in Phase 2 (`IncidentStatus` has only `Open` and `Planned`) |

Closed since the first version of this file: the state machine now checks the configuration
version, the bucket width and the kind of evidence against the configuration in force (D53).

### 2.3 The survey's evaluation plan (section 8.5): what has been run

| Planned | State |
|---|---|
| Static-ID, uniform-random and metric-bid ranking on the same agreement layer and workloads | Done (`scale`, `imbalance`) |
| At least 30 runs per configuration, at least 10,000 requests per run, warm-up, recorded seeds, run-level confidence intervals | Running (`results/sim-final2`) |
| Balanced and uneven load: throughput, worker distribution, p50/p95/p99 | Done |
| One node silent for up to 20 s, including the coordinator; reassignment; reconstruction before eligibility | Done (`failure`, `periodic`) |
| A returning old coordinator or worker cannot commit a conflicting update or publish a superseded result | Done by tests (simulation and end to end) |
| Vary load, metric weights, collection window | Done (`scale`, D42, D43) |
| Bully and compare-and-forward baselines under their own assumptions | **Done in simulation** (D56): message counts match the survey's hand-worked cases (2 and 5 for Bully, 5 for the ring's worst case); stale takeover and two leaders under a false suspicion are shown. **Not** built into the running cloud |
| Leadership transfer tested separately from hard failure | **Implemented and tested** (D54). First look, 3 runs on a local cluster: longest gap 27-41 ms for a transfer against 180-309 ms for a failure. The 8-run study on the emulated machines is queued |
| Bid age | **Measured** since D55 (`bid_age_ms` in `runs.csv`). First look: 16-18 ms at 8 users on a local cluster. Not yet analysed |
| Coordinator replacement time recorded separately | **Measured** since D55 (`coordinator_gap_ms`): how long the peers that stayed up were without a coordinator, on their own clocks. It does not include the time to notice the failure |
| Loss of majority: updates stop, service resumes with a quorum | **Done**: simulation test and, since D57, an end-to-end test on three real nodes |
| Vary the bucket width | **Queued** (D57): 0.01, 0.05, 0.2 and 1.0, with a slow peer and on a healthy cluster |
| Vary the election timeouts | **Queued** (D57): 50-100, 150-300 and 500-1000 ms, coordinator silent for 8 s |
| Queue spread between peers | **Measured** since D60 when a run is sampled (`queue_spread`, `nodes_timeline.csv`) |
| Delay, loss, duplication and reordering | Loss and duplication: **done** on the running system (D59): an end-to-end test at 10% each, and the study `lossy` queued. Reordering: simulation only |
| Three simultaneous candidates: split votes, extra terms, time to a coordinator | Simulation tests (20 seeds); on the running system the study `coldstart` is **queued** (D61) |
| Long runs and growing request count: retained log, bid and deduplication space, coordinator utilization | **Queued** (D60): the study `growth`, one 10-minute run sampled every second |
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

**Built and tested, with the measurement queued behind the campaign**
(`tools/after_campaign.sh` runs them into `results/study2`; then
`python3 tools/study_summ.py results/study2`, and a design-log entry with the numbers)

| Study | Answers |
|---|---|
| `bucket` | Bucket width of the tie rule: 0.01, 0.05, 0.2, 1.0 |
| `election` | Election timeouts 50-100, 150-300, 500-1000 ms. **The default stays unjustified until this is read** |
| `transfer` | A planned change of coordinator against a failure |
| `lossy` | 0, 1, 5, 10% of peer messages dropped and duplicated |
| `growth` | Log, memory and retained records over a 10-minute run; queue spread; CPU |
| `coldstart` | Split votes and time to a coordinator when all three start together, 30 times |

**Measured in every new run, not yet looked at across the campaign**
`coordinator_gap_ms`, `bid_age_ms`, `first_reassigned_done_ms`, `cpu_cores`, `rss_mb`.

**Changed on purpose (state it in the report, section 2.2)**
Who proposes the winner; who answers a status query; the I/O term.

---

## 4. What is left for Phase 1, in order

1. **Commit and push the work**, in several commits that follow the order it was done in. The
   course requires a clear history, and the crash showed what an uncommitted tree risks. It does
   not need to wait for the campaign: results are not part of the repository.
2. **Read the campaign when it finishes** (`results/sim-final2`): check for "RUN FAILED", run
   `tools/summ.py`, `tools/verify_run.py --all`, `scripts/plot.py`, `tools/study_summ.py` on
   `results/study30` and `results/study2`; replace the numbers in `known-issues.md`.
3. **Decide the default cost weights** (D42) and rerun `imbalance` if they change.
4. **Run on the six physical machines**: the four demo scenarios and the key experiments.
5. **Look at the CPU and memory now recorded per run** (`cpu_cores`, `rss_mb`; D60) and report them.
6. **Read the six queued studies** (section 3) and write their results into the design log;
   decide the default election timeout and bucket width from them.
7. **Write the report**, including the deviations in 2.2 and each member's contribution section.
8. Analyse the election measurements (frequency, duration, overhead), which are collected but unread.
