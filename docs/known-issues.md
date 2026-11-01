# Known issues and open work

Current as of 2026-11-01 (D82). This file says what is open now.

**Since 2026-11-01 the cloud has a directory** (branch `pubsub-middleware`, design log D77-D82): a
full copy on each peer, kept in step without the log, and claims decided by the resources. A node
uses it to plan only when started with `--resources directory`; the default is still the Phase 1
path. Item 13 and the last part of section 3 are about it.

**Since 2026-10-31 the cloud has no coordinator** (branch `shared-log`, design log D73-D76): Raft was
replaced by a leaderless shared log at the instructor's request. Sections 1 and 4 report results of the
Raft build (tag `raft-final`); the comparison of both builds on one machine is in
`docs/raft-vs-shared-log.md`. Items about elections and the coordinator no longer apply to `rm-node`. How each thing was found and
decided is in `docs/design-log.md` (D1-D72); what is tested is in `docs/verification.md`; how to
work on this machine is in `docs/HANDOVER.md`.

Earlier versions of this file listed eleven issues (B1-B11) seen on the first development laptop.
All are closed or explained; section 5 says how, so that the old labels in the design log still
resolve.

---

## 1. Measurements: finished

The emulated-machine measurements below are complete and checked against their raw data.
The separate Windows dashboard audit is also complete (D70-D72; section 4):

| Result set | What | Runs |
|---|---|---|
| `results/sim-final2` | Full campaign (Oct 12-13): `prevote`, `scale`, `durability` used from here | 1,380 |
| `results/sim-final3` | `imbalance`, `failure`, `periodic` repeated on a quiet machine with the current default weights (D64) | 241 |
| `results/sim-final4` | `cpuload`: real CPU load on one peer, 30 runs per policy (Oct 20, D69) | 90 |
| `results/check-d68` | 10 `periodic` runs that check the `coordinator_gap_ms` fix (D69); not for throughput | 10 |
| `results/study2`, `study3`, `study30` | Parameter studies: weights, bucket width, election timeouts, transfer, lossy links, growth, cold starts | 219 |

No request failed and no run ended with diverging replicas. The result sets live in WSL under
`~/rm/results`. Summaries without the per-request logs are copied to `results/` in the Windows
checkout with `tools/fetch_results.sh`; `results/` is git-ignored. To produce every summary, run
`tools/analyse.sh`.

## 2. Open

| # | Item | Notes |
|---|---|---|
| 1 | **Real separate machines** | Nothing has run on more than one physical machine. The procedure is in `docs/physical-testing.md`. `scripts/ssh-cluster.sh` has only been tried against stand-in machines (D67). |
| 2 | **The Phase 1 report** and each member's contribution section | Not started. The work is divided in `docs/phase1-remaining-work.md`. |
| 3 | ~~Election timeout~~ | No longer applies: the shared log has no elections (D73). The Raft build kept 150-300 ms (D65). |
| 3a | **Shared log measured on one machine only** | `docs/raft-vs-shared-log.md` is a quick comparison (about 5 runs per configuration) on this laptop. The full campaign and the physical machines are still to do. |
| 4 | **Planner effort for the demo machines** | 300 was chosen on a laptop. Pick a value for the lab hardware (`docs/physical-testing.md`, section 3). |
| 5 | **Default cost weights changed** | 250/100/50/500/50/50 since D63. The team should confirm it. |
| 6 | **Untested setting** | Imbalance caused by a slow disk on one peer. (Closed on Oct 20, D69: the suspicion timeout at 64 and 128 users, no false suspicion in 630 runs; CPU shortage on one peer, the `cpuload` experiment.) |
| 7 | **A burst can herd** | A burst of simultaneous requests can still all go to one peer (D35). The behaviour is unchanged; the test no longer asserts otherwise (D52). |
| 8 | ~~One fix without a test~~ | Closed on Oct 20 (D69): `a_conflicting_completion_in_the_log_twice_starts_one_new_plan`, also in the mutation check. |
| 9 | **Another job on the test host** | A mutation-testing job (`pmu-heavy2.service`) shares the WSL machine and restarts by itself. It loaded the host during the first three experiments of the campaign, which were therefore repeated (D64). Check the load average before measuring. |
| 10 | **The machine crashed once** | Oct 12, 19:32, cause unknown (D58). |
| 11 | **Parts of the survey's plan left out** | Delay to the client in the bid; Bully and ring in the running cloud; reordering on the running system. Each was judged not worth doing (D62), and the report must say so. |
| 12 | **Phase 2** | The discovery/presence service and claiming are built (D77-D82, `docs/directory-design.md`). Not started: direct P2P exchange, dissemination, offline support, the visible reconciliation state. Requirements: `docs/HANDOVER.md`, section 7. |
| 13 | **Directory not measured yet** | Query time at 100, 1,000 and 5,000 clients; convergence with and without loss; recovery after 20 s of silence; heartbeat cost; claim latency, refusals and replans; incident service before and after. The heartbeat (2 s), expiry (6 s), claim margin (500 ms) and lease (1,000 ms) are starting values, to be set from measurements on the machines of the final tests (D80, D82). Two local runs so far (D82): no failure, no late acceptance. |

## 3. Limits accepted by decision (state them in the report)

- Three fixed peers, no membership change; progress needs two.
- Every slot of the shared log costs two round trips to a majority and two disk syncs. Peers that
  propose at the same moment collide on the same slot; the losers retry in the next one
  (`slots_lost`). Equal rounds are broken by node ID, so under contention node 3's proposals win
  more often (D76). A slot carries a batch of up to 512 commands, which absorbs much of this.
- A slot left half-decided by a peer that died pauses applying for everyone until it is fetched
  from a peer or filled (150 ms plus 50 ms per node ID).
- A peer that lost its disk does not vote until it has caught up from both others and waited 2 s.
  It can still have forgotten a promise or an accepted value given just before the loss (the same
  class of limit as `--no-fsync` below). If one of the other two is down meanwhile, there is no
  majority until it returns.
- A status read costs a no-op slot in the log (the barrier); reads and resource offers are also
  started by the second and third peer in turn after 100 and 200 ms, so a read may be answered
  more than once (the client uses the first answer).
- A replaced worker may still finish its plan; the result is rejected. The cost is wasted CPU.
- The control channel (`rm-ctl`) has no authentication, and peer messages are not authenticated.
- Bully and the ring are compared with Raft in simulation only; they are not part of the running cloud (D56).
- Raft is kept compiled for comparison (`src/raft/`, tag `raft-final`) but `rm-node` does not use it.
- A recovering node's `bid_retries` counter is inflated by rounds it opens while replaying (D52).
- The delay term in a bid is round-trip time between peers, not to the originating client.
- A snapshot is sent as one message.
- `--no-fsync` plus an operating-system crash can lose promises and accepted values a peer had
  already reported; Paxos assumes that never happens, so a chosen value could then be lost.
- How long completed requests are kept for duplicate detection, and when incidents and offers
  expire, still compare clocks of different machines. Those times are 60 s to an hour, so a skew of
  seconds does not matter. Work timeouts, lease expiry and fault duration no longer depend on
  clock agreement (D25, D44).
- Latency is measured with closed-loop users: during a stall a user waits instead of sending more,
  so a stall delays requests rather than piling them up.
- `p99_during_fault_ms` in results produced before 2026-10-12 is too low (D39).

The directory and claims (D77-D82):
- The three directory copies can differ for up to one heartbeat (2 s). The table only finds
  candidates; a stale copy costs at most a refused claim.
- A lost `Leave` leaves the row in place until it expires (6 s).
- A resource must be online to be claimed.
- One `rm-load` process may host many simulated clients behind one listener and route claims by
  client ID (the simulation shortcut, D79); their rows share `host:port`.
- In directory mode a lease starts when the resource grants it, not when the log accepts the plan.
  A plan accepted after its leases ended is counted (`late_acceptances`) and logged, not prevented.
- In directory mode a plan item names its owner (`resource` is the owner's client ID); the item
  number is in the `CompleteClaimed` log entry, not in the answer to the client.
- The directory is in memory only: after a restart, heartbeats rebuild it within one heartbeat.
- Directory messages from clients are checked for size and range but not authenticated: a client
  can publish a row under another client's ID.

## 4. Results

The [20 October local dashboard evaluation](dashboard-audit-2026-10-20/report.md) is a separate
Windows laptop study: 702 controlled runs, 9,978,139 measured operations, 90 dedicated protocol
trials and 2,106 retained-log checks. No requests failed or replica divergence was observed;
700 runs compared three replicas and two final periodic-fault runs compared two. D71 fixes the
pre-vote ballot deadline; D72 records the completed focused retest, browser checks and limits. The older emulated-machine results below use different
conditions and should not be compared directly with laptop throughput or read as a universal metric-policy advantage.

These are the final results from the emulated six machines. 30 runs per configuration, mean with
the 95% confidence interval, each run one sample. Figures and the full discussion are in the
overview PDF (`python tools/overview/build.py`) and in design log D63-D66.

| Question | Result |
|---|---|
| One slow peer, 16 users (`sim-final3`) | Metric bidding 751 +- 21 req/s, p99 83 ms, the slow peer gets 3% of the work. Random 96 req/s (p99 545 ms), static 30 req/s |
| Healthy cluster, metric against random (`sim-final2`) | 16 users: 647 against 691 req/s. 32 users: 724 against 725. 64 users: 682 against 662. 128 users: 603 against 591. Bidding brings no gain without imbalance. An older campaign showed bidding ahead; on the final code it is not (D66) |
| Healthy cluster, highest-ID policy | Saturates one peer: 439 req/s at 16 users, 368 at 128 |
| Cost weights, one slow peer (30 runs each) | New default 759 +- 14 against old 672 +- 9 req/s; p99 80 against 186 ms. Healthy: 887 +- 9 against 903 +- 19 (no difference) |
| Coordinator silent for 2-20 s (`sim-final3`) | Longest gap without an answer 225 / 211 / 224 ms at 8 / 32 / 64 users (worst 306). Rejoin 0.5-0.8 s. First answer for a reassigned request after 0.66-0.70 s |
| Periodic agreed faults, 60 s runs | Longest gap 165 ms at 16 users and 185 ms at 64 (worst 330); 615 and 662 req/s |
| Pre-vote | 0 elections per run with it, 38.7 without, 37.6 without pre-vote and check-quorum; longest gap 27 against 487 ms |
| Cost of log sync | 1 user: 92 against 129 req/s without sync. 128 users: 606 against 586 (no cost) |
| Election timeout, coordinator silent | Longest gap 103 / 131 / 151 / 222 / 629 ms for 50-100 / 75-150 / 100-200 / 150-300 / 500-1000 ms; extra elections only at 50-100 |
| Real CPU load on one peer, 16 users (`sim-final4`) | Metric bidding 722 +- 22 req/s, p99 47 ms, the loaded peer gets 20% of the work. Random 587 +- 6 req/s (p99 63 ms, 33%), static 225 +- 14 req/s (p99 95 ms) |
| Election overhead (`sim-final3/failure`) | One election per fault; 6.6-7.6 vote messages (250-290 bytes) per election; peers that stayed up were without a coordinator for 12 ms on average (at most 29). On a healthy cluster: no election in 630 runs up to 128 users; bidding costs about 5.7 messages per request |
| Bid age (`sim-final3`) | About 6 ms at 8 users, 9 ms at 16 with a slow peer, 22 ms at 32, 70 ms at 64 |
| Bucket width | 0.01-0.2 the same (about 705 req/s with a slow peer); 1.0 (nonce only) 95 req/s |
| Leadership transfer against failure | Longest gap 29 against 206 ms |
| Lost and duplicated peer messages | 0 / 1 / 5 / 10%: 892 / 816 / 545 / 350 req/s, p99 32 / 165 / 209 / 318 ms, no failed request, no election |
| Cold starts of all three, 30 times | Coordinator after 205 ms on average (at most 275), always in term 1 |
| 10 minutes at 32 users | 682,284 requests (1,137 req/s, 6.1 cores for three nodes); memory flat at about 225 MB per node after two minutes; log compacted to 5 MB; at most 79,716 request records kept |

Log sync time bounds throughput; compare runs only at similar `fsync_ms` (a column in `runs.csv`).

## 5. What became of B1-B11

| Old label | Outcome |
|---|---|
| B1 disk stalls caused false elections | Rare on this machine, and harmless now: the 90 imbalance runs of `results/sim-full` contain 4 log syncs of 100 ms or more and no election. The protection (D9) is also tested in simulation. |
| B2 vote written on the event loop | Fixed (D23). |
| B3 noisy tail latency | Not a protocol effect. p99 is stable between identical runs on the new machine. |
| B4 throughput differed between cluster instances | Explained: log sync time, 2-8 ms (see above). Within one instance the spread is about 3%. |
| B5 metric slower than random on a healthy cluster | No longer true: metric was faster at every load on the emulated machines. |
| B6 weights, bid window, suspicion timeout were guesses | Measured (D42, D43). One decision open: section 2, item 1. |
| B7 a returning node is not elected for a few seconds | About 1 s now, with or without the reliability term (D43). |
| B8 CPU load injection affects every peer on one machine | Environmental. Use `rm-ctl slow` on one machine, `burn` only on separate machines. |
| B9 recovery time varies | It is the time to replay missed entries. `runs.csv` has `recovery_entries` and `recovered`. |
| B10 `--no-fsync` plus a crash strands a node | The node is repaired (D24). Still unsafe in principle: section 3. |
| B11 a test hung under a deliberate bug | It was a real protocol loop, not the harness. Fixed (D24). |
