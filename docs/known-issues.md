# Known issues and open work

Current as of 2026-11-02 (D94), with Phase 2 items added on 2026-11-20 (D145). This file says what is
open now.

**Since 2026-11-17 Phase 2 is under way** (`docs/phase2-work-distribution.md`). Student 5's part
(subscriptions, subscribed zones, "changes since", client-side faults; design log D140-D145) is on the
branch `p2-directory`. Items 15 and 16 are about it.

**Since 2026-11-01, in directory mode the worker is chosen without the log** (branch `direct-bidding`,
design log D84-D94): the cheapest bidder starts at once, the client's middleware takes the first plan,
and the shared log only records outcomes in the background. Item 14 and the end of section 3 are about
it; the measurement is in `docs/direct-bidding-measurements.md`.

**Since 2026-11-01 the cloud has a directory** (branch `pubsub-middleware`, design log D77-D83): a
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
| 1 | **Real separate machines** | The finite six-PC campaign is now recorded in `physical-audit-2026-11-03/report.md` and `physical-campaign.md`. Long soaks, larger repeat counts and physical power-loss tests remain outside its scope. |
| 2 | **The Phase 1 report** and each member's contribution section | Not started. The work is divided in `docs/phase1-remaining-work.md`. |
| 3 | ~~Election timeout~~ | No longer applies: the shared log has no elections (D73). The Raft build kept 150-300 ms (D65). |
| 3a | **Shared log measured on one machine only** | `docs/raft-vs-shared-log.md` is the earlier laptop comparison. `physical-audit-2026-11-03/report.md` adds three-repeat physical comparisons of Raft, Paxos cloud and direct directory paths; it does not claim a 30-repeat physical campaign. |
| 4 | **Planner effort for the demo machines** | 300 was chosen on a laptop. Pick a value for the lab hardware (`docs/physical-testing.md`, section 3). |
| 5 | **Default cost weights changed** | 250/100/50/500/50/50 since D63. The team should confirm it. |
| 6 | **Untested setting** | Imbalance caused by a slow disk on one peer. (Closed on Oct 20, D69: the suspicion timeout at 64 and 128 users, no false suspicion in 630 runs; CPU shortage on one peer, the `cpuload` experiment.) |
| 7 | **A burst can herd** | A burst of simultaneous requests can still all go to one peer (D35). The behaviour is unchanged; the test no longer asserts otherwise (D52). |
| 8 | ~~One fix without a test~~ | Closed on Oct 20 (D69): `a_conflicting_completion_in_the_log_twice_starts_one_new_plan`, also in the mutation check. |
| 9 | **Another job on the test host** | A mutation-testing job (`pmu-heavy2.service`) shares the WSL machine and restarts by itself. It loaded the host during the first three experiments of the campaign, which were therefore repeated (D64). Check the load average before measuring. |
| 10 | **The machine crashed once** | Oct 12, 19:32, cause unknown (D58). |
| 11 | **Parts of the survey's plan left out** | Delay to the client in the bid; Bully and ring in the running cloud; reordering on the running system. Each was judged not worth doing (D62), and the report must say so. |
| 12 | **Phase 2** | Merged on `p2-integration` (2026-12-01): the discovery/presence service and claiming (D77-D83); subscriptions, subscribed zones and "changes since" (D140-D145); the peer contract, `SimLinks`, the TCP peer link, `PeerHost` and the no-P2P-at-the-servers bench (D100-D104); dissemination: the split list with acknowledgements and one repair, random push as the comparison (D110-D115); offline clients, held updates and reconnection (D120-D126); claims made offline, conflicts and the `Reconciling` state, with offline claims connected to reconciliation (D130-D139); presumed abort, the incident view and the Phase 2 workload with its campaign (D150-D159). Requirements: `docs/HANDOVER.md`, section 7. Division of the work: `docs/phase2-work-distribution.md`. |
| 14 | **Directory mode without the log: on one machine only, and option A or B still open** | The measurement against the tag `log-in-path` and against no recording (`docs/direct-bidding-measurements.md`, D94) ran on one laptop, three nodes in WSL sharing its CPU. The lab PCs (on the wired network) are still to do with `tools/direct_compare.sh`. The user chooses between option A (Paxos records nobody waits for, built) and option B (each server's own list of facts, copied on return; not built) from these numbers. |
| 15 | **A background record is lost only if every server that has the `Take` restarts first** (found 2026-11-20, D145; corrected 2026-12-03, D163) | This item said that a node drops a command it cannot get chosen within 40 tries, 6 s. It stops counting tries, but the command stays in the proposer's queue until a slot is chosen with it: a new test keeps two servers silent for 9 s while plans are taken, and afterwards every log holds every one of them. The queue is in memory, so a restart of its server loses it; the client's `Take` goes to all three servers and each of them submits the record if the log does not show it, so all that had it must restart before the log has it. |
| 16 | **Student 5's API: six additions proposed, not decided** | `docs/student5-work.md`, section 8: a "view complete" event, a bounded event channel, `changes_since` with its own request IDs, the current index alone, a cut on one server, collected incidents reported (a wire change). None is needed for the merge; without them the other roles use the workarounds in `docs/directory-design.md`, section 9. |
| 13 | **Directory parameter qualification** | Quick runs, loopback, no network delay (`docs/directory-measurements.md`, D83): every measurement of the project text is there, and incident service shows no cost. Physical query, lossy-convergence and recovery runs are now retained in `physical-audit-2026-11-03/supplement/`. Claim-margin/lease qualification across long disk pauses remains separate work. One run of ten had 5 late acceptances during a 3.7 s disk pause. |
| 17 | **One `rm-load` process carries about 1,000 P2P peers** (found 2026-11-29, D155 campaign 3) | All the workload's peers run on one thread. Over TCP its inbox fills at 2,000 peers and under stress, and the link drops what arrives while it is full (by design, D102): at 2,000 peers every summary still arrives through resends, with a P2P p50 of 22 ms; under stress 48% of the pairs measured at the end had arrived. A limit of the harness, not of the link (`p2p_drops` in the summary says why each frame was dropped). For P2P at larger scale, put the peers in several processes (one per lab PC), or spread the world over threads. Since student 2's gossip (campaign 4, 2026-12-01) a news item costs 4.5 frames at every scale, and 2,000 peers no longer overload the thread (P2P p50 8.6 ms, 962 updates held a run); under stress it still falls behind (88% of the pairs arrived). `--peer-threads K` spreads them over K threads (D164): item 19. |
| 18 | ~~A mutation that student 5's test catches only sometimes~~ | Closed on 2026-12-03 (D160). `reconnecting_after_a_cut_always_subscribes_again` (`src/client.rs`, group `p2-directory`) needs the link's writer and `set_cut(false)` to run at the same moment on two threads, so on a busy machine it missed the writer emptying its whole queue while cut (1 of 7 runs caught it on 2026-12-01, 0 of 8 on 2026-12-03, although the baseline's run of the evening before caught it). The test hook proposed here was added: `reconnecting_while_a_frame_is_being_dropped_subscribes_again` reconnects the client while the writer drops a frame, every time, and the mutation entry now names it. Student 5 has not reviewed it yet. |
| 19 | ~~1,000 peers in one process over four zones do not keep up~~ (lab, 2026-12-02, commit `61b5c37`, T6) | Closed on 2026-12-03 by `rm-load --peer-threads` (D164). One client PC, four zones, a report every 2 s per peer: each report goes to about 250 listeners, so one world thread handled about 250,000 envelopes a second and received 9.3% of them (32 to 41% in the repeat). With two threads or more everything arrives (3.4 million summaries in 30 s), 2.00 envelopes per listener, no repair, nothing dropped; P2P p99 18 to 19 ms with four threads. Lab step `t9`; `t8` runs the same peers as three processes. The step `t6` itself still runs with one thread and says PASS, because it checks only that the runs finished: the sheet carries the verdict. |
| 20 | ~~A server with a full queue makes the others wait for its bid~~ (measured on the lab PCs, 2026-12-03, D161) | Closed on 2026-12-03 (D162): a server with no room says so at once (`NoBid`), and a request that nobody has room for is refused (`Busy`), so beyond capacity the service answers what it can and refuses the rest (median 1 ms) instead of collapsing. Before: at 256 users the median election took 19.7 ms instead of 0.2 ms; at 5,000 requests/s offered, 85% timed out and the service did not recover in the minute after. |
| 21 | ~~Owners that cannot be reached and a client that is gone~~ (found in the demo on the lab PCs, 2026-12-03) | Reduced on 2026-12-03 (D165): the time the other servers allow for an attempt doubles with each one (5, 10, 20, 40 s). With unreachable owners and a client that is gone, two plans are made instead of one every 5 s, and the request is released 7.1 s after the first. |
| 22 | **`a_server_that_was_slow_gets_work_again` needs CPU time** (`tests/direct.rs`, 2026-12-03) | It asserts a share of the work over 1.5 and 2 s. At `nice 15` on a machine with no idle core it failed, run alone, in 12 of 100 runs on the baseline `61b5c37` and in 11 of 100 on the final code; with the whole file (eight tests in one process) a test failed in 9 of 120 runs on the baseline and in 22 of 120 on the final code (p = 0.02, not explained for certain: the silence tests answer more requests per second on the final code and leave less CPU time); at normal priority on the same busy machine 0 of 65 (final: 25 alone, 40 with the whole file) and 0 of 40 (baseline, the whole file). |
| 23 | **At 10% packet loss on every link the log lags** (emulated network, 2026-12-03, D167, D168, D172) | TCP carries about 16 KB/s between two servers there (measured; 3.5 MB/s at 5% loss, and 148 KB/s at 5% loss with 30 ms each way). Clients are answered directly and no request failed, but the background records fall behind for as long as the load lasts, and an incident whose client crashed in that time may get no plan before its retries end. Nothing is lost: the queue is kept, and it catches up when the loss ends. Since D172 the log's large messages no longer hold up the bids (p50 about 100 ms there, against 200 before). A network limit; a smaller or a compressed log entry would move it. |
| 24 | **With a round trip above about 200 ms the log lags and a crashed client's incident waits** (emulated network, 2026-12-03) | Since D168 the log makes progress at any round trip (before: none above 200 ms), at about one slot per two round trips. Every slot carries up to 512 commands, so the lag is seconds and does not grow without bound at the load tested (16 users). |
| 25 | ~~A server back from a silence lists outcomes the others have forgotten~~ (lab demonstration, 2026-12-03) | Closed on 2026-12-04 (D174): `rm-ctl check` said `OUTCOMES INCOMPLETE` for up to a minute after a return, because the returning server learnt the outcomes of its silence later and its cache kept them longer. Nothing was lost (the log held every outcome the clients received). A server now lists no outcome the log has forgotten. |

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

The directory and claims (D77-D83):
- The three directory copies can differ for up to one heartbeat (2 s). The table only finds
  candidates; a stale copy costs at most a refused claim.
- A lost `Leave` leaves the row in place until it expires (6 s).
- A resource must be online to be claimed.
- **Ephemeral resource-owner restarts do not preserve grants.** With `ClientHost::start`, claim tables are volatile. A new
  directory incarnation does not fence an old external consumer, so restarting an owner
  before its previous leases end can permit overlapping beliefs of ownership. The explicit
  characterization test is `owner_restart_changes_incarnation_but_does_not_persist_claim_holders`;
  physical cloud-peer restarts must not be presented as crash-safe resource-owner leases.
  The [persistent owner API](persistent-resource-owners.md) adds synchronized
  checkpoints and conservative lease recovery. Historical ephemeral campaigns
  are not reclassified; external actuator fencing remains outside its contract.
- One `rm-load` process may host many simulated clients behind one listener and route claims by
  client ID (the simulation shortcut, D79); their rows share `host:port`.
- In directory mode a lease starts when the resource grants it, not when the log accepts the plan.
  A plan accepted after its leases ended is counted (`late_acceptances`) and logged, not prevented.
- In directory mode a plan item names its owner (`resource` is the owner's client ID); the item
  number is in the `CompleteClaimed` log entry, not in the answer to the client.
- The directory is in memory only: after a restart, heartbeats rebuild it within one heartbeat.
- Directory messages from clients are checked for size and range but not authenticated: a client
  can publish a row under another client's ID.

Directory mode without the log in the request path (D84-D93):
- **A client that crashes before sending `Take`** is handled by presumed abort (D92, D143, D150): after
  `take_timeout_ms` (2 s) its worker gives the plan up, the log decides between that and a late `Take`,
  and the claims are released once the abort is accepted. The request waits for the client's retry,
  which starts a new attempt. Limits: a `Take` more than about 2 s late is refused (`TakeRefused`) and
  the client must ask again; the application has the plan before its `Take` is acknowledged, so a
  refusal comes after it; with `--record off` nothing decides the race, and another server may confirm
  a late `Take` the worker refuses.
- **Duplicate planning can happen in rare cases:** a cheaper bid that arrives after the winner's plan
  was sent, a wrong suspicion, or a server that missed the client's multicast and decided from fewer
  bids. The client takes one plan and the others are released (`not_taken`, `late_bid_stops`,
  `wrong_suspicions` count them); the cost is work and briefly held resources, never two taken plans.
- **The servers' lists of working servers can differ for a short time** (a suspicion one server has
  and another has not yet; a returning server counted only once its `Alive` says ready). Then two
  servers can each decide a different winner; see the previous item.
- **The consistency check covers confirmed requests only.** `rm-ctl check` compares the log's state at
  one applied index, and the servers' records of which plan was taken on the requests they have in
  common; a request not yet confirmed everywhere may be known differently.
- After a real crash, a re-bid cannot use the resources the dead worker held until their leases end
  (1 s by default), because owners no longer let a newer attempt take an item over (D89).
- `Take` is re-sent to a server that does not acknowledge until the request's deadline (60 s by
  default), so a server that is down for long costs each request a few extra messages (scenario 3 of
  the demonstration: about 9,500 re-sends in an 8 s silence at 500 req/s).
- The log records outcomes behind the load: in the measurement (D94) the oldest record waited up to
  0.5-0.7 s at every load level (once up to 2 s in a smoke run at 380 req/s), and a silent server's
  own records wait for the length of its silence. Nothing in
  the request path waits for it; a server returning within that window learns the newest outcomes
  from its peers' answers instead (`AlreadyTaken`, or the client's retry).
- The new flow is for directory mode only; cloud mode keeps the log in the request path (D92).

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
