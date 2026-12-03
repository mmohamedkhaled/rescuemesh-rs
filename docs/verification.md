# What is verified, and how to check it again

Written 2026-10-12, updated 2026-10-20 (design log D47-D72) and on 2026-10-31 for the shared log that
replaced Raft (branch `shared-log`, D73-D76), and on 2026-11-01 for the directory and resource
claims (branch `pubsub-middleware`, D77-D83), and on 2026-11-02 for directory mode without the log in
the request path (branch `direct-bidding`, D84-D94). Claims about Raft below describe the core kept for
comparison (tag `raft-final`); `rm-node` no longer uses it. This is the map from each claim the system makes to the test or measurement
that supports it, with the commands to repeat the check. Where a claim has no automated check, it
says so.

The 20 October dashboard checkpoint passes the full 104-test release suite sequentially,
14 Python tests and actual-data Chromium checks. One periodic test initially failed its
eight-second timing expectation during parallel execution and passed alone and sequentially.
Use `cargo test --release -- --test-threads=1` on a busy laptop. The completed dashboard report
records 702 controlled runs and 90 protocol trials;
2,106 stopped retained logs pass the scoped replay checks. Both actual-data and interactive
Chromium workflows pass. Physical-machine and Phase 2 coverage remain outside this study.

## 1. Commands

```bash
cargo test --release                 # 241 library, 8 rm-audit-log, 2 rm-ctl, 2 rm-dirbench, 9 rm-load, 1 rm-openloop; end to end 17 cluster, 5 direct, 16 directory, 5 directory_roles, 1 tracing (2026-11-20)
cargo test                           # the same in a debug build: overflow checks are on
cargo fmt --check                    # style (rustfmt.toml)
python tools/mutation_check.py       # removes each fix in turn; every one must be CAUGHT (138, about 1.5 hours; all caught on 2026-11-20)
python tools/mutation_check.py --group p2-directory   # student 5's Phase 2 work, whatever file it is in (39; all caught on 2026-11-20)
python tools/mutation_check.py src/node/direct.rs   # only directory mode without the log (15 mutations)
python tools/mutation_check.py paxos # only the shared-log core (12 mutations)
python tools/mutation_check.py src/directory/   # only the directory and claim cores (12 mutations)
cargo build --release --examples     # the eight examples; run each with: cargo run --release --example NAME
```

On Linux (WSL), without disturbing an experiment that is running in `~/rm`:

```bash
wsl -d Ubuntu -- bash -lc 'bash /mnt/e/rescuemesh-rs/rescuemesh-rs/tools/selfcheck.sh'
```

`selfcheck.sh` copies the sources to `~/rm-test`, runs the release and debug tests, then does three
short runs on a local cluster (plain, a silenced worker, periodic agreed faults) and
recomputes their reported numbers from the raw data. Expected output ends like this:

```
OK  results/selfcheck/plain: 2000 requests  failed_any_time=0 (summary 0)  answered_after_window=0  unmet_plans=0/1896
OK  results/selfcheck/fault: 2560 requests  failed_any_time=0 (summary 0)  answered_after_window=8  unmet_plans=0/2430
2 runs checked, 0 with a number that disagrees; ...
== periodic agreed faults, one 60 s run, checked against its raw data
OK  results/selfcheck-exp/periodic/u16_r1: 19056 requests ...
2 2 2 (fault_agreed events per node)
```

To check a whole campaign's numbers against its raw data:

```bash
python3 tools/verify_run.py --all results/sim-full     # needs requests.csv, which is kept only in WSL
```

## 2. Claims and what supports them

### The shared log (per-slot Paxos, no coordinator)

| Claim | Check |
|---|---|
| No slot is ever chosen with two values; every node's applied log is a prefix of the others'; nodes converge after the faults stop | `paxos::tests::safety_holds_under_loss_delay_duplication_and_churn` (200 seeds: loss 15%, duplication 5%, delay up to 25 ms, silence, restarts, compaction, three proposers), checked after every message |
| A promise or accepted value is never revealed before it is durable; nothing chosen is lost when unsynced writes are lost | `a_promise_is_not_revealed_before_it_is_durable`, `an_accepted_is_not_revealed_before_it_is_durable`, `safety_holds_with_slow_disks_and_power_loss` (200 seeds), `nothing_is_chosen_until_a_majority_has_synced` |
| An acceptor keeps its promises: lower ballots are refused in phase 1 and in phase 2 | `a_lower_ballot_is_rejected_after_a_promise`, `an_accept_below_the_promise_is_rejected` |
| A proposer finishes a value that may already be chosen (highest accepted ballot); it never proposes an empty slot | `the_highest_accepted_value_is_adopted`, `a_proposer_that_gave_way_never_proposes_an_empty_slot` |
| Peers proposing at the same moment collide safely: every value is chosen exactly once | `three_proposers_at_once_collide_safely` (20 seeds), `three_proposers_keep_proposing_and_every_value_is_chosen_once`, `one_proposer_chooses_in_order` |
| One silent peer does not stop the log; two do (nothing is chosen without a majority) | `one_silent_peer_does_not_stop_proposals`, `two_silent_peers_choose_nothing`; end to end: `without_a_majority_nothing_commits_and_service_resumes_afterwards` |
| A slot left by a proposer that died is filled with its value if it may have been chosen, else with a no-op; a lost `Chosen` is fetched, not refilled | `a_gap_left_by_a_dead_proposer_is_filled_with_its_accepted_value`, `a_gap_with_no_accepted_value_is_filled_with_a_noop`, `a_gap_fill_waits_for_a_lost_chosen_message` |
| Catch-up works far behind and while new slots are chosen, uses the snapshot past the compaction point, is paced, and is silent on a healthy cluster | `catch_up_after_1000_missed_slots_while_new_slots_are_chosen`, `a_peer_behind_the_compaction_point_gets_the_snapshot`, `catch_up_is_paced` (at most 2 batches in flight), `no_catch_up_traffic_without_loss`, `a_prepare_for_a_compacted_slot_is_answered_compacted` |
| Promises, accepted values and chosen slots survive a restart; storage survives torn writes, rewrites and a damaged snapshot | `restart_keeps_promises_and_accepted_values`, `paxos::storage::tests` (6 tests) |
| A returning peer is ready only after applying what a peer it heard from had chosen; a not-ready peer votes but proposes nothing | `a_returning_peer_is_not_caught_up_until_it_reaches_the_bookmark`, `an_inactive_peer_votes_but_does_not_propose`; end to end: `a_returning_peer_is_not_ready_then_ready_then_eligible` |
| A peer that lost its disk does not vote until caught up from both and 2 s later; a new cluster votes at once | `a_lost_disk_does_not_vote_until_caught_up_from_both_and_waited`, `three_empty_peers_vote_at_once` |
| Any one peer can fail without interrupting service, and comes back | `tests/cluster.rs::service_continues_while_any_one_peer_is_silent` (each peer in turn); demo steps 3 and 4 |
| A status read sees every completion that came before it, whichever peer answers; a peer that is not ready answers none | `a_status_read_after_a_completion_sees_it`, `node::tests::a_peer_that_is_not_ready_answers_no_status_read` |
| The status's applied index is the one its fingerprint belongs to (D75) | `node::tests::status_reports_the_index_its_state_hash_belongs_to` |
| Two peers that both believe they won a request: the first assignment in the log stands | `node::tests::two_winners_for_one_request_assign_once` |
| The per-request turn for reads and offers is a permutation that changes with the request | `node::tests::rank_is_a_permutation_that_changes_with_the_request` |
| A peer returning from a silence does not suspect the peers it could not hear | `node::tests::a_returning_peer_does_not_suspect_peers_it_could_not_hear` |
| Overdue work under a baseline is reassigned by whichever peer sees it, to the computed winner | `node::tests::overdue_work_under_a_baseline_is_reassigned_to_the_computed_winner`; end to end: `overdue_work_is_reassigned_under_a_baseline_policy` |
| A ballot carries one value, also when its proposer loses power and forgets it; a lost disk is remembered across a restart (D171) | `a_ballot_is_not_used_again_after_a_power_loss`, `no_ballot_is_used_before_its_round_is_reserved_on_the_disk`, `a_proposer_with_a_slow_disk_that_loses_power_chooses_one_value` (300 seeds; `RM_POWER_SEEDS`), `a_snapshot_keeps_the_reserved_rounds`, `a_lost_disk_is_remembered_over_a_restart` |
| The log goes on when a round trip is longer than the phase timeout, and when a silent majority returns; a repeated `Accept` costs no write (D168) | `the_log_goes_on_when_a_round_trip_takes_longer_than_the_timeout`, `a_proposal_is_sent_again_when_a_silent_majority_is_back`, `a_copy_of_an_accept_is_not_written_again`; measured: `scripts/netem-lab.sh delay:20 delay:50 delay:120` |
| A proposer that keeps losing gets its turn (D170) | `a_proposer_that_keeps_losing_goes_first_next_time`; measured: `contention_measured` (ignored), the cloud-mode A/B on the lab PCs |
| Each critical rule of the core is shown to be caught when broken | `tools/mutation_check.py` (the `src/paxos` and node entries) |

### Coordinator election and replication (Raft, kept for comparison at tag `raft-final`)

| Claim | Check |
|---|---|
| One leader per term; replicas apply the same entries in the same order; they converge after faults stop | `raft::tests::safety_holds_under_loss_delay_and_churn` (15 seeds: loss, delay, reordering, silence, restarts, snapshots) |
| No committed entry is lost when unsynced data is lost on restart | `safety_holds_with_slow_disks_and_power_loss`, `nothing_commits_until_a_majority_has_synced` |
| A vote is never revealed before it is on disk | `a_vote_is_not_revealed_before_it_is_durable` |
| A slow disk does not look like a dead peer | `nothing_commits_until_a_majority_has_synced` (asserts no election in 2,000 steps) |
| Pre-vote stops a returning node from deposing the leader | `survives_silent_leader_and_catches_it_up`, `returning_node_disrupts_without_pre_vote`; measured: `prevote` experiment |
| A minority cannot commit | `minority_cannot_commit` |
| Term, vote and log survive a restart | `restart_keeps_term_vote_and_log`, `storage::tests::file_storage_survives_reopen` |
| A torn write at the end of the log is discarded | `storage::tests::torn_tail_is_discarded` |
| A damaged vote or snapshot file stops the node | `storage::tests::a_damaged_vote_or_snapshot_stops_the_node` |
| A follower that lost acknowledged entries is repaired | `follower_that_lost_acknowledged_entries_is_repaired` |
| A snapshot does not cost a follower entries it already holds and acknowledged | `a_snapshot_keeps_the_entries_a_follower_already_holds` |
| An acknowledgement released by a log sync still waits for a term write in flight | `an_acknowledgement_waits_for_the_term_write_too` |
| Catch-up is paced, not sent all at once | `catch_up_is_paced_by_acknowledgements` |
| A peer waiting for a snapshot still hears its leader | `a_peer_waiting_for_a_snapshot_still_hears_its_leader` |
| A node far behind is restored from a snapshot, on real files | `tests/cluster.rs::a_node_far_behind_is_restored_from_a_snapshot` |
| The coordinator role can be handed over without a timeout, losing nothing; a transfer to an unreachable peer is given up | `leadership_is_handed_over_without_waiting_for_a_timeout` (10 seeds), `a_transfer_to_an_unreachable_peer_is_abandoned` (the end-to-end test is only on `raft-final`) |
| Without a majority nothing commits | `minority_cannot_commit` |
| Reads are served only after leadership is confirmed | `read_index_needs_a_majority` |

### Replicated state and idempotency

| Claim | Check |
|---|---|
| Replicas that apply the same log hold the same state, also from a snapshot plus the rest | `sm::tests::replicas_that_apply_the_same_log_hold_the_same_state` (20 seeds x 1,500 random commands) |
| Applying any command twice changes nothing more | `sm::tests::applying_any_command_twice_changes_nothing_more` (20 seeds x 1,500) |
| Each conditional command: assign, reassign, complete, expire, offer, eligibility, fault, config, gc | one test each in `sm::tests` |
| Two plans that claim one resource: one is accepted, the other is a conflict | `conflicting_claims_on_one_resource` |
| A conflicting completion that is in the log twice starts one new plan, not two (D50) | `a_conflicting_completion_in_the_log_twice_starts_one_new_plan` (one node, entries applied by hand) |
| Unusable configuration never takes effect; huge client lifetimes do not overflow | `an_unusable_configuration_is_rejected`, `a_huge_lifetime_from_a_client_does_not_overflow`, `types::tests` |
| Replicas agree at the end of every run | `consistent` and `consistent_nodes` columns; `rm-ctl check` |

### Worker election and load balancing

| Claim | Check |
|---|---|
| Cost is a weighted average; lowest bucket wins; nonce breaks ties; order of bids does not matter | `select::tests` (5 tests) |
| Bad evidence is rejected by every replica | `validate_rejects_bad_evidence`, `assign_rejects_a_worker_that_is_not_the_winner` |
| Evidence produced under another policy, configuration version or bucket width is rejected | `evidence_from_another_configuration_is_rejected`, `an_assignment_decided_under_another_policy_is_rejected` |
| Bully and the ring behave as the survey describes: message counts, takeover by a returning leader, two leaders under a false suspicion, concurrent ring elections | `baseline::tests` (5 tests); `examples/election_baselines.rs` for the comparison with Raft |
| Measurements are normalized; CPU load shows up; promised work counts as queued | `loadmon::tests` (4 tests; the CPU one spins a core on Linux and Windows) |
| The policy avoids a slow peer | `load_aware_policy_avoids_a_slow_peer`; measured: `imbalance` experiment and the weights study |
| Work is spread on a healthy cluster | `serves_requests_and_replicas_agree` (eight users who wait for each answer; a single burst may herd, D35); measured: `fairness` in `scale` |

### Failure and recovery

| Claim | Check |
|---|---|
| Service continues while any one peer is silent; every request is answered once | `service_continues_while_any_one_peer_is_silent` |
| Work of a silent worker is reassigned; exactly one completion is accepted | `work_of_a_silent_worker_is_reassigned_once`, `only_the_current_attempt_can_complete` |
| Work that is overdue although its worker is alive moves to another peer, under a baseline policy and whichever peer holds it | `overdue_work_is_reassigned_under_a_baseline_policy`, `overdue_work_of_any_peer_is_reassigned` |
| Peers agree on a victim; one at a time; it is silent for the agreed time | `peers_agree_on_a_fault_victim`, `fault_injection_is_one_at_a_time` |
| Periodic agreed faults do not interrupt service | `periodic_agreed_faults_do_not_interrupt_service`; measured: `periodic` experiment |
| Keep-alive traffic goes first (the shared log, `Alive`, catch-up; bids are load); a catching-up node sheds only new work; snapshots are staggered | `node::tests` (3 of its 10 tests) |
| Timeouts do not depend on clocks agreeing | `util::tests::first_seen_...` for the mechanism; the effect only by measurement (skew study, `tools/skew.sh`). **No automated end-to-end test**: clocks cannot be skewed inside one process. |

### The directory and resource claims (D77-D83)

| Claim | Check |
|---|---|
| No copy's `(incarnation, version)` for a row ever goes down; after changes stop and one loss-free heartbeat, every copy holds every online client's row and the hashes match; a stopped client is gone everywhere within expiry plus a heartbeat | `directory::tests::copies_never_go_back_lose_stopped_clients_and_match_after_a_heartbeat` (200 seeds: delay up to 200 ms, 10% loss, 5% duplication, a silent copy, restarts, leaves), checked after every message and every 50 ms |
| A restarted client replaces its row; a duplicate registration is counted; an update older than a leave does not bring the row back; a zone move; a copy that missed everything restores from a peer | one focused test each in `directory::tests` |
| Two different requests never count on one resource at the same time; a retried claim gets the same grant; a superseded attempt cannot release a newer one's lease; a plan ends with all of its resources or none | `directory::tests::claims_never_give_one_item_to_two_requests_and_rounds_end_with_all_or_none` (200 seeds) and focused claim tests |
| Many clients register and every server answers zone and capability queries the same | `tests/directory.rs::many_clients_register_and_every_copy_answers_queries_the_same` (500 clients, six queries) |
| A silenced server recovers its table; a stopped client expires and a leaving one is gone at once; a zone move reaches every copy | `a_silenced_server_recovers_its_table`, `a_stopped_client_expires_and_a_leaving_one_is_gone_at_once`, `a_client_moves_zone` |
| Two claimers for one resource: one granted, one refused | `two_claimers_for_one_resource_one_is_granted`; over TCP without servers `directory::net::tests::two_claimers_for_one_resource_over_tcp` |
| Every resource in an accepted plan was granted to that request and attempt | `the_planner_uses_only_resources_it_was_granted` (80 incidents, 60 resources, so claims contend) |
| (Before D84.) A plan the log does not accept releases its leases at once; an accepted one keeps them | Replaced by the `Take` tests in the next section: since D86 the client, not the log, chooses the plan |
| A grant with less than the margin left is given back and the request planned again; a refused resource is left out of the next plan | `a_grant_with_too_little_time_left_is_given_back`, `a_refused_resource_is_left_out_of_the_next_plan` |
| Only a settled copy answers queries; a copy returning from a silence answers none for one heartbeat, even before a peer's table arrives (D83) | `only_a_settled_copy_answers_queries`, `a_copy_returning_from_a_silence_answers_no_query_for_a_heartbeat`, `directory::tests::a_copy_that_missed_everything_restores_from_a_peer` |
| The log accepts a claimed plan only for the current attempt, once, and with each resource named once | `sm::tests::a_claimed_plan_is_accepted_for_the_current_attempt_only`; the audit tool: `rm-audit-log` `checks_directory_mode_completions_by_attempt` |
| A silent server ignores directory traffic (D22) | the mutation of the switch in `net.rs` makes `a_silenced_server_recovers_its_table` fail |
| Query time, convergence with and without loss, recovery after 20 s of silence, heartbeat cost, claim time, refusals and replans, incident service before and after | Measured in quick mode on one laptop: `bash tools/dir_measure.sh`, results in `docs/directory-measurements.md` (D83). Not yet on the physical PCs |

### Directory mode without the log in the request path (D84-D93)

| Claim | Check |
|---|---|
| The winner starts planning without any log entry being applied; nothing in the request path proposes `Assign`, `Reassign` or `CompleteClaimed` | `node::direct::tests::the_winner_starts_planning_without_any_log_entry`; end to end `tests/direct.rs::every_request_ends_with_exactly_one_taken_plan` |
| Bids that arrive before the client's request are kept; the baselines start the winner of the server's own list | `bids_that_arrive_before_the_request_are_kept`, `a_baseline_policy_starts_the_winner_from_its_own_list` |
| A cheaper late bid stops a planning server, for a queued job and for a running one; a plan already sent is not stopped | `a_cheaper_late_bid_stops_a_queued_job`, `a_cheaper_late_bid_stops_a_running_job`, `a_late_bid_does_not_stop_a_plan_already_sent`; end to end `late_bids_from_a_server_the_requests_reach_late` (a relay delays node 3 by 40 ms; late bids happen and stop plans) |
| A server that decided another server won never becomes the winner through a late bid | `a_server_that_decided_another_won_never_wins_through_a_late_bid` (2,000 random bid sets) |
| The planner returns early when cancelled | `planner::tests::the_planner_returns_early_when_cancelled` |
| The client middleware returns the first plan, sends `Take` before returning it, re-sends until acknowledged, stops at the deadline, and answers later plans with `NotTaken`; a copy of the taken plan is a duplicate | `client::tests::the_first_plan_is_returned_and_take_sent_before_it`, `take_is_resent_until_acknowledged`, `take_stops_at_the_deadline`, `a_later_plan_gets_not_taken` (stand-in servers over TCP) |
| On `Take` the taken worker keeps its claims and every other server releases its own; `NotTaken` releases; a `Take` after the lease is counted; a retry gets the plan already sent | `on_take_the_taken_worker_keeps_its_claims`, `on_take_every_other_server_releases_its_own`, `not_taken_releases_the_claims_and_records_the_outcome`, `a_take_after_the_lease_counts_a_late_acceptance`, `a_client_retry_gets_the_plan_already_sent` |
| A server that knows the outcome answers a re-bid with `AlreadyTaken`, which stops the re-bidder before it plans; a confirmed request is never bid again | `already_taken_stops_a_rebidding_server_before_it_plans`, `a_confirmed_request_is_never_rebid` |
| Suspecting a server re-bids exactly its unconfirmed requests, leaving it out; a server that has not suspected it yet joins; a wrong suspicion is counted and the suspect keeps planning; overdue work is re-bid | `suspecting_a_server_rebids_exactly_its_unconfirmed_requests_leaving_it_out`, `a_server_that_has_not_suspected_yet_joins_a_rebid`, `a_wrong_suspicion_is_counted_and_the_suspect_keeps_planning`, `overdue_work_is_rebid_without_its_worker` |
| A plan the client took keeps its granted leases when a later attempt of the same request claims afterwards (D89); two servers on one attempt never share a grant (D93) | `a_taken_plan_keeps_its_leases_when_a_later_attempt_claims` (two nodes and a real claim table), `directory::tests::a_higher_attempt_does_not_take_over_and_a_lower_one_is_refused`, `two_servers_on_one_attempt_do_not_share_a_grant`, and the randomized claim test, which now checks that no two claims count on one item at once (200 seeds) |
| A plan that is never confirmed (the client stopped) is forgotten after 120 s with its claim round (the build before D150, and still with `--take-timeout-ms 0`) | `a_plan_never_confirmed_is_forgotten_with_its_claims` |
| A grant with too little lease left is given back; a refused resource is left out of the next plan; a superseded attempt stops | `a_grant_with_too_little_time_left_is_given_back`, `a_refused_resource_is_left_out_of_the_next_plan` |
| The log only records: `Started` and `Taken` are never refused for order; a repeated `Taken` is a duplicate and a different one a conflict; both survive the randomized replica and repetition tests | `sm::tests::started_records_every_fact_and_never_refuses_one`, `a_repeated_taken_is_a_duplicate_and_a_different_one_a_conflict`, `a_taken_before_its_started_is_recorded`, the two randomized `sm` tests |
| The taken worker records `Taken`, others only if it is not applied after their turn; `--record off` records nothing; a server that missed every message learns the outcome from the log; installing a snapshot keeps a plan's claims | `the_winner_records_started_and_the_taken_worker_taken`, `another_server_records_taken_only_if_it_is_not_applied`, `a_taken_record_from_the_log_stops_a_server_that_missed_the_take`, `installing_a_snapshot_keeps_a_directory_mode_plan_and_its_claims` |
| In directory mode the Paxos phases wait behind the load while `Alive` and catch-up stay urgent; cloud mode is unchanged | `in_directory_mode_the_log_waits_behind_load`, `node::tests::keep_alive_traffic_is_urgent_and_load_waits` |
| Every request ends with exactly one taken plan, every server's record of it is that plan, and the log records each once | `tests/direct.rs::every_request_ends_with_exactly_one_taken_plan` (120 requests) |
| Under load with a server silenced and back, every request ends with one taken plan, no resource of a taken plan is released early (no resource granted to two requests at overlapping times), the returning server catches up and the state, outcome records and directory copies agree | `a_server_silenced_under_load_and_its_return` (owners record every hold and release with its claimer: `ClientHost::hold_log`) |
| A returning server is a candidate only once it says it is ready; no work goes to a silent server | `a_returning_server_is_counted_once_ready` |
| `rm-audit-log` counts the records and refuses a log with two different taken plans | `rm-audit-log` test `counts_directory_mode_records_and_refuses_two_taken_plans` |
| The six demonstration scenarios work in directory mode | `scripts/demo-direct.sh`, run on one laptop on 2026-11-01 (by hand: its output is read, not asserted) |
| Removing the log from the request path saves time; recording in the background costs little or much (option A against Off) | Measured on one laptop: `tools/direct_compare.sh`, `docs/direct-bidding-measurements.md` (D94) |

### Presumed abort: a plan that is never taken (D92, D143, D150, D157)

| Claim | Check |
|---|---|
| Of `Taken` and `Aborted` for one plan the first in the log wins; an abort names one plan; a request left waiting is not open, a retry reopens it, `Gc` collects one left waiting; replicas agree and a repeated command changes nothing with `Aborted` drawn | `sm::tests::of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins`, `an_abort_refuses_only_the_plan_it_names`, `a_retry_after_an_abort_reopens_the_request_and_gc_collects_one_left_waiting`, the two randomized `sm` tests |
| A snapshot written before `aborted` existed still restores | `a_snapshot_from_before_presumed_abort_restores` |
| The worker gives a plan up at the timeout and releases its claims only once the log accepts the abort; a `Take` racing it is decided by the log; a late `Take`, `AlreadyTaken` or `NotTaken` confirms nothing; an early confirmation is undone; nobody re-bids; the retry starts the next attempt; a `Take` waiting in the queue defers the abort | `node::direct::tests`: `a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it`, `a_take_that_races_the_abort_is_decided_by_the_log`, `a_take_after_the_abort_is_refused_and_confirms_nothing`, `an_early_confirmation_is_undone_when_the_abort_is_applied`, `a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt`, `the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it`, `a_take_waiting_in_the_queue_defers_the_abort`, `with_record_off_the_plan_is_released_at_the_timeout`, `a_take_in_time_is_not_given_up` |
| The client reports a refusal once and stops re-sending; `request_without_take` sends no `Take` | `client::tests::a_refused_take_is_reported_once_and_ends_the_resends`, `a_request_without_take_sends_no_take` |
| A plan that is never taken frees its resources within the timeout plus one lease, and `changes_since` shows the release | `tests/direct.rs::a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease` |
| A `Take` after the abort is refused by every server and never recorded | `tests/direct.rs::a_take_after_the_abort_is_refused_by_every_server_and_never_recorded` |
| Each rule is shown to be caught when broken | `tools/mutation_check.py --group p2-integration` |

### Phase 2: the incident view and the workload (D151, D152, D158)

| Claim | Check |
|---|---|
| The incident view is the same whatever the order and source of its updates, with copies and expiry; it shows the newest version, never a refused plan, no expired incident, every peer's highest acknowledgement | `peer::state::tests::the_view_is_the_same_whatever_the_order_and_source` (1,000 seeds × 4 orders) and eight directed tests |
| Under loss, duplicates, delay and offline peers every zone converges and every peer a summary was sent to holds it | `peer::workload::tests::every_zone_converges_under_loss_and_offline_periods` (30 seeds) |
| A link keeps at most once, one ending per send and delivery under the Phase 2 workload | `tests/p2_link_cross.rs`: `every_link_keeps_its_promises_under_the_workload` (`SimLinks`, offline peers) and `the_tcp_link_keeps_its_promises_under_the_workload` (four TCP listeners, real sockets) |
| An offline client's reconnection fills its incident view: every update it missed at the cloud's version, held updates labelled held, the same view in any order | `peer::state::tests::an_offline_clients_returning_updates_go_into_the_view`; on three real nodes `tests/p2_integration.rs` (D159) |
| A peer that stops keeps its unfinished sends for later | `peer::workload::tests::a_peer_that_stops_keeps_its_unfinished_sends_for_later` |
| Each measured run's numbers follow from its raw data, and no invariant broke during it | `tools/p2_check.py`, run by `tools/p2_campaign.sh` after every run (D153) |

### Phase 2: subscriptions, subscribed zones, "changes since" (D140-D145)

| Claim | Check |
|---|---|
| The view merged from three servers equals the rows the servers hold, after any interleaving of joins, changes, moves, restarts, leaves, expiries, lost changes and lost servers; no key goes down | `directory::watch::tests::the_view_matches_the_servers_after_any_interleaving` (1,000 seeds) |
| A row stays while any server holds it; a leave or a move out is final for its key; a lost server takes its holds with it | `one_servers_expiry_does_not_hide_a_row_the_others_hold`, `a_leave_is_final_even_after_another_servers_expiry`, `an_older_version_does_not_come_back_after_a_newer_one_moved_out`, `a_row_only_a_lost_server_held_leaves_the_view`; end to end through the client: `client::tests::a_row_held_only_by_a_server_that_went_away_leaves_the_view` |
| Each change is one event, however many servers report it | `the_same_change_from_three_servers_is_one_event`; end to end: `a_subscriber_sees_a_join_a_move_and_a_leave_once_each` |
| A server lists only once settled, pushes nothing while silent, lists again after a silence or an overflow, paces its lists, and holds at most 10,000 unsent rows and changes per connection | `node::tests::a_subscription_is_listed_only_once_the_copy_is_settled`, `a_silent_server_pushes_nothing_and_lists_again_when_it_returns`, `a_subscriber_whose_queue_overflowed_gets_the_full_list`, `lists_owed_after_a_silence_are_paced_over_ticks`, `a_stalled_subscriber_costs_bounded_memory` |
| A change reaches exactly the subscribers it matches (zone index) | `directory::tests::a_change_reaches_exactly_the_subscribers_it_matches` |
| A subscription reaches a server that was silent; it ends when the client's side closes, when it is dropped (also while cut), and a push for a dropped one is answered with `Unsubscribe` | `a_subscription_made_while_a_server_is_silent_reaches_it_afterwards`, `a_client_that_goes_away_loses_its_subscriptions_without_any_change`, `a_subscription_dropped_while_cut_ends_on_every_server`, `a_push_for_a_dropped_subscription_is_answered_with_unsubscribe` |
| A client that half-closes still gets every answer | `a_client_that_half_closes_its_connection_still_gets_every_reply` |
| `set_cut(false)` always subscribes again; a cut client catches up | `client::tests::reconnecting_while_a_frame_is_being_dropped_subscribes_again` (the race made to happen every time), `reconnecting_after_a_cut_always_subscribes_again` (up to 1,000 tries), `a_cut_client_catches_up_when_it_reconnects` |
| A cut host answers no claims; a reconnected client sends its row as it is now | `directory::net::tests::a_cut_host_answers_no_claims`, `a_reconnected_client_publishes_its_row_as_it_is_now`, `a_disconnected_client_expires_and_returns_with_the_same_key` |
| "Changes since" misses no change, never splits an index, counts only accepted commands, sees a collected plan, prunes collected incidents, and is rebuilt by a snapshot | `node::changes::tests` (8 tests), `node::tests::an_installed_snapshot_rebuilds_the_change_index`; end to end: `a_returning_client_gets_the_incidents_that_changed_since_it_left` |
| The API does what the other Phase 2 roles need | `tests/directory_roles.rs`, one test per role (1, 2, 3, 4, 6) |
| A version 1 resource-owner checkpoint is still read | `durable::tests::a_version_1_checkpoint_is_still_read`; across builds, by hand on 2026-11-20 (D145) |
| Each rule is shown to be caught when broken | `tools/mutation_check.py --group p2-directory` |

### Overload, hostile input and bad networks (D162-D169)

| Claim | Check |
|---|---|
| A server with no room says so and is not waited for; a request that nobody has room for is refused, a critical one last; a request with a plan under way never is | `src/node/direct.rs` tests of D162 (`a_server_that_bids_nothing_says_so_and_is_not_waited_for` and those after it), `tests/direct.rs` (a burst); measured: `scripts/overload-lab.sh` |
| A client is told `Busy` only when every server it reaches has said so; it asks again, or tells the application; neither goes beyond the deadline | `src/client.rs` tests of `OnBusy`, `a_request_is_not_waited_for_beyond_its_deadline` |
| Outcomes that waited longer than the retries are recorded when a majority returns (D163) | `tests/direct.rs::outcomes_that_waited_longer_than_the_retries_are_recorded_when_a_majority_returns` |
| Frames no server sends (extreme, flipped, cut, forged) stop nobody and are not believed (D166) | `tests/hostile.rs` (servers in both modes, resource owners, peers; `RM_HOSTILE_SEEDS`), `a_server_outside_the_cluster_is_neither_heard_nor_believed`. A connection that claims to be one of the three servers is believed: nothing is authenticated |
| With real loss, delay, cuts, splits, kills: no failed request, no two plans taken, replicas and directories the same afterwards | `scripts/netem-lab.sh` (D167), each run checked by `tools/p2_check.py` and `rm-ctl check` |
| The bid window is at least a round trip, and a lost packet does not make it longer (D169) | `the_bid_window_is_as_long_as_the_network_needs` |
| Delivery and agreement over several peer threads are those of one world (D164) | `peer::workload::tests` (one world cut into three) |
| What a request waits for is not held up by the log's large messages (D172) | `what_a_request_waits_for_overtakes_the_log`; measured with `scripts/netem-lab.sh loss:10` |
| A connection the other end no longer acknowledges is given up, and what the server may have missed is sent at once on the next (D173) | `a_connection_to_a_server_gives_up_when_dead`, `what_is_owed_is_sent_at_once_on_a_new_connection`; measured with `scripts/netem-lab.sh cutserver:30 cutclient:30` |
| Each request a failure interrupts is continued by another server and answered; an outcome the log forgot is listed by no server (D174) | `scripts/failover-ids.sh` with `tools/failover_ids.py`; `an_outcome_the_log_recorded_and_forgot_is_not_listed` |
| Each of these rules is caught when broken | `tools/mutation_check.py --group p2-hardening` (51) |

### Transport, client, tools

| Claim | Check |
|---|---|
| Frames of any size round-trip; a frame that lies about its length is an error | `net::tests` (2 tests) |
| Lost and duplicated peer messages cost time, not correctness: every request is answered and completed once | `tests/cluster.rs::lost_and_duplicated_peer_messages_are_survived` (10% each, on every node); the injection itself: `net::tests::injected_faults_follow_their_rates_and_stop_on_time` |
| A cancelled or timed-out request leaves nothing behind; two callers of one request both wait | `client::tests` (3 tests) |
| Planner: deterministic, nearest resource, no double assignment, unmet needs escalate, hazards cost more | `planner::tests` (7 tests) |
| Statistics: percentiles, confidence interval (never too narrow beyond the t table), fairness index | `stats::tests` (4 tests) |
| `rm-ctl config` changes only the settings it names; `rm-load` refuses to inject into a node that does not exist | `rm-ctl` test, `rm-load` test `a_node_to_inject_into_must_exist` |
| The public interface is usable from outside the crate | the seven programs in `examples/` build and run (by hand; they assert nothing) |
| CPU time and memory of a node are readable; the fault-relative measures are computed as defined | `loadmon::tests::process_totals_are_readable`; `rm-load` tests for the first reassigned completion and the queue spread |
| The reported numbers match the raw data | `tools/verify_run.py` (all 460 runs of the first emulated campaign agreed); `rm-load` tests for the gap and fault-phase rules and the CSV columns |
| The final measurements agree with their raw data | `tools/verify_run.py --all`: 1,381 runs of `sim-final2`, 241 of `sim-final3`, 153 of `study2` and `study3`, 90 of `sim-final4` and 11 of `check-d68`, 0 disagreements (after the window-boundary fix of D66) |
| The whole check can be repeated in one job | `tools/close_phase1.sh` (Oct 20): format, tests in both builds, every example, `cpuload`, the periodic check, `verify_run.py`, mutation check |

## 3. Not verified automatically

**2026-11-03 follow-up:** the [physical report](physical-audit-2026-11-03/report.md) and
[reproduction procedure](physical-campaign.md) now add automatic raw-data, injected-condition,
three-replica and retained-storage checks on separate machines. The list below records the earlier
audit’s limits; its one-host-only statements are superseded by that dated evidence. It does not
establish long-soak, physical power-cut or arbitrary offline-reconciliation coverage.

- `rm-ctl` beyond its option handling (exercised by `demo.sh` and the scripts).
- The examples' output (they are run and read, not asserted).
- The columns `bid_age_ms`, `cpu_cores`, `rss_mb`, `queue_spread` and the shared-log counters (`proposals` to `catchup_snapshots`), and `coordinator_gap_ms` of the Raft build: `verify_run.py` cannot recompute them, because they come from the nodes' counters, not from the request log. (`first_reassigned_done_ms` it does recompute.) `coordinator_gap_ms` was wrong in `periodic` runs until D69; the fix is checked only by 10 new runs that give plausible values (7-14 ms where an election happened, `results/check-d68`).
- `cargo clippy`: only style suggestions, left on purpose (D69).
- `scripts/ssh-cluster.sh` on real machines: tried only against three stand-in machines on one host (`tools/try_ssh_cluster.sh`).
- The overview PDF's numbers are computed from the result sets when it is built; its prose was checked by reading.
- `scripts/sim6.sh`, `scripts/experiments.sh`, `tools/*.sh` (they are run, not tested; `selfcheck.sh` runs one experiment end to end).
- `scripts/plot.py` (figures are drawn from `aggregate.csv`; nobody has compared a figure with its numbers by hand since the last change).
- Behaviour on real separate machines, with separate disks and memory.
- Anything for Phase 2.
- Directory mode without the log: the measurement ran on one laptop only (D94); the six scenarios of
  `scripts/demo-direct.sh` are read, not asserted; `rm-ctl direct` and the outcome comparison of
  `rm-ctl check` are exercised by the demonstration, not by a test.
- That a burst of simultaneous requests is spread: it is not guaranteed (D35), and the test no longer asserts it (D52).
