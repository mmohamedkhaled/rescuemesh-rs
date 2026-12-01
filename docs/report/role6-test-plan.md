# Test plan, role 6: presumed abort, the incident view, the workload

Each rule has a test that fails when the rule is broken. The mutation check proves it: it breaks the
rule on purpose and runs the test (`python tools/mutation_check.py --group p2-integration`, design log
D157). Run every test with `cargo test --release`, on Linux and on Windows.

**All of it in one command:** `scripts/test-all.sh` (Linux; by level, from `quick` to `everything`,
`--list` for the steps), `scripts\test-all.ps1` (Windows) and `scripts/lab-all.sh` (the six lab PCs,
from a laptop). Each prints PASS, FAIL or SKIP per step and exits 1 if one failed.

## Unit tests (no I/O, virtual time)

| Rule | Where | Test |
|---|---|---|
| Of `Taken` and `Aborted` for one plan, the first in the log wins | `sm` | `of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins` |
| An abort names one plan, `(attempt, worker)` | `sm` | `an_abort_refuses_only_the_plan_it_names` |
| An accepted abort leaves the request waiting; the retry reopens it; `Gc` collects one left waiting | `sm` | `a_retry_after_an_abort_reopens_the_request_and_gc_collects_one_left_waiting` |
| A snapshot written before `aborted` existed still restores | `sm` | `a_snapshot_from_before_presumed_abort_restores` |
| Replicas that apply the same log agree; a repeated command changes nothing (`Aborted` drawn too) | `sm` | `replicas_that_apply_the_same_log_hold_the_same_state`, `applying_any_command_twice_changes_nothing_more` |
| The worker gives a plan up at the timeout and releases only when the log accepts | `node::direct` | `a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it` |
| A `Take` racing the abort is decided by the log, either way | `node::direct` | `a_take_that_races_the_abort_is_decided_by_the_log` |
| A late `Take`, `AlreadyTaken` or `NotTaken` confirms nothing | `node::direct` | `a_take_after_the_abort_is_refused_and_confirms_nothing` |
| An early confirmation is undone when the abort is applied | `node::direct` | `an_early_confirmation_is_undone_when_the_abort_is_applied` |
| No re-bid of a given-up request; the retry starts the next attempt | `node::direct` | `a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt` |
| The worker does not send a plan it is giving up; no plan at or below a given-up attempt | `node::direct` | `the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it` |
| A `Take` waiting in the event queue defers the abort | `node::direct` | `a_take_waiting_in_the_queue_defers_the_abort` |
| `--record off` releases at the timeout and refuses later | `node::direct` | `with_record_off_the_plan_is_released_at_the_timeout` |
| A `Take` in time is never given up | `node::direct` | `a_take_in_time_is_not_given_up` |
| A refusal is reported once and ends the resends | `client` | `a_refused_take_is_reported_once_and_ends_the_resends` |
| `request_without_take` sends no `Take` | `client` | `a_request_without_take_sends_no_take` |
| **The incident view is the same whatever the order and source** (randomized, 1,000 seeds × 4 orders, with copies and expiry) | `peer::state` | `the_view_is_the_same_whatever_the_order_and_source` |
| A higher version wins, an equal one is a duplicate | `peer::state` | `a_higher_version_wins_and_an_equal_one_is_a_duplicate` |
| Speculative labels; a speculative plan over a version with no plan | `peer::state` | `a_speculative_report_is_labelled_until_the_cloud_confirms_it`, `a_speculative_plan_shows_over_a_planless_version_until_a_plan_is_confirmed` |
| A refused plan is never shown | `peer::state` | `a_refused_plan_is_never_shown_even_when_a_peer_repeats_it` |
| Acknowledgements per peer, also before the incident | `peer::state` | `acknowledgements_are_kept_per_peer_also_before_the_incident` |
| Expired incidents are dropped and not taken back | `peer::state` | `expired_incidents_are_dropped_and_not_taken_back` |
| Speculative reports that disagree converge; an unconfirmed incident whose plan was refused is open | `peer::state` | `speculative_reports_that_disagree_still_converge` |
| Every zone converges under loss and offline periods (randomized, 30 seeds) | `peer::workload` | `every_zone_converges_under_loss_and_offline_periods` |
| The sender holds for an offline peer in role 3's store, keeps the newest (in either order), delivers on return | `peer::workload` | `an_offline_listener_gets_the_held_summary_when_it_returns`, `a_newer_version_held_for_a_receiver_makes_the_older_obsolete`, `the_store_keeps_the_newest_held_envelope_in_either_order` |
| A hand-over leaves the store only once every envelope of it was delivered; a failed one stays held for the next try | `peer::workload` | `a_hand_over_that_fails_keeps_its_updates_held` |

## End to end (three real nodes on loopback, `tests/direct.rs`)

| Invariant | Test |
|---|---|
| **A plan that is never taken frees its resources within the timeout plus one lease**; `changes_since` shows the release; the retry gets a later attempt, which is taken and keeps its resources | `a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease` |
| A `Take` after the abort is refused by every server and never recorded | `a_take_after_the_abort_is_refused_by_every_server_and_never_recorded` |

## Cross-test of role 1's runtime (`tests/p2_link_cross.rs`)

`every_link_keeps_its_promises_under_the_workload` runs the Phase 2 workload over a `PeerLink`, with 200
peers behind four addresses, 5% loss, 3% duplicates, delays and peers going offline and back. It checks
the link's promises from outside: at most once, one ending per send, and delivery once both ends are
reachable. It runs on `SimLinks`, and `the_tcp_link_keeps_its_promises_under_the_workload` runs it on
role 1's TCP link (200 peers behind four listeners on loopback; D158, D159).

## In every measured run (`tools/p2_check.py`)

Each run's numbers are recomputed from its raw data. The run is flagged if: the replicas diverged, a
request has two taken plans, an incident view saw two contents at one version, a summary was not
delivered to a peer it was sent to, or a crashed client's retry got no plan. A delivery ratio that
could not be measured (no incident left in any view at the end) is marked NOTE rather than passed.
