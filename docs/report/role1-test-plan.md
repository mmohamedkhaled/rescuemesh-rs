# Test plan, role 1: the P2P link, PeerHost, and no P2P at the servers

The link makes seven promises, written at the top of `PeerLink` in `src/peer/mod.rs`. The invariant
of this role combines two of them: every message is delivered to the application **at most once**,
and it is delivered **once both ends are reachable for long enough**.

The promises are tested on three levels:
- **Repository tests** run in `cargo test --release` on every merge (CI on Linux). They cover the fake
  network, real sockets on loopback, and three real nodes in one process.
- **Lab tests** run once on the six PCs, with the servers on the cloud PCs and peers on all three
  client PCs, under real faults. The procedure is in `docs/p2-peer-lab.md`.
- **Mutation checks** prove that the tests can fail. `python tools/mutation_check.py --group p2-peer`
  breaks each rule on purpose and checks that its test fails.

## Repository tests

| Promise or rule | Where | Tests |
|---|---|---|
| 1. At most once per `(from, to, id)`, for as long as the receiver remembers | `peer::link`, `tests/peer_tcp.rs` | `a_second_copy_is_acked_but_not_received_again`, `a_copy_sent_twice_is_received_once_and_acked_twice`, `a_copy_held_back_by_a_full_inbox_is_not_received_twice` |
| The key includes `to`: one message to two peers at one address reaches both | `peer::link`, `tests/peer_sim.rs`, `tests/peer_tcp.rs` | `one_id_to_two_receivers_is_received_by_both`, `one_id_to_two_peers_at_one_address_reaches_both`, `one_id_to_two_peers_behind_one_address_reaches_both` |
| 2. Delivered while both ends are reachable | `tests/peer_sim.rs`, `tests/peer_tcp.rs` | `an_offline_receiver_ends_in_gave_up_then_delivers_when_back`, `a_receiver_that_starts_late_still_gets_the_envelope` |
| 3. One ending per send | `peer::link`, `tests/peer_tcp.rs` | `a_send_is_transmitted_at_once_then_resent_until_it_gives_up`, `ten_thousand_sends_in_one_burst_all_end` |
| 4. `GaveUp` is not "not delivered" | `tests/peer_sim.rs` | `lost_acks_give_one_received_and_gave_up` |
| 6. A restart forgets: pending sends end with no event; a new incarnation may receive a resend | `tests/peer_sim.rs`, `tests/peer_host.rs` | `a_restart_ends_pending_sends_with_no_event`, `a_restarted_receiver_receives_a_resend_again`, `a_restarted_peer_has_a_new_incarnation_and_forgets` |
| 7. Checked: a bad envelope is never received and its sender gives up | `peer::msg`, `tests/peer_sim.rs`, `tests/peer_tcp.rs` | `check_refuses_*` (four), `a_bad_envelope_is_never_received_and_its_sender_gives_up`, `a_bad_envelope_is_never_received_over_tcp` |
| **The invariant under random faults** (randomized: loss, duplicates, delay, disconnection) | `tests/peer_sim.rs` | `delivery_invariant_holds_under_random_faults` |
| **The invariant over TCP** (randomized: cuts, stalls, refused connections, restarts) | `tests/peer_tcp.rs` | `delivery_invariant_holds_over_tcp_with_breaks_and_restarts` |
| The wire budget: no copy arrives after its receiver could have forgotten it | `tests/peer_tcp.rs` | `a_stalled_connection_is_aborted_and_its_frames_never_arrive_late`, `a_frame_that_waited_too_long_in_its_queue_is_dropped`, `a_slow_poll_drops_stale_arrivals` |
| Connections: one per pair, idle close and reopen, backoff, bounds | `tests/peer_tcp.rs` | `many_sends_to_one_address_share_one_connection`, `an_idle_connection_closes_and_the_next_send_reopens_it`, `a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off`, `more_addresses_than_max_links_are_dropped_not_grown` |
| Bad input on the socket closes only that connection | `tests/peer_tcp.rs`, `tests/peer_host.rs` | `an_oversized_frame_closes_the_connection_without_reading_it`, `garbage_or_a_non_p2p_frame_closes_only_that_connection`, `a_garbage_first_frame_on_the_shared_door_does_not_reach_the_link` |
| PeerHost: one address for claims and P2P; the row and the link follow the same lifecycle | `tests/peer_host.rs` | `one_address_takes_claims_and_p2p`, `the_row_follows_the_lifecycle_too`, `an_offline_peer_gets_nothing_and_its_sends_give_up`, `discovery_then_p2p_on_three_real_nodes` |
| The servers count every frame they read and write, and every P2P frame (which they skip) | `net`, `directory::net` | `a_server_counts_every_frame_it_reads`, `a_server_counts_its_replies`, `a_server_ignores_peer_traffic` |
| **The servers carry no P2P** on three real nodes; the same exchange through the servers does show in their bytes | `tests/peer_bench.rs` | `one_bench_run_on_three_real_nodes`, `the_tool_runs_against_three_real_nodes` |
| The bench's two-PC modes refuse an address the other PC cannot reach | `peer::bench`, `tests/peer_bench.rs` | `the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach`, `the_tool_refuses_both_ends_at_once` |
| The lab checker's four rules, each on hand-written logs | `peer::check` | `a_copy_received_twice_by_one_incarnation_breaks_rule_1`, `a_send_of_a_clean_process_ends_exactly_once`, `a_give_up_while_both_ends_were_reachable_breaks_rule_3`, `an_acknowledged_send_missing_from_a_clean_receivers_log_breaks_rule_4`, and nine more |
| The lab tool on three in-process servers: no fault; a cut and a killed host | `tests/peer_check.rs` | `three_hosts_with_no_fault_deliver_everything_once`, `a_cut_and_a_killed_host_are_excused_and_everything_else_is_delivered` |
| Cores run unchanged on the fake network and on TCP | `tests/peer_contract.rs`, `tests/peer_tcp.rs` | `an_echo_core_answers_through_simlinks`, `the_link_offline_matches_simlinks` |

## Cross-testing

- **Of role 2, by role 1:** `tests/gossip_cross_tcp.rs`, on branch `p2-gossip-cross-tcp`. It runs the
  split list on the TCP link, with one host cut off for 400 ms and for 1.7 s. The proxies hold
  acknowledgements back, so the link gives up on frames that did arrive. Every listener takes every
  summary in, each message ID once, within the role's own bound. Four mutation entries are added to
  the `p2-gossip` group; all four are caught.
- **Of role 1, by role 6:** `tests/p2_link_cross.rs` runs the Phase 2 workload over the link (200
  peers, loss, duplicates, offline periods) on SimLinks and on TCP, and checks the promises from
  outside.

## Lab tests (`docs/p2-peer-lab.md`)

| # | What it shows | Tool |
|---|---|---|
| 0.1 | The tests above pass on every lab PC | `cargo test` |
| 1.1 | Peers on three client PCs find each other through the servers within 5 s | `rm-p2pcheck` |
| 2.1, 2.2 | No P2P frame reaches a server; the servers' bytes do not grow with the P2P bytes, on every client-PC pair and at 16× the rate | `rm-p2pbench` |
| 3.1–3.3 | Round trips direct against through the servers; the link's frames, resends and duplicates per message | both |
| 4.1–4.8 | The four rules with no fault, cuts of 3 s and 15 s, 5% and 20% loss, 100 ms and 1 s delay, a killed peer process, a 40 s idle period, and a frozen process (the known limit) | `rm-p2pcheck` |
| 5.1–5.4 | P2P while the cloud fails: a server silent 20 s, a server restarted, all three stopped, and a peer restart while a server is silent | `rm-p2pcheck` |
| 6.1, 6.2 | 300 peers per client PC; a 30-minute soak with a fault every minute | `rm-p2pcheck` |

The lab checker reads every PC's log and the fault times, and applies four rules:
1. no receiver incarnation received a message twice;
2. a cleanly ended process's sends each ended once;
3. a send was delivered if no cut, freeze or kill touched either PC from 1 s before it until the
   give-up time plus 1 s after it, and its receiver was running. A stall a process records itself
   (its loop did not run for over 0.5 s) counts as a freeze;
4. an acknowledged message is in a receiver's log.

Loss, delay and server faults excuse nothing. A run passes only if rule 3 applied to at least one send.

## Mutation checks

`python tools/mutation_check.py --group p2-peer` covers every rule above: the envelope checks, the
receipt protocol, the TCP link's wire budget and readers, PeerHost's lifecycle, the server counters,
the bench's verdict and address checks, and the lab checker's rules. Each entry removes one rule and
names the test that must then fail.
