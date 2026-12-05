"""Mutation check: break each fix on purpose and confirm that its test fails."""
import os
import subprocess
import sys

os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
MUT = [
    # (file, original, mutated, test filter, cargo args)
    ("src/raft/mod.rs", "} else if force {\n                // While the snapshot", "} else if false && force {\n                // While the snapshot", "a_peer_waiting_for_a_snapshot", ["--lib"]),
    ("src/sm.rs", "if c.validate().is_err() {", "if false && c.validate().is_err() {", "an_unusable_configuration", ["--lib"]),
    ("src/sm.rs", "expires_ms: ts.saturating_add(spec.ttl_ms) });", "expires_ms: ts.wrapping_add(spec.ttl_ms) });", "a_huge_lifetime", ["--lib"]),
    ("src/raft/storage.rs", "let m: MetaFile = bincode::deserialize(&bytes).map_err(|e| damaged(\"meta.bin\", e))?;", "let m: MetaFile = bincode::deserialize(&bytes).unwrap_or(MetaFile { term: 0, voted_for: None });", "a_damaged_vote_or_snapshot", ["--lib"]),
    ("src/raft/storage.rs", "let s: SnapFile = bincode::deserialize(&bytes).map_err(|e| damaged(\"snapshot.bin\", e))?;", "let Ok(s) = bincode::deserialize::<SnapFile>(&bytes) else { return Ok(p) };", "a_damaged_vote_or_snapshot", ["--lib"]),
    ("src/node.rs", "Event::Peer(_, PeerMsg::Paxos(m)) => !direct || keeps_alive(m),", "Event::Peer(_, PeerMsg::Paxos(m)) => false && keeps_alive(m),", "keep_alive_traffic", ["--lib"]),
    ("src/node.rs", "every + (id.max(1) as u64 - 1) * (every / 10)", "every", "peers_snapshot_at_different", ["--lib"]),
    ("src/loadmon.rs", "c[W_QUEUE] = norm((self.queue_len() + promised) as f64, cfg.max_queue as f64);", "c[W_QUEUE] = norm(self.queue_len() as f64, cfg.max_queue as f64); let _ = promised;", "work_just_won", ["--lib"]),
    ("src/net.rs", "    if got != len {\n        return Err(io::ErrorKind::UnexpectedEof.into());\n    }", "    let _ = got;", "a_frame_that_announces", ["--lib"]),
    ("src/client.rs", "        let _forget = Forget { inner: &self.inner, id };", "        let _forget = Forget { inner: &self.inner, id: RequestId { client: 0, seq: 0 } };", "leaves_nothing_behind", ["--lib"]),
    ("src/bin/rm-load.rs", ".chain(std::iter::once(to.max(from)))", "", "longest_gap", ["--bin", "rm-load"]),
    ("src/node.rs", "                    if *victim == me && live && self.ready {\n                        self.begin_silence(*duration_ms);", "                    if *victim == me && live && self.ready {\n                        self.begin_silence(*duration_ms / 3);", "peers_agree_on_a_fault_victim", ["--test", "cluster"]),
    ("src/node.rs", "                self.submit(CmdKind::FaultInject { fault_id: wall, victim, duration_ms });", "                let _ = (victim, duration_ms);", "periodic_agreed_faults", ["--test", "cluster"]),
    ("src/raft/mod.rs", "                } else if last_index > self.commit {\n                    let data = Arc::new(data);", "                } else if false && last_index > self.commit {\n                    let data = Arc::new(data);", "lagging_node_is_restored_from_snapshot", ["--lib"]),
    ("src/paxos/mod.rs", "        if index > self.applied {\n            self.install(", "        if false && index > self.applied {\n            self.install(", "a_peer_behind_the_compaction_point_gets_the_snapshot", ["--lib"]),
    ("src/paxos/mod.rs", "        if index > self.applied {\n            self.install(", "        if false && index > self.applied {\n            self.install(", "a_node_far_behind", ["--test", "cluster"]),
    # Third audit (design log D47-D52).
    ("src/raft/mod.rs", "if last_index > self.commit && self.term_at(last_index) == Some(last_term) {", "if false && last_index > self.commit && self.term_at(last_index) == Some(last_term) {", "a_snapshot_keeps", ["--lib"]),
    ("src/raft/mod.rs", "so it waits for that write like everything else.\n        self.gate(out);", "so it waits for that write like everything else.", "an_acknowledgement_waits", ["--lib"]),
    ("src/node.rs", "winner.filter(|w| *w != me && overdue && policy", "winner.filter(|w| false && *w != me && overdue && policy", "overdue_work_under_a_baseline_is_reassigned_to_the_computed_winner", ["--lib"]),
    ("src/node.rs", "if worker != me && self.work_seen.age(request, attempt as u64, now) >= timeout {", "if false && worker != me && self.work_seen.age(request, attempt as u64, now) >= timeout {", "overdue_work_of_any_peer", ["--test", "cluster"]),
    ("src/client.rs", "let w = pending.entry(id).or_insert_with(|| Waiting { started,", "pending.remove(&id);\n            let w = pending.entry(id).or_insert_with(|| Waiting { started,", "two_callers", ["--lib"]),
    ("src/stats.rs", "31..=40 => 2.040,", "31..=40 => 2.021,", "the_critical_value", ["--lib"]),
    ("src/bin/rm-load.rs", "map_or(false, |n| (1..=nodes).contains(&n))", "is_ok()", "a_node_to_inject", ["--bin", "rm-load"]),
    # Closing the gaps against the survey (design log D53-D57).
    ("src/select.rs", "|| *config_version != cfg.version ||", "||", "evidence_from_another_configuration", ["--lib"]),
    ("src/select.rs", "Selection::StaticId => cfg.policy == Policy::StaticId && winner_static", "Selection::StaticId => winner_static", "an_assignment_decided_under_another_policy", ["--lib"]),
    ("src/raft/mod.rs", "if self.cfg.check_quorum && !transfer && term > self.term", "if self.cfg.check_quorum && term > self.term", "leadership_is_handed_over", ["--lib"]),
    ("src/raft/mod.rs", "if self.role != Role::Leader || self.transfer.is_some() {", "if self.role != Role::Leader {", "leadership_is_handed_over", ["--lib"]),
    ("src/raft/mod.rs", "                // The target did not take over in time; carry on as leader.\n                self.transfer = None;", "                // The target did not take over in time; carry on as leader.", "a_transfer_to_an_unreachable", ["--lib"]),
    ("src/baseline.rs", "for n in self.others.iter().filter(|n| **n < self.id) {", "for n in self.others.iter() {", "bully_message_counts", ["--lib"]),
    # Measurements and lossy links (design log D59-D61).
    ("src/net.rs", "if now_ms >= self.until_ms.load(Ordering::Relaxed) {", "if false && now_ms >= self.until_ms.load(Ordering::Relaxed) {", "injected_faults_follow", ["--lib"]),
    ("src/bin/rm-load.rs", "*attempt > 1 && *start <= fault_from", "*start <= fault_from", "the_first_reassigned_completion", ["--bin", "rm-load"]),
    # Closing the open Phase 1 items (design log D69).
    ("src/node.rs", "Outcome::Conflict if mine && awaited && my_attempt", "Outcome::Conflict if mine && my_attempt", "a_conflicting_completion_in_the_log_twice", ["--lib"]),
    # The shared log (design log D73): the critical rules of the Paxos core.
    ("src/paxos/mod.rs", "if ballot > a.promised && ballot >= floor {", "if ballot >= floor {", "a_lower_ballot_is_rejected_after_a_promise", ["--lib"]),
    ("src/paxos/mod.rs", "if ballot >= a.promised && ballot >= floor {", "if ballot >= floor {", "an_accept_below_the_promise_is_rejected", ["--lib"]),
    ("src/paxos/mod.rs", "if self.writes <= self.durable {", "if true || self.writes <= self.durable {", "a_promise_is_not_revealed_before_it_is_durable", ["--lib"]),
    ("src/paxos/mod.rs", "let adopted = p.promises.values().flatten().max_by_key(|(b, _)| *b).map(|(_, v)| v.clone());", "let adopted: Option<Value> = None;", "the_highest_accepted_value_is_adopted", ["--lib"]),
    ("src/paxos/mod.rs", "let adopted = p.promises.values().flatten().max_by_key(|(b, _)| *b).map(|(_, v)| v.clone());", "let adopted = p.promises.values().flatten().min_by_key(|(b, _)| *b).map(|(_, v)| v.clone());", "the_highest_accepted_value_is_adopted", ["--lib"]),
    ("src/paxos/mod.rs", "let adopted = p.promises.values().flatten().max_by_key(|(b, _)| *b).map(|(_, v)| v.clone());", "let adopted: Option<Value> = None;", "a_gap_left_by_a_dead_proposer_is_filled_with_its_accepted_value", ["--lib"]),
    ("src/paxos/mod.rs", "let adopted = p.promises.values().flatten().max_by_key(|(b, _)| *b).map(|(_, v)| v.clone());", "let adopted: Option<Value> = None;", "safety_holds_under_loss", ["--lib"]),
    ("src/paxos/mod.rs", "(self.cfg.peers.len() + 1) / 2 + 1", "1", "two_silent_peers_choose_nothing", ["--lib"]),
    ("src/paxos/mod.rs", "self.bookmark.map_or(false, |b| self.applied >= b)", "self.bookmark.map_or(false, |_| true)", "a_returning_peer_is_not_caught_up_until_it_reaches_the_bookmark", ["--lib"]),
    ("src/paxos/mod.rs", "            if chosen_upto == 0 {", "            if true {", "a_lost_disk_does_not_vote_until", ["--lib"]),
    ("src/paxos/mod.rs", "                if p.own.is_empty() {\n                    p.own = vec!", "                if false && p.own.is_empty() {\n                    p.own = vec!", "a_proposer_that_gave_way_never_proposes_an_empty_slot", ["--lib"]),
    # The node on the shared log (design log D73-D75).
    ("src/node.rs", "            if !self.ready || self.is_silent() {\n                continue;\n            }\n            match op {", "            match op {", "a_peer_that_is_not_ready_answers_no_status_read", ["--lib"]),
    ("src/node.rs", "nodes.iter().filter(|n| **n != me && key(**n) < mine).count()", "0", "rank_is_a_permutation", ["--lib"]),
    ("src/node.rs", "            applied: self.sm.applied,", "            applied: self.paxos.applied_index(),", "status_reports_the_index_its_state_hash_belongs_to", ["--lib"]),
    ("src/node.rs", "        for t in self.last_heard.values_mut() {\n            *t = now;\n        }", "", "a_returning_peer_does_not_suspect_peers_it_could_not_hear", ["--lib"]),
    # The directory and resource claims (design log D77-D82): the cores.
    ("src/directory/mod.rs", "            if key < have {", "            if key < have && false {", "copies_never_go_back", ["--lib"]),
    ("src/directory/mod.rs", ">= expiry).map(|(id, _)| *id)", ">= expiry * 10).map(|(id, _)| *id)", "copies_never_go_back", ["--lib"]),
    ("src/directory/mod.rs", "MarkKind::Left => key > m.mark.key,", "MarkKind::Left => true,", "an_update_older_than_a_leave", ["--lib"]),
    ("src/directory/mod.rs", "self.publish(row, now_ms.saturating_sub(*age_ms))", "self.publish(row, now_ms)", "a_copy_that_missed_everything", ["--lib"]),
    ("src/directory/msg.rs", "if self.zone >= ZONES {", "if false && self.zone >= ZONES {", "rows_from_clients_are_checked", ["--lib"]),
    ("src/directory/claim.rs", "                self.stats.refused_held += 1;\n                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));", "                self.stats.refused_held += 1;\n                let _ = h;", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "if attempt < seen.0 {", "if false && attempt < seen.0 {", "claims_never_give_one_item", ["--lib"]),
    # Phase 2: client subscriptions, subscribed zones, changes since (design log D140-D142).
    ("src/directory/claim.rs", "h.request == request && h.attempt == attempt && h.claimer == claimer && plan >= h.plan", "h.request == request && h.claimer == claimer && plan >= h.plan", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "h.claimer == claimer && plan >= h.plan", "h.claimer == claimer", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "lease_ms: h.until_ms.saturating_sub(now_ms), version: h.version", "lease_ms: self.lease_ms, version: h.version", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "            out.push(self.release(it));", "            let _ = it;", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "                _ => Next::Release,", "                _ => Next::Nothing,", "claims_never_give_one_item", ["--lib"]),
    # The directory in the node, the log and the transport (design log D82).
    ("src/node.rs", "                if left >= margin {", "                if true || left >= margin {", "a_grant_with_too_little_time_left_is_given_back", ["--lib"]),
    ("src/node.rs", "        if claimed.is_empty() {\n            // Nothing to claim", "        if true {\n            // Nothing to claim", "the_planner_uses_only_resources_it_was_granted", ["--test", "directory"]),
    ("src/node.rs", "                if self.is_silent() || !self.dir.is_settled(now) {", "                if self.is_silent() {", "only_a_settled_copy_answers_queries", ["--lib"]),
    ("src/sm.rs", "            return Outcome::Stale;\n        }\n        // One owner and item per plan item", "        }\n        // One owner and item per plan item", "a_claimed_plan_is_accepted_for_the_current_attempt_only", ["--lib"]),
    ("src/node.rs", "        self.dir.mark_behind(now);\n", "", "a_copy_returning_from_a_silence_answers_no_query", ["--lib"]),
    ("src/net.rs", "                        if silent.load(Ordering::Relaxed) && !subscription {\n                            continue;\n                        }", "", "a_silenced_server_recovers_its_table", ["--test", "directory"]),
    # Choosing the worker without the log (design log D84-D93).
    ("src/node/direct.rs", "        if old == Some(me) && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_none()) {", "        if false && old == Some(me) && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_none()) {", "a_cheaper_late_bid_stops", ["--lib"]),
    ("src/node/direct.rs", "        if old == Some(me) && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_none()) {", "        if false && old == Some(me) && self.my_jobs.get(&request).is_some_and(|j| j.attempt == attempt && j.sent.is_none()) {", "late_bids_from_a_server_the_requests_reach_late", ["--test", "direct"]),
    ("src/node/direct.rs", "j.attempt == attempt && j.sent.is_none()) {\n            self.counters.late_bid_stops", "j.attempt == attempt) {\n            self.counters.late_bid_stops", "a_late_bid_does_not_stop_a_plan_already_sent", ["--lib"]),
    ("src/client.rs", "                for l in &self.links {\n                    let _ = l.send(take.clone());\n                }\n", "", "the_first_plan_is_returned_and_take_sent_before_it", ["--lib"]),
    ("src/client.rs", "                let _ = self.links[from].send(encode(&Frame::Client(ClientMsg::NotTaken { request: id, worker, attempt, plan })));", "                let _ = (from, worker, attempt, plan);", "a_later_plan_gets_not_taken", ["--lib"]),
    ("src/client.rs", "                t.acked[index] = true;", "                let _ = (t, index);", "take_is_resent_until_acknowledged", ["--lib"]),
    ("src/node/direct.rs", "            self.peer_send(from, PeerMsg::AlreadyTaken { request: bid.request, worker, attempt, plan });", "            let _ = (worker, attempt, plan);", "already_taken_stops_a_rebidding_server_before_it_plans", ["--lib"]),
    ("src/node/direct.rs", "        let taken_here = worker == me &&", "        let taken_here = false && worker == me &&", "on_take_the_taken_worker_keeps_its_claims", ["--lib"]),
    ("src/node/direct.rs", "        self.d_stop(request, \"taken_elsewhere\");", "", "on_take_every_other_server_releases_its_own", ["--lib"]),
    ("src/node/direct.rs", "        self.d_stop(request, \"taken_elsewhere\");", "", "not_taken_releases_the_claims_and_records_the_outcome", ["--lib"]),
    ("src/node/direct.rs", "        self.d_stop(request, \"taken_elsewhere\");", "", "a_taken_record_from_the_log_stops_a_server_that_missed_the_take", ["--lib"]),
    ("src/node/direct.rs", "            self.d_open(request, attempt + 1, Some(x));", "            self.d_open(request, attempt + 1, None);", "suspecting_a_server_rebids_exactly_its_unconfirmed_requests_leaving_it_out", ["--lib"]),
    ("src/node/direct.rs", "        if Some(bid.entry.node) == r.exclude {", "        if false && Some(bid.entry.node) == r.exclude {", "a_server_that_has_not_suspected_yet_joins_a_rebid", ["--lib"]),
    ("src/node/direct.rs", "        let wrong = after < WRONG_SUSPICION_MS;", "        let wrong = after > WRONG_SUSPICION_MS;", "a_wrong_suspicion_is_counted", ["--lib"]),
    ("src/node/direct.rs", "                    Some(w) if w != me && age >= timeout << (a.saturating_sub(1)).min(OVERDUE_DOUBLINGS) => Some((*id, *a, Some(w))),", "                    Some(w) if w != me && age >= (timeout * 1000) << (a.saturating_sub(1)).min(OVERDUE_DOUBLINGS) => Some((*id, *a, Some(w))),", "overdue_work_is_rebid_without_its_worker", ["--lib"]),
    ("src/node/direct.rs", "        let (attempt, exclude) = newest.map_or((1, None), |(a, _, x)| (a, x));", "        self.dreqs.get_mut(&id).unwrap().attempts.clear();\n        let (attempt, exclude) = newest.filter(|_| false).map_or((1, None), |(a, _, x)| (a, x));", "bids_that_arrive_before_the_request_are_kept", ["--lib"]),
    ("src/node/direct.rs", "        if let Some((plan, attempt)) = self.my_jobs.get(&id).filter(|j| !j.aborting).and_then(|j| j.sent.as_ref().map(|(p, _)| (p.clone(), j.attempt))) {", "        if let Some((plan, attempt)) = None::<(Plan, u32)> {", "a_client_retry_gets_the_plan_already_sent", ["--lib"]),
    ("src/node/direct.rs", "        if let Some(job) = self.my_jobs.remove(&request) {\n            job.cancel.store(true, Ordering::Relaxed);\n        }", "        if let Some(job) = self.my_jobs.remove(&request) {\n            let _ = job;\n        }", "a_cheaper_late_bid_stops_a_running_job", ["--lib"]),
    ("src/node.rs", "                if refusals.iter().any(|r| r.reason == RefuseReason::Superseded) {", "                if false && refusals.iter().any(|r| r.reason == RefuseReason::Superseded) {", "a_refused_resource_is_left_out_of_the_next_plan", ["--lib"]),
    ("src/node.rs", "                if !self.direct() {\n                    self.rounds.clear();\n                }", "                self.rounds.clear();\n                for r in self.claiming.keys().copied().collect::<Vec<_>>() {\n                    self.close_round(r, 0);\n                }", "installing_a_snapshot_keeps_a_directory_mode_plan", ["--lib"]),
    ("src/node.rs", "Event::Peer(_, PeerMsg::Paxos(m)) => !direct || keeps_alive(m),", "Event::Peer(_, PeerMsg::Paxos(m)) => true || keeps_alive(m),", "in_directory_mode_the_log_waits_behind_load", ["--lib"]),
    ("src/planner.rs", "        if cancel.load(Ordering::Relaxed) {\n            return None;\n        }", "", "the_planner_returns_early_when_cancelled", ["--lib"]),
    ("src/sm.rs", "                return if same { Outcome::Duplicate } else { Outcome::Conflict };", "                let _ = same;\n                return Outcome::Duplicate;", "a_repeated_taken_is_a_duplicate_and_a_different_one_a_conflict", ["--lib"]),
    ("src/sm.rs", "            Some(rec) if rec.done.is_none() && attempt > rec.attempt => {", "            Some(rec) if rec.done.is_none() && attempt != rec.attempt => {", "started_records_every_fact", ["--lib"]),
    # The owner neither takes over (D89) nor shares (D93) another claim's hold of the same request.
    ("src/directory/claim.rs", "                self.stats.refused_same_request += 1;\n                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));", "                self.stats.refused_same_request += 1;\n                let _ = h;", "a_higher_attempt_does_not_take_over", ["--lib"]),
    ("src/directory/claim.rs", "                self.stats.refused_same_request += 1;\n                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));", "                self.stats.refused_same_request += 1;\n                let _ = h;", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "                self.stats.refused_same_request += 1;\n                return refuse(RefuseReason::Held, owner.row().version, now_ms.saturating_sub(h.since_ms));", "                self.stats.refused_same_request += 1;\n                let _ = h;", "a_taken_plan_keeps_its_leases_when_a_later_attempt_claims", ["--lib"]),
    ("src/directory/claim.rs", "Some(h) if h.request == request && h.attempt == attempt && h.claimer == claimer => {", "Some(h) if h.request == request && h.attempt == attempt => {", "two_servers_on_one_attempt_do_not_share_a_grant", ["--lib"]),
    ("src/directory/claim.rs", "h.claimer == claimer && plan >= h.plan", "plan >= h.plan", "two_servers_on_one_attempt_do_not_share_a_grant", ["--lib"]),
    # An idle server's service time fades, so a server that was slow wins work again (D95).
    ("src/loadmon.rs", "self.service_us -= EWMA * self.service_us;", "", "a_slow_service_time_fades", ["--lib"]),
    ("src/loadmon.rs", ">= SERVICE_IDLE_MS {", "> SERVICE_IDLE_MS {", "a_slow_service_time_fades", ["--lib"]),
    ("src/loadmon.rs", "if self.queue_len() == 0 && now_ms", "if now_ms", "a_node_with_work_in_hand", ["--lib"]),
    ("src/loadmon.rs", "self.service_at_ms = now_ms;", "let _ = now_ms;", "a_finished_job_restarts_the_idle_wait", ["--lib"]),
    ("src/node.rs", "            self.mon.fade_idle_service(now);\n", "", "a_server_that_was_slow_gets_work_again", ["--test", "direct"]),
]
# Student 5's work in Phase 2 (design log D140-D145): `python tools/mutation_check.py --group p2-directory`
# runs every one of these, whatever file it is in.
P2_DIRECTORY = [
    # The merged view of three servers' streams (directory/watch.rs, D140, D145).
    ("src/directory/watch.rs", "            if key > have.key() {", "            if key >= have.key() {", "the_same_change_from_three_servers", ["--lib"]),
    ("src/directory/watch.rs", "if key < g.key || (g.retired && key == g.key) {", "if key < g.key {", "after_a_leave_only_a_higher_key", ["--lib"]),
    ("src/directory/watch.rs", "        held.retain(|_, k| *k > key);", "        held.retain(|_, k| *k >= key);", "a_leave_is_final_even_after_another_servers_expiry", ["--lib"]),
    ("src/directory/watch.rs", "if held.remove(&server).is_none() || !held.is_empty() {", "if held.remove(&server).is_none() {", "one_servers_expiry_does_not_hide_a_row_the_others_hold", ["--lib"]),
    ("src/directory/watch.rs", "            self.retire(row.id, key, DownWhy::MovedOut, now_ms, out);\n            return;", "            return;", "an_older_version_does_not_come_back_after_a_newer_one_moved_out", ["--lib"]),
    ("src/directory/watch.rs", "            self.retire(row.id, key, DownWhy::MovedOut, now_ms, out);\n            return;", "            return;", "a_zone_move_is_down", ["--lib"]),
    ("src/directory/watch.rs", "            None => {\n                self.gone.insert(id, Gone { key, retired: true, until_ms });\n            }", "            None => {}", "a_leave_for_a_row_the_view_never_got_stops_a_late_copy", ["--lib"]),
    ("src/directory/watch.rs", "        for id in ids {\n            self.let_go(server, id, DownWhy::Gone, now_ms, &mut out);", "        for id in ids {\n            let _ = id;", "a_row_only_a_lost_server_held_leaves_the_view", ["--lib"]),
    ("src/directory/watch.rs", "        for id in dropped {\n            self.let_go(", "        for id in dropped.into_iter().take(0) {\n            self.let_go(", "a_list_replaces_what_its_server_holds_in_the_view", ["--lib"]),
    ("src/directory/watch.rs", "self.gone.insert(id, Gone { key, retired: false, until_ms: now_ms + self.forget_ms });", "self.gone.insert(id, Gone { key, retired: true, until_ms: now_ms + self.forget_ms });", "an_expiry_is_down_once_and_the_same_key_brings_the_row_back", ["--lib"]),
    ("src/directory/watch.rs", "        for id in dropped {\n            self.let_go(", "        for id in dropped.into_iter().take(0) {\n            self.let_go(", "the_view_matches_the_servers", ["--lib"]),
    # Subscribed zones and the subscriber index (directory/msg.rs and mod.rs, D141, D145).
    ("src/directory/msg.rs", "if self.subscribed[..i].contains(z) {", "if false {", "zone_subscribers_are_found", ["--test", "directory"]),
    ("src/directory/mod.rs", "        for r in std::iter::once(row).chain(old) {", "        for r in std::iter::once(row) {", "a_change_reaches_exactly_the_subscribers_it_matches", ["--lib"]),
    ("src/directory/mod.rs", "            for z in &r.subscribed {\n                if let Some(set) = self.by_listening.get(z) {", "            for z in r.subscribed.iter().take(0) {\n                if let Some(set) = self.by_listening.get(z) {", "a_change_reaches_exactly_the_subscribers_it_matches", ["--lib"]),
    # The server side of subscriptions (node.rs, net.rs, D140, D144, D145).
    ("src/node.rs", "        self.subs_to_list.extend(self.client_subs.keys().copied());", "", "after_a_silence_a_server_lists_again", ["--test", "directory"]),
    ("src/node.rs", "if self.dir.filter_of(old) == Some(filter) {", "if false {", "a_subscriber_sees_a_join", ["--test", "directory"]),
    ("src/node.rs", "if self.client_subs.is_empty() || self.is_silent() || !self.dir.is_settled(now) {", "if self.client_subs.is_empty() || self.is_silent() {", "a_subscription_is_listed_only_once_the_copy_is_settled", ["--lib"]),
    ("src/node.rs", "if self.client_subs.is_empty() || self.is_silent() || !self.dir.is_settled(now) {", "if self.client_subs.is_empty() || !self.dir.is_settled(now) {", "a_silent_server_pushes_nothing_and_lists_again_when_it_returns", ["--lib"]),
    ("src/node.rs", "let list = self.subs_to_list.contains(&id) || self.dir.overflowed(id);", "let list = self.subs_to_list.contains(&id);", "a_subscriber_whose_queue_overflowed_gets_the_full_list", ["--lib"]),
    ("src/node.rs", "            if sub.conn.dir_backlog() >= SUB_BACKLOG {", "            if false {", "a_stalled_subscriber_costs_bounded_memory", ["--lib"]),
    ("src/node.rs", "            if list && budget == 0 {", "            if false {", "lists_owed_after_a_silence_are_paced_over_ticks", ["--lib"]),
    ("src/node.rs", "                self.changes = ChangeIndex::from_snapshot(index, &self.sm);\n                // In directory mode", "                // In directory mode", "an_installed_snapshot_rebuilds_the_change_index", ["--lib"]),
    ("src/net.rs", "        let n = dir_weight(&first);", "        if conn.read_closed() { return; }\n        let n = dir_weight(&first);", "a_client_that_half_closes_its_connection_still_gets_every_reply", ["--test", "directory"]),
    ("src/net.rs", "if silent.load(Ordering::Relaxed) && !subscription {", "if silent.load(Ordering::Relaxed) {", "a_subscription_made_while_a_server_is_silent_reaches_it_afterwards", ["--test", "directory"]),
    ("src/net.rs", "    conn.close_read();\n}", "}", "a_client_that_goes_away", ["--test", "directory"]),
    # The client side (client.rs, D140, D144, D145).
    ("src/client.rs", "            for frame in inner.subscribe_frames() {", "            for frame in Vec::<Vec<u8>>::new() {", "a_subscription_is_sent_again", ["--lib"]),
    ("src/client.rs", "        if was && !cut {", "        if false {", "a_cut_client_catches_up", ["--test", "directory"]),
    ("src/client.rs", "            reader.abort();\n            inner.on_link_lost(index);\n        }", "            reader.abort();\n        }", "a_row_held_only_by_a_server_that_went_away_leaves_the_view", ["--lib"]),
    ("src/client.rs", "                                inner.cut_dropped.fetch_add(1, Ordering::Relaxed);\n                                continue;", "                                inner.cut_dropped.fetch_add(1 + std::iter::from_fn(|| rx.try_recv().ok()).count() as u64, Ordering::Relaxed);\n                                continue;", "reconnecting_while_a_frame_is_being_dropped_subscribes_again", ["--lib"]),
    ("src/client.rs", "            held.push(self.sid);\n            return;", "            return;", "a_subscription_dropped_while_cut_ends_on_every_server", ["--test", "directory"]),
    ("src/client.rs", "            let _ = self.links[from].send(encode(&Frame::Client(ClientMsg::Dir(DirMsg::Unsubscribe { sid }))));", "", "a_push_for_a_dropped_subscription_is_answered_with_unsubscribe", ["--lib"]),
    # Client-side faults on the host (directory/net.rs, D144, D145).
    ("src/directory/net.rs", "                h.stopped = false;\n                h.table.expire(&mut h.owner, now);", "                h.table.expire(&mut h.owner, now);", "a_disconnected_client_expires_and_returns", ["--test", "directory"]),
    ("src/directory/net.rs", "                h.stopped = false;\n                h.table.expire(&mut h.owner, now);", "                h.stopped = false;", "a_reconnected_client_publishes_its_row_as_it_is_now", ["--lib"]),
    ("src/directory/net.rs", "if self.storage_error.is_some() || self.cut {", "if self.storage_error.is_some() {", "a_cut_host_answers_no_claims", ["--lib"]),
    # "Changes since" (node/changes.rs, D142, D145).
    ("src/node/changes.rs", "if changes.len() >= limit && changes.last().is_some_and(|c| c.changed_at < at) {", "if changes.len() >= limit {", "none_is_split", ["--lib"]),
    ("src/node/changes.rs", "Bound::Excluded((since, RequestId { client: u64::MAX, seq: u64::MAX }))", "Bound::Included((since, RequestId { client: 0, seq: 0 }))", "changes_since_an_index", ["--lib"]),
    ("src/node/changes.rs", "if let Some(id) = request.filter(|_| changed) {", "if let Some(id) = request {", "a_duplicate_record_is_not_a_change", ["--lib"]),
    ("src/node/changes.rs", "                self.planned.remove(&id);\n                self.set(id, index);", "                self.planned.remove(&id);", "a_plan_collected_while_its_incident_stays_is_a_change", ["--lib"]),
    ("src/node/changes.rs", "            for id in &collected {\n                self.remove(id);\n            }", "            let _ = &collected;", "a_collected_incident_leaves_the_index", ["--lib"]),
]
MUT += P2_DIRECTORY
# Student 4's work in Phase 2 (design log D130-D139): `python tools/mutation_check.py --group p2-claims`.
SIM = "an_item_is_held_by_one_party_or_is_reconciling_never_silently_by_two"
P2_CLAIMS = [
    # The owner's rule for claims made offline (directory/claim.rs, D131).
    ("src/directory/claim.rs", "                if !acted {\n                    self.contests.stats.spec_stale += 1;", "                if true {\n                    self.contests.stats.spec_stale += 1;", SIM, ["--lib"]),
    ("src/directory/claim.rs", "c.losers.retain(|_, until| *until > now_ms);", "c.losers.retain(|_, until| *until > now_ms + 100);", "a_contest_ends_when_the_losers_lease_runs_out", ["--lib"]),
    ("src/directory/claim.rs", "self.grant(owner, item.item, request, 0, party.claimer, 0, left_ms.max(1), now_ms);", "self.grant(owner, item.item, request, 0, party.claimer, 0, (left_ms / 2).max(1), now_ms);", SIM, ["--lib"]),
    ("src/directory/claim.rs", "        let contested: Vec<u32> = self.contests.open.keys().copied().collect();", "        self.contests.open.clear();\n        let contested: Vec<u32> = self.contests.open.keys().copied().collect();", SIM, ["--lib"]),
    ("src/directory/claim.rs", "let changed = self.contests.changed.get(&item.item).is_some_and(|k| *k > seen);", "let changed = false;", "a_past_overlap_is_counted_and_granted", ["--lib"]),
    ("src/directory/claim.rs", "        if let Some(c) = self.contests.open.get(&item.item) {\n            self.contests.stats.refused_contested += 1;", "        if let Some(c) = self.contests.open.get(&item.item).filter(|_| false) {\n            self.contests.stats.refused_contested += 1;", "two_peers_that_both_acted_make_the_item_reconciling_until_the_loser_withdraws", ["--lib"]),
    # The peer's side (peer/reconcile.rs, D131, D136).
    ("src/peer/reconcile.rs", "            SpecState::Offline | SpecState::Sent { .. } | SpecState::Held | SpecState::Contested => now_ms < e.claim.ends_ms(),\n            _ => false,", "            SpecState::Offline | SpecState::Sent { .. } | SpecState::Held | SpecState::Contested | SpecState::Withdrawing { .. } => now_ms < e.claim.ends_ms(),\n            _ => false,", SIM, ["--lib"]),
    ("src/peer/reconcile.rs", "ClaimMsg::Refused { reason: RefuseReason::Contested, .. } if e.claim.acted => {", "ClaimMsg::Refused { reason: RefuseReason::Contested, .. } if false => {", SIM, ["--lib"]),
    ("src/peer/reconcile.rs", "Some(e) if e.state == SpecState::Offline && !e.sent => {", "Some(e) if e.state == SpecState::Offline => {", "a_late_answer_counts_and_a_sent_claim_is_never_acted_on", ["--lib"]),
    ("src/peer/reconcile.rs", "let waiting = matches!(e.state, SpecState::Sent { .. }) || (e.state == SpecState::Offline && e.sent);", "let waiting = matches!(e.state, SpecState::Sent { .. });", "a_late_answer_counts_and_a_sent_claim_is_never_acted_on", ["--lib"]),
    # The contract's claim keeps its request, lease and acted flag (peer/reconcile.rs, D138).
    ("src/peer/reconcile.rs", ".filter_map(OfflineClaim::from_contract).collect();", ".filter_map(|c| OfflineClaim::from_contract(c).map(|o| OfflineClaim { request: RequestId { client: o.request.client, seq: now_ms }, ..o })).collect();", "a_claim_sent_again_after_a_restart_is_the_same_claim", ["--lib"]),
    ("src/peer/reconcile.rs", "lease_ms: c.lease_ms, acted: c.acted })", "lease_ms: c.lease_ms, acted: false })", "a_contract_claim_converts", ["--lib"]),
    # The hand-off with student 3's offline client (peer/offline.rs, peer/reconcile.rs, D139).
    ("src/peer/offline.rs", "Some(Logged { action: SpecAction::Claim(c), settled: None, handed: false, .. }) if !c.acted", "Some(Logged { action: SpecAction::Claim(c), settled: None, .. }) if !c.acted", "a_claim_is_acted_on_only_before_it_is_handed_over", ["--lib"]),
    ("src/peer/offline.rs", "        self.log.mark_handed(&seqs)?;", "        let _ = &seqs;", "a_claim_is_acted_on_only_before_it_is_handed_over", ["--lib"]),
    ("src/peer/offline.rs", "            recs.push(Record::Handed { seqs: handed });", "            let _ = handed;", "a_claim_is_acted_on_only_before_it_is_handed_over", ["--lib"]),
    ("src/peer/reconcile.rs", "Effect::Undo(i) => (i, ClaimOutcome::Reconciling),", "Effect::Undo(i) => (i, ClaimOutcome::Refused),", "an_offline_peer_claims_restarts_reconnects_and_reconciles", ["--test", "claims"]),
    ("src/peer/reconcile.rs", "TaskOutcome::Contested if c.acted => {", "TaskOutcome::Contested if false => {", "an_offline_peer_claims_restarts_reconnects_and_reconciles", ["--test", "claims"]),
    # A loser that restarted before undoing withdraws from its offline log (peer/reconcile.rs, D139).
    ("src/peer/reconcile.rs", "        if !claim.acted {\n            return None;\n        }\n        let (item, request) = (claim.item, claim.request);", "        if true {\n            return None;\n        }\n        let (item, request) = (claim.item, claim.request);", "a_loser_that_restarts_before_undoing", ["--test", "claims"]),
    # A task claimed before its plan is recorded (sm.rs, node.rs, D139; found by the demonstration).
    ("src/sm.rs", "            self.task_settled.insert((task, party));\n            return Outcome::Rejected;", "            return Outcome::Rejected;", "a_claim_before_its_plan_is_never_granted_by_a_later_copy", ["--lib"]),
    ("src/node.rs", "if !self.task_exists(task) && self.waiters.get(&id).is_some_and(|w| now.saturating_sub(w.since) < TASK_WAIT_MS) =>", "if false && self.waiters.get(&id).is_some_and(|w| now.saturating_sub(w.since) < TASK_WAIT_MS) =>", "a_task_claimed_before_its_plan_is_recorded", ["--test", "claims"]),
    ("src/sm.rs", "self.task_settled.retain(|(t, _)| !gone(t) || requests.contains_key(&t.incident) || incidents.contains_key(&t.incident));", "self.task_settled.retain(|(t, _)| !gone(t)); let _ = (requests, incidents);", "a_claim_refused_before_its_plan_is_remembered_across_a_gc", ["--lib"]),
    ("src/peer/reconcile.rs", "                let m = release_of(self.core.claimer(), &c);\n", "                let m = release_of(self.core.claimer(), &c);\n                if m.item() == c.item {\n                    return true;\n                }\n", "a_claim_granted_offline_is_given_back", ["--test", "claims"]),
    # Cross-test of student 5's subscriptions under client-link faults (tests/cross_subscriptions.rs, D139).
    ("src/client.rs", "            held.push(self.sid);\n            return;", "            let _ = self.sid;\n            return;", "subscriptions_under_flapping_client_links", ["--test", "cross_subscriptions"]),
    ("src/client.rs", "            for (sid, filter) in subs {", "            for (sid, filter) in subs.into_iter().take(0) {", "a_long_cut_on_both_sides", ["--test", "cross_subscriptions"]),
    # Cross-test of student 6's presumed abort and incident view (student 5's slot, written by student 4;
    # tests/cross_abort_and_view.rs, D139).
    ("src/peer/state.rs", "Some(c) if change.changed_at > c.changed_at => self.confirmed = Some(change.clone()),", "Some(c) if change.changed_at != c.changed_at => self.confirmed = Some(change.clone()),", "the_incident_view_from_every_servers_changes_since", ["--test", "cross_abort_and_view"]),
    # The log's record of contests and tasks (sm.rs, D133, D134).
    ("src/sm.rs", "            None => {\n                self.reconciled.insert(item, id);\n                Outcome::Ok\n            }", "            None => Outcome::Ok,", "contest_reports_in_any_order", ["--lib"]),
    ("src/sm.rs", "|| matches!(item, Contested::Task(t) if t.incident == request)", "|| false", "task_claims_and_their_contests", ["--lib"]),
    ("src/sm.rs", "let next = ContestId { epoch: 0, n: self.reconciled.get(&item).map_or(1, |c| c.n + 1) };", "let next = ContestId { epoch: 0, n: self.applied };", "applying_any_command_twice_changes_nothing_more", ["--lib"]),
    ("src/sm.rs", "        if self.task_settled.contains(&(task, party)) {\n            return Outcome::Stale;\n        }", "", "task_claims_and_their_contests", ["--lib"]),
    # The owner's reports and the servers (directory/net.rs, node.rs, D132).
    ("src/directory/net.rs", "                        h.table.reported(n);", "", "a_conflicting_claim_is_reconciling_on_every_server_until_the_loser_withdraws", ["--test", "claims"]),
    ("src/node.rs", "                self.reply(*by, OpResult::Recorded);", "", "a_conflicting_claim_is_reconciling_on_every_server_until_the_loser_withdraws", ["--test", "claims"]),
    # A replacement for the loser of a contest (peer/replace.rs, D176).
    ("src/peer/replace.rs", "    out.sort_by_key(|c| (c.cost, c.item.owner, c.item.item));", "    out.sort_by_key(|c| (c.item.owner, c.item.item));", "nearest_first_on_the_campus_map", ["--lib"]),
    ("src/peer/replace.rs", "filter(move |it| it.available && it.kind == kind && it.quantity > 0)", "filter(move |it| it.kind == kind && it.quantity > 0)", "only_free_items_of_the_kind", ["--lib"]),
    ("src/peer/replace.rs", "self.next_ms = self.next_ms.saturating_mul(2).min(self.max_ms);", "self.next_ms = self.next_ms.min(self.max_ms);", "waits_double_up_to_the_limit", ["--lib"]),
    ("src/peer/replace.rs", "        if !still_needed() {", "        if searches > 0 && !still_needed() {", "the_loser_of_a_contest_gets_the_nearest_free_pump", ["--test", "claims"]),
]
MUT += P2_CLAIMS
# Student 1's work in Phase 2 (design log D100-D109): `python tools/mutation_check.py --group p2-peer`
P2_PEER = [
    # The peer contract (peer/msg.rs, net.rs, D100): a receiver's checks of an envelope; a server skips peer traffic.
    ("src/peer/msg.rs", "if self.id.incarnation == 0 || self.id.seq == 0 {", "if self.id.seq == 0 {", "check_refuses_a_zero_incarnation", ["--lib"]),
    ("src/peer/msg.rs", "if self.id.incarnation == 0 || self.id.seq == 0 {", "if self.id.incarnation == 0 {", "check_refuses_a_zero_seq", ["--lib"]),
    ("src/peer/msg.rs", "if self.from == self.to {", "if false {", "check_refuses_a_send_to_itself", ["--lib"]),
    ("src/peer/msg.rs", "if self.hops > MAX_HOPS {", "if false {", "check_refuses_too_many_hops", ["--lib"]),
    ("src/peer/msg.rs", "if self.hops > MAX_HOPS {", "if self.hops >= MAX_HOPS {", "check_accepts_a_good_envelope", ["--lib"]),
    ("src/net.rs", "                stats.add_p2p_in(bytes.len() + 4);\n                continue;", "                stats.add_p2p_in(bytes.len() + 4);\n                break;", "a_server_ignores_peer_traffic", ["--lib"]),
    # The receipt protocol and SimLinks (peer/link.rs, peer/sim.rs, D101)
    ("src/peer/link.rs", "self.seen.get(key).map_or(false, |&forget_at| now_ms < forget_at)", "false", "a_second_copy_is_acked_but_not_received_again", ["--lib"]),
    ("src/peer/link.rs", "self.seen.get(key).map_or(false, |&forget_at| now_ms < forget_at)", "false", "delivery_invariant_holds_under_random_faults", ["--test", "peer_sim"]),
    ("src/peer/link.rs", "let forget_at = now_ms + self.timers.remember_ms;", "let forget_at = now_ms + self.timers.give_up_ms;", "a_second_copy_is_acked_but_not_received_again", ["--lib"]),
    ("src/peer/link.rs", "if env.check().is_err() {", "if false {", "a_bad_envelope_gets_no_ack_and_no_event", ["--lib"]),
    ("src/peer/link.rs", "if !self.served.contains(&env.to) {", "if false {", "a_deliver_for_a_peer_not_served_gets_no_ack", ["--lib"]),
    ("src/peer/link.rs", "let deadline = now_ms + self.timers.give_up_ms;", "let deadline = now_ms + self.timers.give_up_ms + self.timers.first_resend_ms;", "a_send_is_transmitted_at_once_then_resent_until_it_gives_up", ["--lib"]),
    ("src/peer/link.rs", "p.gap = (p.gap * 2).min(self.timers.max_resend_ms);", "p.gap = p.gap.min(self.timers.max_resend_ms);", "a_send_is_transmitted_at_once_then_resent_until_it_gives_up", ["--lib"]),
    ("src/peer/link.rs", "let key = (to, from, id);", "let key = (from, to, id);", "an_ack_ends_a_send_and_a_late_ack_is_a_stray", ["--lib"]),
    ("src/peer/link.rs", "if !self.served.contains(&out.env.from) {", "if false {", "a_send_from_a_peer_not_served_gives_up_at_once", ["--lib"]),
    ("src/peer/link.rs", "if deliver_len(&out.env) > MAX_P2P_FRAME {", "if false {", "an_envelope_over_the_frame_limit_gives_up_at_once", ["--lib"]),
    ("src/peer/link.rs", "p.ends += 1;", "p.ends += 0;", "a_second_send_of_a_pending_key_ends_twice_together", ["--lib"]),
    ("src/peer/sim.rs", "if self.blocked.contains(&(f.from, f.to)) {", "if false {", "lost_acks_give_one_received_and_gave_up", ["--test", "peer_sim"]),
    ("src/peer/sim.rs", "P2pFrame::Deliver(_) => self.at.get(&f.to) == f.addr.as_ref(),", "P2pFrame::Deliver(_) => self.at.contains_key(&f.to),", "a_send_to_an_old_address_gives_up", ["--test", "peer_sim"]),
    ("src/peer/sim.rs", "(Some(w), Some(t)) => w <= t,", "(Some(w), Some(t)) => w < t,", "an_ack_that_arrives_at_the_deadline_counts", ["--test", "peer_sim"]),
    ("src/peer/sim.rs", "f.delay_ms.1 <= t.remember_ms - t.give_up_ms,", "true,", "a_delay_longer_than_the_memory_is_refused", ["--test", "peer_sim"]),
    # Rule 5 (forget a stopped process), and memory forgotten on a healthy link (D101, review fixes).
    ("src/peer/link.rs", "let sends: Vec<Key> = self.pending.keys().filter(|k| k.0 == peer).copied().collect();", "let sends: Vec<Key> = Vec::new();", "forgetting_a_peer_ends_its_sends_silently_and_clears_its_memory", ["--lib"]),
    ("src/peer/link.rs", "let memory: Vec<(Key, u64)> = self.seen.iter().filter(|(k, _)| k.0 == peer).map(|(k, &at)| (*k, at)).collect();", "let memory: Vec<(Key, u64)> = Vec::new();", "forgetting_a_peer_ends_its_sends_silently_and_clears_its_memory", ["--lib"]),
    ("src/peer/link.rs", "        self.prune(now_ms);\n        if !self.served.contains(&env.to) {", "        if !self.served.contains(&env.to) {", "memory_is_forgotten_as_new_copies_arrive", ["--lib"]),
    ("src/peer/sim.rs", "self.wire.retain(|_, f| f.to != peer);", "", "a_restarted_receiver_receives_a_resend_again", ["--test", "peer_sim"]),
    ("src/peer/sim.rs", "        self.core.forget(peer);\n        self.drop_events_of(peer);", "        self.core.forget(peer);", "a_restart_or_leave_drops_an_ending_not_yet_polled", ["--test", "peer_sim"]),
    # The TCP link (peer/net.rs, D102): what a stranger can make it read, where Acks go, and the wire budget.
    ("src/peer/net.rs", "if len > MAX_P2P_FRAME {", "if false {", "an_oversized_frame_closes_the_connection_without_reading_it", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if item.reply.try_send(q).is_err() {", "if true {", "an_envelope_crosses_real_sockets_and_is_acknowledged", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if q.at.elapsed() > queue_age {", "if false {", "a_frame_that_waited_too_long_in_its_queue_is_dropped", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if stall_deadline(&unacked, stall).is_some_and(|d| Instant::now() >= d) {", "if false {", "a_stalled_connection_is_aborted_and_its_frames_never_arrive_late", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "let _ = stream.set_zero_linger();", "", "a_stalled_connection_is_aborted_and_its_frames_never_arrive_late", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "w.into_inner().forget();", "drop(w);", "a_stalled_connection_is_aborted_and_its_frames_never_arrive_late", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if item.at.elapsed() > inbox_age {", "if false {", "a_slow_poll_drops_stale_arrivals", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if last.elapsed() >= idle {", "if false {", "an_idle_connection_closes_and_the_next_send_reopens_it", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "_ = tokio::time::sleep(Duration::from_millis(backoff)) => {}", "_ = tokio::time::sleep(Duration::ZERO) => {}", "a_send_to_an_address_nobody_listens_on_gives_up_and_backs_off", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if budget > t.remember_ms - t.give_up_ms {", "if false {", "refused_settings", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if let Some(frame) = first {", "if let Some(frame) = first.filter(|_| false) {", "a_handed_over_connection_works_like_an_accepted_one", ["--test", "peer_tcp"]),
    # Review fixes (D102): an Ack clears its entries from the unacked list, and a reader never waits
    # for room in the inbox (the version found in review, which let a copy be Received twice).
    ("src/peer/net.rs", "list.drain(..=pos);", "let _ = pos;", "a_healthy_connection_is_never_taken_for_stalled", ["--test", "peer_tcp"]),
    # PeerHost and the shared door (D103): the first frame decides, offline on the link, and a lifecycle
    # call changes both the row and the link.
    ("src/directory/net.rs", "Ok(Frame::P2p(frame)) if std::mem::take(&mut first) && p2p.is_some() => {", "Ok(Frame::P2p(frame)) if std::mem::take(&mut first) && false => {", "one_address_takes_claims_and_p2p", ["--test", "peer_host"]),
    ("src/directory/net.rs", "if bytes.len() <= MAX_P2P_FRAME {", "if true {", "an_oversized_first_p2p_frame_is_refused", ["--test", "peer_host"]),
    ("src/peer/net.rs", "if self.offline.contains(&to) {", "if false {", "the_link_offline_matches_simlinks", ["--test", "peer_tcp"]),
    ("src/peer/net.rs", "if self.offline.contains(&o.env.from) {", "if false {", "the_link_offline_matches_simlinks", ["--test", "peer_tcp"]),
    ("src/peer/host.rs", "            self.links.restart(id);", "            self.links.add_peer(id);", "adding_a_hosted_peer_again_is_a_restart", ["--test", "peer_host"]),
    ("src/peer/host.rs", "        self.links.set_online(id, true);\n        id", "        id", "a_peer_restarted_while_offline_is_back_online", ["--test", "peer_host"]),
    ("src/peer/host.rs", "self.host().stop(id);\n            self.links.remove_peer(id);", "self.host().stop(id);", "a_peer_that_leaves_or_stops_is_no_longer_served", ["--test", "peer_host"]),
    ("src/peer/host.rs", "self.host().leave(id);\n            self.links.remove_peer(id);", "self.host().leave(id);", "a_peer_that_leaves_or_stops_is_no_longer_served", ["--test", "peer_host"]),
    # The row's half of the lifecycle (review of D103): disconnect, reconnect, stop, and a stopped peer
    # not brought back by set_online.
    ("src/peer/host.rs", "            self.host().disconnect(id);\n", "", "the_row_follows_the_lifecycle_too", ["--test", "peer_host"]),
    ("src/peer/host.rs", "            self.host().reconnect(id);\n", "", "the_row_follows_the_lifecycle_too", ["--test", "peer_host"]),
    ("src/peer/host.rs", "            self.host().stop(id);\n", "", "the_row_follows_the_lifecycle_too", ["--test", "peer_host"]),
    ("src/peer/host.rs", "if !self.hosted.contains(&id) || self.offline.contains(&id) != online {", "if self.offline.contains(&id) != online {", "the_row_follows_the_lifecycle_too", ["--test", "peer_host"]),
    # Server counters (D104): every frame read and written at the socket, and every P2P frame read.
    ("src/net.rs", "        stats.add_in(bytes.len() + 4);\n        let Ok(frame)", "        let Ok(frame)", "a_server_counts_every_frame_it_reads", ["--lib"]),
    ("src/net.rs", "                stats.add_p2p_in(bytes.len() + 4);\n", "", "a_server_counts_every_frame_it_reads", ["--lib"]),
    ("src/net.rs", "        stats.add_out(bytes.len() + 4);\n        let ok = write_frame(&mut w, &bytes)", "        let ok = write_frame(&mut w, &bytes)", "a_server_counts_its_replies", ["--lib"]),
    ("src/net.rs", "    stats.add_out(bytes.len() + 4);\n    bytes", "    bytes", "a_server_counts_frames_to_other_servers", ["--lib"]),
    ("src/directory/net.rs", "    stats.add_out(bytes.len() + 4);\n    write_frame(w, &bytes)", "    write_frame(w, &bytes)", "a_server_counts_claims_and_their_answers", ["--lib"]),
    ("src/directory/net.rs", "                    counts.add_in(bytes.len() + 4);\n", "", "a_server_counts_claims_and_their_answers", ["--lib"]),
    # The bench's settings, pacing and verdict (peer/bench.rs, D104)
    ("src/peer/bench.rs", "r.p2p_at_servers_total == 0 && grew", "true && grew", "the_verdict", ["--lib"]),
    ("src/peer/bench.rs", "grew as f64 <= MARGIN * r.direct.p2p_bytes as f64", "true", "the_verdict", ["--lib"]),
    ("src/peer/bench.rs", "Some((p, at)) if p == ping => {", "Some((_p, at)) if true => {", "a_late_answer_to_a_lost_ping_is_ignored", ["--lib"]),
    ("src/peer/bench.rs", "if self.zone_base as u32 + 2 * self.pairs as u32 > ZONES as u32 {", "if false {", "refused_settings", ["--lib"]),
    # The bench run (D104): a server that does not answer stops it; the echoer's answer names the version.
    ("src/peer/bench.rs", "None => return Err(io::Error::new(io::ErrorKind::Other, format!(\"server {a} did not answer a status read\"))),", "None => continue,", "a_server_that_does_not_answer_stops_the_bench", ["--test", "peer_bench"]),
    ("src/peer/bench.rs", "|r| r.caps = Caps(version)", "|r| r.caps = Caps::NONE", "one_bench_run_on_three_real_nodes", ["--test", "peer_bench"]),
    # Review of D104: no verdict without a direct exchange; a restarted server is an error; pingers follow
    # the echoers' newest rows past stale ones.
    ("src/peer/bench.rs", "r.direct.answered > 0 && ", "", "the_verdict", ["--lib"]),
    ("src/peer/bench.rs", "if a.id != b.id || f(a) < f(b) {", "if a.id != b.id {", "a_server_that_restarted_is_an_error_not_a_smaller_sum", ["--lib"]),
    ("src/peer/bench.rs", "                p.echoer_row = Some(row.clone());\n", "", "stale_rows_of_the_echoers_do_not_stop_the_bench", ["--test", "peer_bench"]),
    # The bench's two-PC modes refuse an address the other PC cannot reach, and --json carries the
    # settings and the verdict (D104, the deferred review minors).
    ("src/peer/bench.rs", "ip.is_loopback() || ip.is_unspecified()", "ip.is_loopback()", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "ip.is_loopback() || ip.is_unspecified()", "ip.is_unspecified()", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "if host.eq_ignore_ascii_case(\"localhost\") || ", "if ", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", ".trim_start_matches('[').trim_end_matches(']')", "", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "Ok(0) if self.advertise.is_some() =>", "Ok(0) if false =>", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "Ok(0) if self.advertise.is_some() =>", "Ok(0) if true =>", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "let addr = self.advertise.as_deref().unwrap_or(&self.listen);", "let addr = self.listen.as_str();", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--lib"]),
    ("src/peer/bench.rs", "v[\"verdict\"] = verdict(r).into();", "v[\"verdict\"] = true.into();", "the_json_has_the_settings_and_the_verdict", ["--lib"]),
    ("src/peer/bench.rs", "\"remote_echo\": remote_echo,", "\"remote_echo\": false,", "the_json_has_the_settings_and_the_verdict", ["--lib"]),
    ("src/bin/rm-p2pbench.rs", "if args.flag(\"echo\") || remote {", "if remote {", "the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach", ["--test", "peer_bench"]),
    ("src/bin/rm-p2pbench.rs", "if args.flag(\"echo\") && remote {", "if false {", "the_tool_refuses_both_ends_at_once", ["--test", "peer_bench"]),
    ("src/bin/rm-p2pbench.rs", "&to_json(&cfg, &servers, remote, &report)", "&report", "the_tool_runs_against_three_real_nodes", ["--test", "peer_bench"]),
    # The lab checker (peer/check.rs, D105): each of its four rules, what excuses a send, and the run's
    # own bookkeeping.
    ("src/peer/check.rs", "if !p.allow_duplicates {", "if false {", "a_copy_received_twice_by_one_incarnation_breaks_rule_1", ["--lib"]),
    ("src/peer/check.rs", "if ends.len() != 1 {", "if ends.len() > 1 {", "a_send_of_a_clean_process_ends_exactly_once", ["--lib"]),
    ("src/peer/check.rs", "} else if ends.len() > 1 {", "} else if false {", "a_killed_process_may_leave_sends_without_an_ending", ["--lib"]),
    ("src/peer/check.rs", "if inc.clean() && receiver_up && !excused(from_host, a, b) && !excused(to_host, a, b) {", "if inc.clean() && receiver_up && !excused(to_host, a, b) {", "a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not", ["--lib"]),
    ("src/peer/check.rs", "if inc.clean() && receiver_up && !excused(from_host, a, b) && !excused(to_host, a, b) {", "if inc.clean() && receiver_up && false {", "a_give_up_while_both_ends_were_reachable_breaks_rule_3", ["--lib"]),
    ("src/peer/check.rs", "up <= s.t_ms && down >= s.t_ms + p.give_up_ms + p.margin_ms", "up <= s.t_ms", "a_send_to_an_incarnation_that_was_not_running_is_not_required", ["--lib"]),
    ("src/peer/check.rs", "matches!(self.kind.as_str(), \"cut\" | \"app_cut\" | \"stop\" | \"kill\" | \"stall\")", "matches!(self.kind.as_str(), \"cut\" | \"app_cut\" | \"stop\" | \"kill\" | \"stall\" | \"loss\")", "a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not", ["--lib"]),
    ("src/peer/check.rs", "matches!(self.kind.as_str(), \"cut\" | \"app_cut\" | \"stop\" | \"kill\" | \"stall\")", "matches!(self.kind.as_str(), \"cut\" | \"app_cut\" | \"stop\" | \"kill\")", "a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not", ["--lib"]),
    ("src/peer/check.rs", "(self.host == host || self.host == 0) && self.start_ms < to_ms && from_ms < self.end_ms", "self.start_ms < to_ms && from_ms < self.end_ms", "a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not", ["--lib"]),
    ("src/peer/check.rs", "for (s, e) in &inc.meta.app_cuts {", "for (s, e) in inc.meta.app_cuts.iter().take(0) {", "a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not", ["--lib"]),
    ("src/peer/check.rs", "&& receiver.is_some_and(|i| i.clean()) {", "&& false {", "an_acknowledged_send_missing_from_a_clean_receivers_log_breaks_rule_4", ["--lib"]),
    ("src/peer/check.rs", "if inc.clean() && m.found_ms.is_none() {", "if false {", "a_clean_process_that_never_found_its_partners_fails", ["--lib"]),
    ("src/peer/check.rs", "r.pass = r.violation_counts.is_empty() && r.required > 0;", "r.pass = r.violation_counts.is_empty();", "a_run_where_every_send_was_excused_does_not_pass", ["--lib"]),
    ("src/peer/check.rs", "let inc = host.host().row(id).map_or(incarnation, |r| r.incarnation);", "let inc = incarnation;", "three_hosts_with_no_fault_deliver_everything_once", ["--test", "peer_check"]),
    ("src/peer/net.rs", "list.drain(..=pos);\n            }\n        }\n        if !to_inbox(Inbound { frame, reply: reply.clone(), at: Instant::now() }, &ctx) {\n            return;\n        }", "list.drain(..=pos);\n            }\n        }\n        if ctx.inbox.send(Inbound { frame, reply: reply.clone(), at: Instant::now() }).await.is_err() {\n            return;\n        }\n        ctx.wake.notify_one();", "a_copy_held_back_by_a_full_inbox_is_not_received_twice", ["--test", "peer_tcp"]),
]
MUT += P2_PEER
# Student 3's work in Phase 2 (design log D120-D126): `python tools/mutation_check.py --group p2-offline`
P2_OFFLINE = [
    # Held updates (peer/pending.rs, D121).
    ("src/peer/pending.rs", "            if update.version() < have {", "            if false {", "a_newer_version_replaces_the_held_one", ["--lib"]),
    ("src/peer/pending.rs", "        if update.expires_ms() <= now_ms {\n            self.stats.refused_obsolete += 1;", "        if false {\n            self.stats.refused_obsolete += 1;", "an_update_whose_ttl_ended", ["--lib"]),
    ("src/peer/pending.rs", "        self.expire(now_ms);\n        match self.peers.get(&peer) {", "        match self.peers.get(&peer) {", "an_update_whose_ttl_ended", ["--lib"]),
    ("src/peer/pending.rs", "min_by_key(|it| (it.update.priority(), it.seq))", "max_by_key(|it| (it.update.priority(), it.seq))", "the_per_peer_limits_evict", ["--lib"]),
    ("src/peer/pending.rs", "        if epoch != self.epoch {\n            return 0;\n        }", "", "an_ack_for_another_epoch", ["--lib"]),
    ("src/peer/pending.rs", "p.by_seq.range(..=upto)", "p.by_seq.range(..)", "collect_keeps_and_ack_removes", ["--lib"]),
    ("src/peer/pending.rs", "held.saturating_add(self.cfg.max_age_ms) > now_ms", "held.saturating_add(self.cfg.max_age_ms * 10) > now_ms", "updates_held_too_long", ["--lib"]),
    # The log on disk (peer/offline.rs, D122).
    ("src/peer/offline.rs", "            return Err(e);\n        }\n        for r in recs {\n            self.apply(r);\n        }", "            for r in recs {\n                self.apply(r);\n            }\n            return Err(e);\n        }\n        for r in recs {\n            self.apply(r);\n        }", "nothing_is_shown_when_a_write_fails", ["--lib"]),
    ("src/peer/offline.rs", "        if let Some(e) = &self.failed {\n            return Err(io::Error::other(e.clone()));\n        }\n        let mut buf", "        let mut buf", "nothing_is_shown_when_a_write_fails", ["--lib"]),
    ("src/peer/offline.rs", "            log.store.truncate((MAGIC.len() + valid) as u64)?;", "", "a_torn_tail_at_any_byte", ["--lib"]),
    ("src/peer/offline.rs", "if self.updates.get(&k).is_some_and(|have| u.version <= have.version) {", "if self.updates.get(&k).is_some_and(|have| u.version < have.version) {", "a_newer_version_wins", ["--lib"]),
    ("src/peer/offline.rs", "if self.updates.get(&k).is_some_and(|have| u.version <= have.version) {", "if self.updates.get(&k).is_some_and(|have| u.version < have.version) {", "after_reconnecting_under_loss", ["--lib"]),
    ("src/peer/offline.rs", "            if u.expires_ms() <= now_ms {\n                continue;\n            }", "", "a_newer_version_wins", ["--lib"]),
    ("src/peer/offline.rs", "Record::Base { next_seq: self.next_seq,", "Record::Base { next_seq: 1,", "compaction_keeps_what_is_shown", ["--lib"]),
    # Reconnection (peer/offline.rs, D124).
    ("src/peer/offline.rs", "let new = self.log.receive(updates, Some(upto.max(since)), now_ms)?;", "let new = self.log.receive(updates, None, now_ms)?;", "the_reconnection_runs_its_five_steps_in_order", ["--lib"]),
    ("src/peer/offline.rs", "|| since != self.log.upto() {", "{", "only_the_answer_to_the_read_from_the_saved_upto", ["--lib"]),
    ("src/peer/offline.rs", "                        *h = HolderState::GaveUp;", "", "a_holder_that_never_answers", ["--lib"]),
    ("src/peer/offline.rs", "            if ends <= now_ms {\n                obsolete.push", "            if false {\n                obsolete.push", "speculative_actions_whose_incident_expired", ["--lib"]),
    ("src/peer/offline.rs", "Some(Out::Submit { seq, id: *id, spec: spec.clone() })", "Some(Out::Submit { seq, id: RequestId { client: id.client, seq: id.seq + seq }, spec: spec.clone() })", "a_crash_during_reconnection", ["--lib"]),
    ("src/peer/offline.rs", "        if fresh {\n            self.log.settle(&[(seq, how)])?;\n        }", "", "reports_and_acks_not_settled_in_time", ["--lib"]),
    # The driver on three real nodes (D125).
    ("src/peer/offline.rs", "                Out::Show(update) => {\n                    sink.apply(&update);\n                }", "                Out::Show(_) => {}", "an_offline_peer_comes_back", ["--test", "offline"]),
    ("src/peer/offline.rs", "let _ = hold_call::<PeerUpdate>(&addr, &HoldMsg::Ack { me, epoch, upto }, ms).await;", "let _ = (&addr, ms, epoch, upto);", "an_offline_peer_comes_back", ["--test", "offline"]),
]
MUT += P2_OFFLINE
# Student 6's work in Phase 2 (design log D150-D159): `python tools/mutation_check.py --group p2-integration`
P2_INTEGRATION = [
    # Presumed abort in the state machine (sm.rs, D150): the first of Taken and Aborted wins; an abort names
    # one plan; a request left waiting is not open, and Gc collects it; an old snapshot restores.
    ("src/sm.rs", "        if self.is_aborted(request, attempt, worker) {\n            // Its worker gave it up first", "        if false && self.is_aborted(request, attempt, worker) {\n            // Its worker gave it up first", "of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins", ["--lib"]),
    ("src/sm.rs", "        if self.requests.get(&request).is_some_and(|r| r.done.is_some()) {\n            return Outcome::Stale;\n        }\n        let a = self.aborted", "        if false {\n            return Outcome::Stale;\n        }\n        let a = self.aborted", "of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins", ["--lib"]),
    ("src/sm.rs", "r.done.is_none() && !self.is_aborted(request, r.attempt, r.worker));", "r.done.is_none());", "of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins", ["--lib"]),
    ("src/sm.rs", "self.aborted.get(&request).is_some_and(|a| a.plans.contains(&(attempt, worker)))", "self.aborted.get(&request).is_some_and(|a| a.plans.iter().any(|p| p.0 == attempt))", "an_abort_refuses_only_the_plan_it_names", ["--lib"]),
    ("src/sm.rs", "None => open.contains(id) || aborted.get(id).map_or(true, |a| a.at_ms >= before_ms),", "None => true || open.contains(id) || aborted.contains_key(id),", "gc_collects_one_left_waiting", ["--lib"]),
    ("src/sm.rs", "Err(_) => bincode::deserialize::<StateMachineV1>(data).expect(\"snapshot deserializes\").into(),", "Err(e) => panic!(\"{e}\"),", "a_snapshot_from_before_presumed_abort_restores", ["--lib"]),
    # Presumed abort in the node (node/direct.rs, D150, D157).
    ("src/node/direct.rs", "            self.submit(CmdKind::Aborted { request, attempt, worker: me });\n", "            self.submit(CmdKind::Aborted { request, attempt, worker: me });\n            self.d_release_aborted(request, now);\n", "a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it", ["--lib"]),
    ("src/node/direct.rs", "            self.submit(CmdKind::Aborted { request, attempt, worker: me });\n", "            self.submit(CmdKind::Aborted { request, attempt, worker: me });\n            self.d_release_aborted(request, now);\n", "a_take_that_races_the_abort_is_decided_by_the_log", ["--lib"]),
    ("src/node/direct.rs", "j.sent.is_some() && !j.aborting && now.saturating_sub(j.sent_at) >= timeout).map(|(id, _)| *id).collect();", "j.sent.is_some() && !j.aborting && now.saturating_sub(j.sent_at) >= timeout * 100).map(|(id, _)| *id).collect();", "a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it", ["--lib"]),
    ("src/node/direct.rs", "        if self.d_is_aborted(request, attempt, worker) {\n            self.counters.takes_refused += 1;", "        if false && self.d_is_aborted(request, attempt, worker) {\n            self.counters.takes_refused += 1;", "a_take_after_the_abort_is_refused_and_confirms_nothing", ["--lib"]),
    ("src/node/direct.rs", "let Some(job) = self.my_jobs.get_mut(&request).filter(|j| j.attempt == attempt && j.aborting) else { return false };", "let Some(job) = self.my_jobs.get_mut(&request).filter(|j| j.attempt == attempt && false) else { return false };", "a_take_that_races_the_abort_is_decided_by_the_log", ["--lib"]),
    ("src/node/direct.rs", "if self.d_is_aborted(request, attempt, worker) || self.d_aborting_take(request, worker, attempt, &plan) {", "if self.d_aborting_take(request, worker, attempt, &plan) {", "a_take_after_the_abort_is_refused_and_confirms_nothing", ["--lib"]),
    ("src/node/direct.rs", "        if self.confirmed.get(&request).is_some_and(|c| (c.worker, c.attempt) == (worker, attempt)) {", "        if false {", "an_early_confirmation_is_undone_when_the_abort_is_applied", ["--lib"]),
    ("src/node/direct.rs", "                if r.winner.is_some_and(|w| self.d_is_aborted(*id, *a, w)) {", "                if false {", "a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt", ["--lib"]),
    ("src/node/direct.rs", "(r.decided_at.is_some() && r.winner == Some(x) && !self.d_is_aborted(*id, *a, x))", "(r.decided_at.is_some() && r.winner == Some(x))", "a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt", ["--lib"]),
    ("src/node/direct.rs", "if let Some((a, _, _)) = newest.filter(|_| newest_dead) {", "if let Some((a, _, _)) = newest.filter(|_| false) {", "a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt", ["--lib"]),
    ("src/node/direct.rs", "self.my_jobs.get(&id).filter(|j| !j.aborting).and_then(", "self.my_jobs.get(&id).and_then(", "the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it", ["--lib"]),
    ("src/node/direct.rs", "        if self.d_highest_aborted(request).is_some_and(|a| attempt <= a) {", "        if false {", "the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it", ["--lib"]),
    ("src/node/direct.rs", "                if self.answers_waiting.contains(&request) {", "                if false {", "a_take_waiting_in_the_queue_defers_the_abort", ["--lib"]),
    # The end-to-end check of the release (tests/direct.rs).
    ("src/node/direct.rs", "        self.d_stop(request, \"presumed_abort\");", "        self.my_jobs.remove(&request);", "a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease", ["--test", "direct"]),
    # The client (client.rs, D150).
    ("src/client.rs", "        t.refused = true;\n", "", "a_refused_take_is_reported_once_and_ends_the_resends", ["--lib"]),
    ("src/client.rs", "(waiting.as_ref().filter(|w| w.take), &result)", "(waiting.as_ref(), &result)", "a_request_without_take_sends_no_take", ["--lib"]),
    # The incident view (peer/state.rs, D151).
    ("src/peer/state.rs", "Some(c) if change.changed_at > c.changed_at => self.confirmed = Some(change.clone()),", "Some(c) if change.changed_at != c.changed_at => self.confirmed = Some(change.clone()),", "the_view_is_the_same_whatever_the_order_and_source", ["--lib"]),
    ("src/peer/state.rs", "self.plans.iter().rev().find(|(k, _)| !self.refused.contains(k)).map(|(_, o)| o)", "self.plans.iter().rev().next().map(|(_, o)| o)", "a_refused_plan_is_never_shown_even_when_a_peer_repeats_it", ["--lib"]),
    ("src/peer/state.rs", "let speculative = self.confirmed.is_none() || spec.is_some();", "let speculative = self.confirmed.is_none();", "a_speculative_plan_shows_over_a_planless_version_until_a_plan_is_confirmed", ["--lib"]),
    ("src/peer/state.rs", "                entry.take_orphan(o);", "                let _ = o;", "acknowledgements_are_kept_per_peer_also_before_the_incident", ["--lib"]),
    ("src/peer/state.rs", "            Some(v) if *v >= ack.version => false,", "            Some(_) => false,", "the_view_is_the_same_whatever_the_order_and_source", ["--lib"]),
    ("src/peer/state.rs", "        if expires(&change.incident) <= now_ms {\n            return Applied::Expired;\n        }", "", "expired_incidents_are_dropped_and_not_taken_back", ["--lib"]),
    ("src/peer/state.rs", "                    if key(&change.incident) > key(r) {", "                    if true {", "speculative_reports_that_disagree_still_converge", ["--lib"]),
    # The workload's stand-ins (peer/workload.rs, D152).
    ("src/peer/workload.rs", "            b => summary_of(b).map_or(0, |c| (c.changed_at << 1) | c.outcome.is_some() as u64),", "            b => summary_of(b).map_or(0, |_| 0),", "the_store_keeps_the_newest_held_envelope_in_either_order", ["--lib"]),
    ("src/peer/workload.rs", "            if !h.failed {", "            if true {", "a_hand_over_that_fails_keeps_its_updates_held", ["--lib"]),
    ("src/peer/workload.rs", "        if back {\n            self.resend_held(Some(id));", "        if false {\n            self.resend_held(Some(id));", "an_offline_listener_gets_the_held_summary_when_it_returns", ["--lib"]),
    ("src/peer/workload.rs", "                    if let Some(h) = hold {\n                        self.hold(h);", "                    if let Some(h) = hold {\n                        let _ = h;", "every_zone_converges_under_loss_and_offline_periods", ["--lib"]),
    # Integration (D159): a stopped peer's unfinished sends are kept; held updates reach the view as held.
    ("src/peer/workload.rs", "                self.held_out.remove(&(env.to, env.id));\n                self.hold(as_held(env));", "                self.held_out.remove(&(env.to, env.id));\n                let _ = env;", "a_peer_that_stops_keeps_its_unfinished_sends_for_later", ["--lib"]),
    ("src/peer/state.rs", "let source = if update.from == 0 { Source::Cloud } else { Source::Held };", "let source = Source::Cloud;", "an_offline_clients_returning_updates_go_into_the_view", ["--lib"]),
    # A returning server is no candidate until its directory copy has settled (D160).
    ("src/node.rs", "self.paxos.set_can_work(if self.direct() { self.can_serve() } else { active });", "self.paxos.set_can_work(active);", "a_returning_server_is_no_candidate_until", ["--lib"]),
    # Resource offers straight between peers (D160): what is accepted, for how long, and in which order.
    ("src/peer/msg.rs", "            row.check()?;\n", "", "check_refuses_an_offer_that_is_not_its_owners", ["--lib"]),
    ("src/peer/msg.rs", "if row.id != self.from || ", "if ", "check_refuses_an_offer_that_is_not_its_owners", ["--lib"]),
    ("src/peer/msg.rs", "|| self.id.incarnation != row.incarnation ", "", "check_refuses_an_offer_that_is_not_its_owners", ["--lib"]),
    ("src/peer/msg.rs", "|| self.hops != 0 || row.addr.is_empty() {", "|| row.addr.is_empty() {", "check_refuses_an_offer_that_is_not_its_owners", ["--lib"]),
    ("src/peer/workload.rs", "row.addr != owner.addr || row.zone != owner.zone {", "false {", "an_offer_goes_once_to_each_subscriber_of_its_zone", ["--lib"]),
    ("src/peer/workload.rs", "env.created_ms.min(now).saturating_add(OFFER_TTL_MS)", "env.created_ms.saturating_add(OFFER_TTL_MS)", "an_offer_ends_with_its_lifetime", ["--lib"]),
    ("src/peer/workload.rs", "            p.offers.retain(|_, (_, until)| *until > now);\n", "", "an_offer_ends_with_its_lifetime", ["--lib"]),
    ("src/peer/workload.rs", "(old.key(), *expiry) >= (row.key(), until)", "false && (old.key(), *expiry) >= (row.key(), until)", "an_older_offer_never_replaces_a_newer_one", ["--lib"]),
    ("src/peer/workload.rs", "            it.available = false;", "            let _ = it;", "a_refused_offer_is_no_candidate", ["--lib"]),
    ("src/peer/workload.rs", "            if row.zone == p.zone && *until > now {", "            if *until > now {", "a_peer_that_moves_does_not_use_its_old_zones_offers", ["--lib"]),
    ("src/peer/workload.rs", "|| row.zone != p.zone || env.check().is_err() {", "|| env.check().is_err() {", "a_peer_that_moves_does_not_use_its_old_zones_offers", ["--lib"]),
    ("src/peer/workload.rs", "return self.0.created_ms.saturating_add(OFFER_TTL_MS);", "return u64::MAX;", "a_held_offer_is_handed_over_only_within_its_lifetime", ["--lib"]),
    ("src/peer/workload.rs", "            Body::ResourceOffer(_) => self.0.id.seq,", "            Body::ResourceOffer(_) => 0,", "a_held_offer_is_handed_over_only_within_its_lifetime", ["--lib"]),
    # Held updates and acknowledgements for peers of other hosts (D160).
    ("src/peer/workload.rs", "        if !self.peers.contains_key(&env.from) {", "        if !self.peers.contains_key(&env.from) || !self.peers.contains_key(&env.to) {", "an_update_for_a_peer_of_another_host_is_held", ["--lib"]),
    ("src/peer/workload.rs", "                        match book.get(&to) {\n                            Some(addr) => *addr,", "                        match book.get(&to).filter(|_| false) {\n                            Some(addr) => *addr,", "an_update_for_a_peer_of_another_host_is_held", ["--lib"]),
    ("src/peer/workload.rs", "is_some_and(|h| h.waiting.contains(&env.id))", "is_some_and(|_| false)", "a_hand_over_that_fails_keeps_its_updates_held", ["--lib"]),
    ("src/peer/workload.rs", ".or_else(elsewhere)", ".or_else(|| elsewhere().filter(|_| false))", "a_held_summary_from_another_host_is_acknowledged", ["--lib"]),
]
MUT += P2_INTEGRATION
# Student 2's work in Phase 2 (design log D110-D119): `python tools/mutation_check.py --group p2-gossip`
P2_GOSSIP = [
    # Zone dissemination (peer/gossip.rs, D110-D112): each rule of the split list, removed in turn.
    ("src/peer/gossip.rs", "        if self.seen.contains_key(&env.id) {\n            self.stats.duplicates += 1;", "        if false && self.seen.contains_key(&env.id) {\n            self.stats.duplicates += 1;", "a_second_copy_of_an_id_is_counted_and_not_forwarded", ["--lib"]),
    ("src/peer/gossip.rs", "                    if next < self.cfg.hop_limit {", "                    if true {", "at_the_hop_limit_the_rest_of_the_part_is_sent_directly", ["--lib"]),
    ("src/peer/gossip.rs", ".filter(|(_, w)| w.due_ms <= now_ms)", ".filter(|(_, w)| false && w.due_ms <= now_ms)", "a_forwarder_that_crashes_after_receiving_is_repaired_from_the_origin", ["--lib"]),
    ("src/peer/gossip.rs", "        if !rest.is_empty() {\n            let head = rest.remove(0);", "        if false && !rest.is_empty() {\n            let head = rest.remove(0);", "when_the_link_gives_up_on_a_head_its_part_goes_to_the_next_member", ["--lib"]),
    ("src/peer/gossip.rs", "                if w.missing.remove(&ack.by).is_some() {", "                if w.missing.get(&ack.by).is_some() {", "the_worked_example_nine_listeners_two_messages_each", ["--lib"]),
    ("src/peer/gossip.rs", "        let hold = Envelope { body: Body::Summary(summary), ..env };", "        let _ = summary;\n        let hold = env;", "a_held_dissemination_is_a_plain_summary_without_its_part", ["--lib"]),
    ("src/peer/gossip.rs", "                if d.origin != self.me {\n                    let ack", "                if false && d.origin != self.me {\n                    let ack", "the_worked_example_nine_listeners_two_messages_each", ["--lib"]),
    ("src/peer/gossip.rs", "    let parts = fanout.max(n.div_ceil(max_part.max(1))).min(n).max(1);", "    let parts = fanout.min(n).max(1);", "split_puts_every_member_in_exactly_one_part_of_near_equal_size", ["--lib"]),
    ("src/peer/gossip.rs", "        self.remember(env.id, now_ms);\n        self.stats.delivered += 1;", "        self.stats.delivered += 1;", "a_second_copy_of_an_id_is_counted_and_not_forwarded", ["--lib"]),
    # Student 1's cross-test over the TCP link (tests/gossip_cross_tcp.rs): the same rules under a real cut,
    # where the link gives up on frames that did arrive.
    ("src/peer/gossip.rs", "if self.seen.contains_key(&env.id) {", "if false {", "a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener", ["--test", "gossip_cross_tcp"]),
    ("src/peer/gossip.rs", "for m in missing {", "for m in missing.into_iter().take(0) {", "a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener", ["--test", "gossip_cross_tcp"]),
    ("src/peer/gossip.rs", "if d.origin != self.me {", "if false {", "a_cut_shorter_than_the_give_up_is_carried_by_the_links_resends", ["--test", "gossip_cross_tcp"]),
    ("src/peer/gossip.rs", "if !rest.is_empty() {", "if false {", "a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener", ["--test", "gossip_cross_tcp"]),
    # The workload (peer/workload.rs, D113): only the reporter starts a dissemination.
    ("src/peer/workload.rs", "let own = change.incident.spec.reporter == peer && matches!(source, Source::Local | Source::Cloud);", "let own = true;", "only_the_reporter_starts_a_dissemination", ["--lib"]),
]
MUT += P2_GOSSIP
# Hardening (design log D162-D174): `python tools/mutation_check.py --group p2-hardening`
P2_HARDENING = [
    ("src/node/direct.rs", "let complete = cands.iter().all(|n| r.bids.contains_key(n) || r.declined.contains(n) || full.contains(n));", "let complete = cands.iter().all(|n| r.bids.contains_key(n));", "a_server_that_bids_nothing_says_so", ["--lib"]),
    ("src/node/direct.rs", "        if r.bids.contains_key(&from) || r.decided_at.is_some() {\n            return;\n        }\n        r.declined.insert(from);", "        if r.decided_at.is_some() {\n            return;\n        }\n        r.declined.insert(from);", "a_no_bid_does_not_take_back_a_bid", ["--lib"]),
    ("src/node/direct.rs", "r.declined.remove(&bid.entry.node);", "", "a_no_bid_does_not_take_back_a_bid", ["--lib"]),
    ("src/node/direct.rs", "if winner.is_none() && no_room && self.d_refuse_round(request, attempt) {", "if false && winner.is_none() && no_room && self.d_refuse_round(request, attempt) {", "a_request_nobody_has_room_for_is_refused_and_forgotten", ["--lib"]),
    ("src/node/direct.rs", "spec.severity >= CRITICAL_SEVERITY", "false", "the_queue_keeps_room_for_critical_incidents", ["--lib"]),
    ("src/node/direct.rs", "        if !self.queue_full(critical) || !self.d_unknown(id) {", "        if !self.queue_full(critical) {", "a_retry_of_a_request_under_way_is_not_refused", ["--lib"]),
    ("src/node/direct.rs", "if !self.working().iter().all(|n| *n == me || self.d_peer_full(*n, critical, now)) {", "if true {", "with_every_queue_known_to_be_full", ["--lib"]),
    ("src/node/direct.rs", "if !self.working().iter().all(|n| *n == me || self.d_peer_full(*n, critical, now)) {", "if false {", "a_peers_word_that_it_is_full_is_not_believed_for_long", ["--lib"]),
    ("src/node/direct.rs", "now.saturating_sub(at) <= FULL_HINT_MS", "true", "a_peers_word_that_it_is_full_is_not_believed_for_long", ["--lib"]),
    ("src/node/direct.rs", "            if ordinary {\n                full[0] = None;\n            }", "            let _ = ordinary;\n            full[0] = None;", "a_bid_for_a_critical_incident_leaves_the_word", ["--lib"]),
    ("src/node.rs", "self.open_bids.len() / self.working().len().max(1)", "0", "bids_that_are_out_count", ["--lib"]),
    ("src/node/direct.rs", "        self.open_bids.remove(&(request, attempt));\n        let Some(r)", "        let Some(r)", "bids_that_are_out_count", ["--lib"]),
    ("src/node/direct.rs", "            d.attempts.insert(attempt, DRound::new(exclude));\n        }\n        true", "        let _ = exclude;\n        }\n        true", "a_rebid_nobody_has_room_for_is_refused", ["--lib"]),
    ("src/node/direct.rs", "&& self.cfg.overload != OverloadMode::Silent;", ";", "a_silent_mode_server_says_nothing", ["--lib"]),
    ("src/node/direct.rs", "!self.direct() || self.cfg.overload != OverloadMode::Reject || self.d_outcome(id).is_some() || !self.d_unknown(id)", "true", "a_request_that_waited_too_long_is_refused_unplanned", ["--lib"]),
    ("src/client.rs", "if w.busy.iter().zip(&self.open).all(|(busy, open)| *busy || !open.load(Ordering::Relaxed)) {", "if w.busy.iter().all(|busy| *busy) {", "a_plan_from_the_server_with_room_is_taken", ["--lib"]),
    ("src/client.rs", "            w.all_busy.notify_waiters();", "", "busy_from_every_server_fails_at_once", ["--lib"]),
    ("src/client.rs", "                        if let Ok(Ok(answer)) = tokio::time::timeout(Duration::from_millis(wait.min(left())), &mut rx).await {", "                        if let Ok(Ok(answer)) = tokio::time::timeout(Duration::from_millis(wait * 0), &mut rx).await {", "busy_from_every_server_is_asked_again", ["--lib"]),
    ("src/node.rs", "Event::Peer(from, _) if !self.cfg.peers.iter().any(|(p, _)| *p == from) => self.counters.strangers += 1,", "Event::Peer(from, _) if false && from == 0 => self.counters.strangers += 1,", "a_server_outside_the_cluster", ["--lib"]),
    ("src/node.rs", "PeerMsg::Bid(b) if b.entry.node != from => self.counters.strangers += 1,", "PeerMsg::Bid(b) if false && b.entry.node != from => self.counters.strangers += 1,", "a_server_outside_the_cluster", ["--lib"]),
    ("src/node.rs", "PeerMsg::AlreadyTaken { worker, .. } if !self.is_member(worker) => self.counters.strangers += 1,", "PeerMsg::AlreadyTaken { worker, .. } if false && !self.is_member(worker) => self.counters.strangers += 1,", "a_server_outside_the_cluster", ["--lib"]),
    ("src/node.rs", "Event::Take { worker, .. } | Event::NotTaken { worker, .. } if !self.is_member(worker) => self.counters.strangers += 1,", "Event::Take { worker, .. } | Event::NotTaken { worker, .. } if false && !self.is_member(worker) => self.counters.strangers += 1,", "a_server_outside_the_cluster", ["--lib"]),
    ("src/node/direct.rs", ".min(OVERDUE_DOUBLINGS)", ".min(0)", "a_later_attempt_is_given_more_time", ["--lib"]),
    ("src/peer/workload.rs", "*v = (*v).max(*version);", "*v = *version;", "delivery_and_agreement_over_several_worlds", ["--lib"]),
    ("src/peer/workload.rs", "let peer = |id: &PeerId| worlds.iter().find_map(|w| w.peers.get(id));", "let peer = |id: &PeerId| worlds[0].peers.get(id);", "delivery_and_agreement_over_several_worlds", ["--lib"]),
    ("src/peer/workload.rs", "for p in worlds.iter().flat_map(|w| w.peers.values()).filter(|p| p.online) {", "for p in worlds.iter().take(1).flat_map(|w| w.peers.values()).filter(|p| p.online) {", "delivery_and_agreement_over_several_worlds", ["--lib"]),
    # A slow network: the log's timeouts and the bid window (D168, D169).
    ("src/paxos/mod.rs", "            self.resend(slot, out);", "            self.back_off(slot);", "the_log_goes_on_when_a_round_trip", ["--lib"]),
    ("src/paxos/mod.rs", "                p.deadline = p.deadline.min(now);", "                let _ = (&p, now);", "a_proposal_is_sent_again_when_a_silent_majority_is_back", ["--lib"]),
    ("src/paxos/mod.rs", "        if !answered.contains(&me) {\n            self.send(me, msg, out);", "        if false {\n            self.send(me, msg, out);", "one_silent_peer_does_not_stop_proposals", ["--lib"]),
    ("src/paxos/mod.rs", "(self.patience + resends).min(PHASE_DOUBLINGS)", "(self.patience + resends).min(0)", "a_proposal_is_sent_again_when_a_silent_majority_is_back", ["--lib"]),
    ("src/paxos/mod.rs", "let wait = wait << p.rejects.min(BACKOFF_DOUBLINGS);", "", "the_log_goes_on_when_a_round_trip", ["--lib"]),
    ("src/paxos/mod.rs", "if a.accepted.as_ref().map_or(true, |(b, v)| *b != ballot || *v != value) {", "if true {", "a_copy_of_an_accept_is_not_written_again", ["--lib"]),
    ("src/node.rs", "self.cfg.bid_window_ms.max((far / 1_000 * 5 / 4 + 5).min(BID_WINDOW_MAX_MS))", "self.cfg.bid_window_ms + far * 0", "the_bid_window_is_as_long", ["--lib"]),
    ("src/node.rs", ".min(BID_WINDOW_MAX_MS)", "", "the_bid_window_is_as_long", ["--lib"]),
    ("src/loadmon.rs", "r.iter().min().copied()", "r.iter().max().copied()", "the_bid_window_is_as_long", ["--lib"]),
    ("src/node.rs", "self.working().iter().map(|p| self.mon.rtt_floor_us(*p))", "self.cfg.peers.iter().map(|(p, _)| self.mon.rtt_floor_us(*p))", "the_bid_window_is_as_long", ["--lib"]),
    # Proposers that keep colliding (D170).
    ("src/paxos/mod.rs", "if gap { 0 } else { self.losses.min(LOSS_ROUNDS) as u64 }", "if gap { 0 } else { 0 * self.losses as u64 }", "a_proposer_that_keeps_losing", ["--lib"]),
    ("src/paxos/mod.rs", "                self.paused_until = self.now + pause;", "                let _ = pause;", "a_proposer_that_keeps_losing", ["--lib"]),
    # D171: rounds reserved on the disk, and a lost disk remembered over a restart.
    ("src/paxos/mod.rs", "                Record::Rounds { upto } => node.max_round = node.max_round.max(upto),", "                Record::Rounds { .. } => {}", "a_ballot_is_not_used_again_after_a_power_loss", ["--lib"]),
    ("src/paxos/mod.rs", "        round <= self.reserved\n", "        true || round <= self.reserved\n", "no_ballot_is_used_before_its_round_is_reserved", ["--lib"]),
    ("src/paxos/mod.rs", "keep.push(Record::Rounds { upto });", "let _ = upto;", "a_snapshot_keeps_the_reserved_rounds", ["--lib"]),
    ("src/paxos/mod.rs", "p.records.iter().all(|r| matches!(r, Record::Rounds { .. }))", "p.records.is_empty()", "a_lost_disk_is_remembered_over_a_restart", ["--lib"]),
    ("src/paxos/mod.rs", "        self.write(Record::Forgot);\n", "", "a_lost_disk_is_remembered_over_a_restart", ["--lib"]),
    ("src/paxos/mod.rs", "            keep.push(Record::Forgot);\n", "", "a_lost_disk_is_remembered_over_a_restart", ["--lib"]),
    ("src/paxos/mod.rs", "            if matches!(self.voting, Voting::Fresh) {\n                // A slot", "            if false && matches!(self.voting, Voting::Fresh) {\n                // A slot", "a_lost_disk_is_remembered_over_a_restart", ["--lib"]),
    ("src/paxos/mod.rs", "                    node.voting = Voting::Yes;\n", "", "a_lost_disk_is_remembered_over_a_restart", ["--lib"]),
    ("src/client.rs", "Duration::from_millis(timeout.min(left()))", "Duration::from_millis(timeout)", "a_request_is_not_waited_for_beyond_its_deadline", ["--lib"]),
    ("src/net.rs", "PeerMsg::Paxos(_) | PeerMsg::Dir(_) => Lane::Bulk,", "PeerMsg::Paxos(_) | PeerMsg::Dir(_) => Lane::Request,", "what_a_request_waits_for_overtakes_the_log", ["--lib"]),
    ("src/net.rs", "s.set_tcp_user_timeout(Some(Duration::from_millis(DEAD_LINK_MS)))", "s.set_tcp_user_timeout(None)", "a_connection_to_a_server_gives_up_when_dead", ["--lib"]),
    ("src/node/direct.rs", "            if c.recorded && !self.sm.requests.contains_key(request) {\n                continue;\n            }\n", "", "an_outcome_the_log_recorded_and_forgot_is_not_listed", ["--lib"]),
    ("src/node.rs", "                        Some(c) => c.recorded = true,", "                        Some(_) => {}", "an_outcome_the_log_recorded_and_forgot_is_not_listed", ["--lib"]),
]
MUT += P2_HARDENING
# `python tools/mutation_check.py paxos` runs only the mutations whose file path contains "paxos";
# Several names select every mutation whose file or test contains one of them.
# `--group p2-directory` runs the whole group above (the names alone would miss its node.rs and net.rs
# entries).
# `--group phase1` runs the entries of no Phase 2 group: without arguments the list is every entry.
if sys.argv[1:2] == ["--group"]:
    P2 = {"p2-directory": P2_DIRECTORY, "p2-peer": P2_PEER, "p2-claims": P2_CLAIMS, "p2-offline": P2_OFFLINE, "p2-integration": P2_INTEGRATION, "p2-gossip": P2_GOSSIP, "p2-hardening": P2_HARDENING}
    if sys.argv[2] == "phase1":
        MUT = [m for m in MUT if not any(m in g for g in P2.values())]
    else:
        MUT = P2[sys.argv[2]]
elif len(sys.argv) > 1:
    MUT = [m for m in MUT if any(a in m[0] or a in m[3] for a in sys.argv[1:])]
BACKUP = ".mutation-backup"
# A source file is changed in place while its test runs. If the machine stops in that moment the
# file is left mutated, or empty (this happened: design log D58). So the original is first saved
# next to it, and a backup found at start is put back before anything else.
for path in sorted({m[0] for m in MUT}):
    if os.path.exists(path + BACKUP):
        os.replace(path + BACKUP, path)
        print(f"RESTORED {path} from a backup left by an interrupted run")
ok = True
for path, orig, mut, test, args in MUT:
    src = open(path, encoding="utf-8", newline="").read()
    if orig not in src:
        print(f"SKIP  {test}: original text not found in {path}")
        ok = False
        continue
    with open(path + BACKUP, "w", encoding="utf-8", newline="") as f:
        f.write(src)
        f.flush()
        os.fsync(f.fileno())
    open(path, "w", encoding="utf-8", newline="").write(src.replace(orig, mut, 1))
    try:
        r = subprocess.run(["cargo", "test", "--release"] + args + [test], capture_output=True, text=True, timeout=600)
    finally:
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(src)
            f.flush()
            os.fsync(f.fileno())
        os.remove(path + BACKUP)
    out = r.stdout + r.stderr
    if "error[" in out or "error:" in out and "test failed" not in out:
        print(f"BUILD {test}: the mutation does not compile")
        ok = False
    elif r.returncode != 0 and "FAILED" in out:
        print(f"CAUGHT {test}  ({path})")
    else:
        print(f"MISSED {test}  ({path}): the test passed with the fix removed")
        ok = False
# The release build now holds the last mutation. Cargo rebuilds by modification time, and a copy that
# keeps the sources' older times (rsync -a) would leave that build in place: the crate is rebuilt
# from scratch next time instead (this happened once: design log D69).
subprocess.run(["cargo", "clean", "--release", "-p", "rescuemesh"], capture_output=True)
sys.exit(0 if ok else 1)
