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
    ("src/node.rs", "Event::Peer(_, PeerMsg::Paxos(_) | PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => true,", "Event::Peer(_, PeerMsg::Paxos(_) | PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => false,", "keep_alive_traffic", ["--lib"]),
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
    ("src/client.rs", ".entry(id).or_default().push(tx);", ".insert(id, vec![tx]);", "two_callers", ["--lib"]),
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
    ("src/directory/claim.rs", "Some(h) if h.request != request => {", "Some(h) if false && h.request != request => {", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "if attempt < seen.0 {", "if false && attempt < seen.0 {", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "h.request == request && h.attempt == attempt && plan >= h.plan", "h.request == request && plan >= h.plan", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "h.attempt == attempt && plan >= h.plan", "h.attempt == attempt", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "lease_ms: h.until_ms.saturating_sub(now_ms), version: h.version", "lease_ms: self.lease_ms, version: h.version", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "            out.push(self.release(it));", "            let _ = it;", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "                _ => Next::Release,", "                _ => Next::Nothing,", "claims_never_give_one_item", ["--lib"]),
    # The directory in the node, the log and the transport (design log D82).
    ("src/node.rs", "        if !accepted {\n            self.claim_counters.not_accepted += 1;", "        if false && !accepted {\n            self.claim_counters.not_accepted += 1;", "a_plan_the_log_does_not_accept_releases_its_leases", ["--lib"]),
    ("src/node.rs", "                if left >= margin {", "                if true || left >= margin {", "a_grant_with_too_little_time_left_is_given_back", ["--lib"]),
    ("src/node.rs", "        if claimed.is_empty() {\n            // Nothing to claim", "        if true {\n            // Nothing to claim", "the_planner_uses_only_resources_it_was_granted", ["--test", "directory"]),
    ("src/node.rs", "                if self.is_silent() || !self.dir.is_settled(now) {", "                if self.is_silent() {", "only_a_settled_copy_answers_queries", ["--lib"]),
    ("src/sm.rs", "            return Outcome::Stale;\n        }\n        // One owner and item per plan item", "        }\n        // One owner and item per plan item", "a_claimed_plan_is_accepted_for_the_current_attempt_only", ["--lib"]),
    ("src/node.rs", "        self.dir.mark_behind(now);\n", "", "a_copy_returning_from_a_silence_answers_no_query", ["--lib"]),
    ("src/net.rs", "                    ClientMsg::Dir(msg) => {\n                        if silent.load(Ordering::Relaxed) {\n                            continue;\n                        }", "                    ClientMsg::Dir(msg) => {", "a_silenced_server_recovers_its_table", ["--test", "directory"]),
]
# `python tools/mutation_check.py paxos` runs only the mutations whose file path contains "paxos";
# Several names select every mutation whose file or test contains one of them.
if len(sys.argv) > 1:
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
