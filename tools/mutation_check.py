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
    ("src/node.rs", "Event::Peer(_, PeerMsg::Raft(_) | PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => true,", "Event::Peer(_, PeerMsg::Raft(_) | PeerMsg::Ping { .. } | PeerMsg::Pong { .. }) => false,", "keep_alive_traffic", ["--lib"]),
    ("src/node.rs", "every + (id.max(1) as u64 - 1) * (every / 10)", "every", "peers_snapshot_at_different", ["--lib"]),
    ("src/loadmon.rs", "c[W_QUEUE] = norm((self.queue_len() + promised) as f64, cfg.max_queue as f64);", "c[W_QUEUE] = norm(self.queue_len() as f64, cfg.max_queue as f64); let _ = promised;", "work_just_won", ["--lib"]),
    ("src/net.rs", "    if got != len {\n        return Err(io::ErrorKind::UnexpectedEof.into());\n    }", "    let _ = got;", "a_frame_that_announces", ["--lib"]),
    ("src/client.rs", "        let _forget = Forget { inner: &self.inner, id };", "        let _forget = Forget { inner: &self.inner, id: RequestId { client: 0, seq: 0 } };", "leaves_nothing_behind", ["--lib"]),
    ("src/bin/rm-load.rs", ".chain(std::iter::once(to.max(from)))", "", "longest_gap", ["--bin", "rm-load"]),
    ("src/node.rs", "                    if *victim == me && live && self.ready {\n                        self.begin_silence(*duration_ms);", "                    if *victim == me && live && self.ready {\n                        self.begin_silence(*duration_ms / 3);", "peers_agree_on_a_fault_victim", ["--test", "cluster"]),
    ("src/node.rs", "                self.submit(CmdKind::FaultInject { fault_id: wall, victim, duration_ms });", "                let _ = (victim, duration_ms);", "periodic_agreed_faults", ["--test", "cluster"]),
    ("src/raft/mod.rs", "                } else if last_index > self.commit {\n                    let data = Arc::new(data);", "                } else if false && last_index > self.commit {\n                    let data = Arc::new(data);", "a_node_far_behind", ["--test", "cluster"]),
    # Third audit (design log D47-D52).
    ("src/raft/mod.rs", "if last_index > self.commit && self.term_at(last_index) == Some(last_term) {", "if false && last_index > self.commit && self.term_at(last_index) == Some(last_term) {", "a_snapshot_keeps", ["--lib"]),
    ("src/raft/mod.rs", "so it waits for that write like everything else.\n        self.gate(out);", "so it waits for that write like everything else.", "an_acknowledgement_waits", ["--lib"]),
    ("src/node.rs", "winner.filter(|w| *w != me && overdue && policy", "winner.filter(|w| false && *w != me && overdue && policy", "overdue_work_is_reassigned_under", ["--test", "cluster"]),
    ("src/node.rs", "} else if r.overdue && policy == Policy::Metric {", "} else if false && r.overdue && policy == Policy::Metric {", "overdue_work_of_the_coordinator", ["--test", "cluster"]),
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
]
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
