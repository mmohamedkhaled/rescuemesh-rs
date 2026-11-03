//! Raft under a simulated network: virtual time, message delay, loss,
//! partitions, silent nodes and restarts. Every run is reproducible from its seed.

use std::collections::{BTreeMap, HashMap, HashSet};

use super::storage::MemStorage;
use super::*;
use crate::types::{CmdKind, Command};

#[test]
fn a_real_election_gets_a_fresh_timeout_after_delayed_pre_votes() {
    let cfg = RaftConfig::new(1, vec![2, 3]);
    let minimum_ballot_time = cfg.election_min_ms;
    let (mut node, _) = Raft::new(cfg, Box::new(MemStorage::new()), 1, 42);
    let mut out = Out::default();
    node.start_election(1000, &mut out);
    assert_eq!(node.role(), Role::PreCandidate);
    // The necessary pre-vote arrives just before this round would expire.
    let granted_at = node.election_deadline - 1;
    node.handle(2, RaftMsg::PreVoteResp { term: node.term(), for_term: node.term() + 1, granted: true }, granted_at, &mut out);
    assert_eq!(node.role(), Role::Candidate);
    let ballot_term = node.term();
    node.tick(granted_at + minimum_ballot_time - 1, &mut out);
    assert_eq!(node.role(), Role::Candidate, "the actual ballot must have its own election timeout");
    assert_eq!(node.term(), ballot_term);
}

struct Sim {
    now: u64,
    rng: SplitMix64,
    nodes: BTreeMap<NodeId, Raft>,
    disks: BTreeMap<NodeId, MemStorage>,
    /// Messages in flight: `(deliver_at, from, to, msg)`.
    wire: Vec<(u64, NodeId, NodeId, RaftMsg)>,
    /// What each node has applied, in order.
    applied: BTreeMap<NodeId, Vec<(Index, u64)>>,
    silent: HashSet<NodeId>,
    blocked: HashSet<(NodeId, NodeId)>,
    drop_rate: f64,
    max_delay: u64,
    leaders_by_term: HashMap<Term, NodeId>,
    elections: u64,
    next_value: u64,
    pre_vote: bool,
    check_quorum: bool,
    keep_tail: u64,
    /// Pending disk sync completions: `(deliver_at, node, ticket)`.
    syncs: Vec<(u64, NodeId, u64)>,
    scheduled: BTreeMap<NodeId, u64>,
    max_sync_delay: u64,
}

impl Sim {
    fn new(n: u8, seed: u64) -> Self {
        Self::with_disks(n, seed, false)
    }

    /// `async_disk` models a disk with a write cache: a restart loses whatever was not synced.
    fn with_disks(n: u8, seed: u64, async_disk: bool) -> Self {
        let mut s = Sim {
            now: 1,
            rng: SplitMix64::new(seed),
            nodes: BTreeMap::new(),
            disks: BTreeMap::new(),
            wire: Vec::new(),
            applied: BTreeMap::new(),
            silent: HashSet::new(),
            blocked: HashSet::new(),
            drop_rate: 0.0,
            max_delay: 3,
            leaders_by_term: HashMap::new(),
            elections: 0,
            next_value: 1,
            pre_vote: true,
            check_quorum: true,
            keep_tail: 5,
            syncs: Vec::new(),
            scheduled: BTreeMap::new(),
            max_sync_delay: 15,
        };
        for id in 1..=n {
            s.disks.insert(id, if async_disk { MemStorage::new_async() } else { MemStorage::new() });
            s.applied.insert(id, Vec::new());
        }
        for id in 1..=n {
            s.start(id, n);
        }
        s
    }

    fn start(&mut self, id: NodeId, n: u8) {
        let mut cfg = RaftConfig::new(id, (1..=n).filter(|p| *p != id).collect());
        cfg.pre_vote = self.pre_vote;
        cfg.check_quorum = self.check_quorum;
        cfg.keep_tail = self.keep_tail;
        cfg.max_batch = 8;
        let seed = self.rng.next_u64();
        let (raft, restore) = Raft::new(cfg, Box::new(self.disks[&id].clone()), self.now, seed);
        // A restarted node rebuilds its state machine from the snapshot.
        let log = self.applied.get_mut(&id).unwrap();
        log.clear();
        if let Some((index, data)) = restore {
            *log = decode(&data);
            assert_eq!(log.last().map(|x| x.0), Some(index));
        }
        self.nodes.insert(id, raft);
    }

    fn restart(&mut self, id: NodeId) {
        let n = self.disks.len() as u8;
        self.nodes.remove(&id);
        self.wire.retain(|m| m.2 != id);
        self.syncs.retain(|m| m.1 != id);
        self.scheduled.insert(id, 0);
        self.disks[&id].crash();
        self.start(id, n);
    }

    fn absorb(&mut self, id: NodeId, mut out: Out) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.replicate(self.now, &mut out);
        node.flush(&mut out);
        // Committing during flush can queue more to send.
        node.replicate(self.now, &mut out);
        let seen = self.scheduled.entry(id).or_insert(0);
        for t in self.disks[&id].pending_tickets() {
            if t > *seen {
                *seen = t;
                self.syncs.push((self.now + self.rng.below(self.max_sync_delay + 1), id, t));
            }
        }
        for ev in &out.events {
            match ev {
                RaftEvent::BecameLeader { term, .. } => {
                    let prev = self.leaders_by_term.insert(*term, id);
                    assert!(prev.is_none() || prev == Some(id), "two leaders in term {term}");
                }
                RaftEvent::ElectionStarted { pre_vote: false, .. } => self.elections += 1,
                _ => {}
            }
        }
        for a in out.applies {
            let log = self.applied.get_mut(&id).unwrap();
            match a {
                Apply::Entry(e) => {
                    assert_eq!(e.index, log.last().map_or(1, |x| x.0 + 1), "node {id} applied out of order");
                    let v = match e.cmd.kind {
                        CmdKind::Gc { before_ms } => before_ms,
                        _ => 0,
                    };
                    log.push((e.index, v));
                }
                Apply::Snapshot(index, data) => {
                    *log = decode(&data);
                    assert_eq!(log.last().map(|x| x.0), Some(index));
                }
            }
        }
        for (to, msg) in out.msgs {
            if self.silent.contains(&id) || self.rng.next_f64() < self.drop_rate {
                continue;
            }
            let at = self.now + 1 + self.rng.below(self.max_delay);
            self.wire.push((at, id, to, msg));
        }
    }

    fn step(&mut self) {
        self.now += 1;
        let now = self.now;
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.wire).into_iter().partition(|m| m.0 <= now);
        self.wire = rest;
        for (_, from, to, msg) in due {
            if self.silent.contains(&to) || self.blocked.contains(&(from, to)) || !self.nodes.contains_key(&to) {
                continue;
            }
            let mut out = Out::default();
            self.nodes.get_mut(&to).unwrap().handle(from, msg, now, &mut out);
            self.absorb(to, out);
        }
        let (done, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.syncs).into_iter().partition(|m| m.0 <= now);
        self.syncs = later;
        for (_, id, ticket) in done {
            self.disks[&id].complete(ticket);
            let mut out = Out::default();
            self.nodes.get_mut(&id).unwrap().on_synced(ticket, 0, &mut out);
            self.absorb(id, out);
        }
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            let mut out = Out::default();
            self.nodes.get_mut(&id).unwrap().tick(now, &mut out);
            self.absorb(id, out);
        }
        self.check_prefixes();
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.step();
        }
    }

    /// The single reachable leader, if exactly one exists.
    fn leader(&self) -> Option<NodeId> {
        let l: Vec<NodeId> = self.nodes.iter().filter(|(id, r)| r.is_leader() && !self.silent.contains(id)).map(|(id, _)| *id).collect();
        if l.len() == 1 {
            Some(l[0])
        } else {
            None
        }
    }

    fn wait_leader(&mut self) -> NodeId {
        for _ in 0..5_000 {
            if let Some(l) = self.leader() {
                if self.nodes[&l].committed_in_term() {
                    return l;
                }
            }
            self.step();
        }
        panic!("no leader elected");
    }

    fn propose(&mut self, id: NodeId) -> Option<u64> {
        let v = self.next_value;
        let cmd = Command { origin: id, seq: v, ts_ms: 0, kind: CmdKind::Gc { before_ms: v } };
        if self.nodes.get_mut(&id).unwrap().propose(cmd).is_ok() {
            self.next_value += 1;
            self.absorb(id, Out::default());
            Some(v)
        } else {
            None
        }
    }

    /// State-machine safety: any two nodes agree on every index both have applied.
    fn check_prefixes(&self) {
        let logs: Vec<&Vec<(Index, u64)>> = self.applied.values().collect();
        for a in &logs {
            for b in &logs {
                let (Some(a0), Some(b0)) = (a.first(), b.first()) else { continue };
                let start = a0.0.max(b0.0);
                let end = a.last().unwrap().0.min(b.last().unwrap().0);
                if start > end {
                    continue;
                }
                let sa = &a[(start - a0.0) as usize..=(end - a0.0) as usize];
                let sb = &b[(start - b0.0) as usize..=(end - b0.0) as usize];
                assert_eq!(sa, sb, "applied logs diverge");
            }
        }
    }

    fn values(&self, id: NodeId) -> Vec<u64> {
        self.applied[&id].iter().map(|x| x.1).filter(|v| *v != 0).collect()
    }

    fn snapshot_node(&mut self, id: NodeId) {
        let data = encode(&self.applied[&id]);
        let node = self.nodes.get_mut(&id).unwrap();
        let index = node.applied_index();
        node.compact(index, data);
    }
}

// A test "state machine" is the list of applied entries; snapshots keep only the tail
// so that a restored node still knows its last index.
fn encode(log: &[(Index, u64)]) -> Vec<u8> {
    bincode::serialize(log).unwrap()
}
fn decode(data: &[u8]) -> Vec<(Index, u64)> {
    bincode::deserialize(data).unwrap()
}

#[test]
fn elects_exactly_one_leader() {
    for seed in 0..20 {
        let mut sim = Sim::new(3, seed);
        let l = sim.wait_leader();
        sim.run(500);
        assert_eq!(sim.leader(), Some(l), "leadership should be stable without faults");
        assert_eq!(sim.elections, 1, "seed {seed}: expected a single election");
    }
}

#[test]
fn replicates_and_commits_in_order() {
    let mut sim = Sim::new(3, 7);
    let l = sim.wait_leader();
    let mut sent = Vec::new();
    for _ in 0..50 {
        sent.push(sim.propose(l).unwrap());
        sim.run(2);
    }
    sim.run(200);
    for id in 1..=3 {
        assert_eq!(sim.values(id), sent, "node {id}");
    }
}

#[test]
fn follower_cannot_accept_proposals() {
    let mut sim = Sim::new(3, 3);
    let l = sim.wait_leader();
    let f = (1..=3).find(|n| *n != l).unwrap();
    assert!(sim.propose(f).is_none());
    assert_eq!(sim.nodes[&f].leader(), Some(l));
}

#[test]
fn survives_silent_leader_and_catches_it_up() {
    for seed in 0..10 {
        let mut sim = Sim::new(3, 100 + seed);
        let old = sim.wait_leader();
        for _ in 0..5 {
            sim.propose(old);
        }
        sim.run(100);

        sim.silent.insert(old);
        sim.run(50);
        let new = sim.wait_leader();
        assert_ne!(new, old);
        let mut sent_after = Vec::new();
        for _ in 0..20 {
            sent_after.push(sim.propose(new).unwrap());
            sim.run(3);
        }
        sim.run(2_000);
        assert!(!sim.nodes[&old].is_leader(), "a cut-off leader must step down (check quorum)");

        sim.silent.remove(&old);
        sim.run(1_000);
        let l = sim.wait_leader();
        assert_eq!(l, new, "seed {seed}: a returning node must not depose the leader (pre-vote)");
        let expect = sim.values(new);
        assert_eq!(sim.values(old), expect, "returning node converges");
        assert!(sent_after.iter().all(|v| expect.contains(v)));
    }
}

#[test]
fn returning_node_disrupts_without_pre_vote() {
    // The behaviour pre-vote exists to prevent: a node that was cut off comes back
    // with an inflated term and forces a new election.
    let mut sim = Sim::new(3, 11);
    sim.nodes.clear();
    sim.pre_vote = false;
    for id in 1..=3 {
        sim.start(id, 3);
    }
    let l = sim.wait_leader();
    let victim = (1..=3).find(|n| *n != l).unwrap();
    let term_before = sim.nodes[&l].term();
    sim.silent.insert(victim);
    sim.run(3_000);
    assert!(sim.nodes[&victim].term() > term_before + 3, "a silent node keeps raising its term");
    sim.silent.remove(&victim);
    sim.run(2_000);
    let l2 = sim.wait_leader();
    assert!(sim.nodes[&l2].term() > term_before, "the cluster was forced into a new term");
}

#[test]
fn minority_cannot_commit() {
    let mut sim = Sim::new(3, 5);
    let l = sim.wait_leader();
    let before = sim.applied[&l].len();
    for n in 1..=3 {
        if n != l {
            sim.silent.insert(n);
        }
    }
    sim.propose(l);
    sim.run(1_500);
    assert_eq!(sim.applied[&l].len(), before, "nothing commits without a majority");
    assert!(!sim.nodes[&l].is_leader());
    sim.silent.clear();
    sim.wait_leader();
    sim.run(500);
}

#[test]
fn restart_keeps_term_vote_and_log() {
    let mut sim = Sim::new(3, 21);
    let l = sim.wait_leader();
    let mut sent = Vec::new();
    for _ in 0..10 {
        sent.push(sim.propose(l).unwrap());
    }
    sim.run(200);
    let term = sim.nodes[&l].term();
    for id in 1..=3 {
        sim.restart(id);
        assert!(sim.nodes[&id].term() >= term);
        assert_eq!(sim.nodes[&id].last_index(), 11, "no-op plus ten commands survive restart");
    }
    let l2 = sim.wait_leader();
    sim.run(300);
    assert_eq!(sim.values(l2), sent, "committed entries survive a full restart");
}

#[test]
fn lagging_node_is_restored_from_snapshot() {
    let mut sim = Sim::new(3, 31);
    let l = sim.wait_leader();
    let victim = (1..=3).find(|n| *n != l).unwrap();
    sim.silent.insert(victim);
    for _ in 0..60 {
        sim.propose(l);
        sim.run(2);
    }
    sim.run(200);
    // Compact on the live nodes so the victim's missing entries no longer exist as log.
    for id in 1..=3 {
        if id != victim {
            sim.snapshot_node(id);
        }
    }
    assert!(sim.nodes[&l].base_index() > 40);
    sim.silent.remove(&victim);
    sim.run(3_000);
    let l = sim.wait_leader();
    assert_eq!(sim.nodes[&victim].applied_index(), sim.nodes[&l].applied_index());
    assert!(sim.nodes[&victim].snapshot_index() > 0, "victim was restored from a snapshot");
    // It keeps working afterwards, including across a restart from that snapshot.
    let v = sim.propose(l).unwrap();
    sim.run(200);
    sim.restart(victim);
    sim.run(1_000);
    assert_eq!(sim.applied[&victim].last().map(|x| x.1), Some(v));
}

#[test]
fn read_index_needs_a_majority() {
    let mut sim = Sim::new(3, 41);
    let l = sim.wait_leader();
    let mut out = Out::default();
    let now = sim.now;
    sim.nodes.get_mut(&l).unwrap().read_index(77, now, &mut out).unwrap();
    assert!(out.reads.is_empty(), "a read is not served before leadership is confirmed");
    sim.absorb(l, out);
    let mut got = false;
    for _ in 0..50 {
        sim.now += 1;
        let now = sim.now;
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut sim.wire).into_iter().partition(|m| m.0 <= now);
        sim.wire = rest;
        for (_, from, to, msg) in due {
            let mut out = Out::default();
            sim.nodes.get_mut(&to).unwrap().handle(from, msg, now, &mut out);
            got |= out.reads.iter().any(|r| r.0 == 77);
            sim.absorb(to, out);
        }
    }
    assert!(got, "the read completes after a heartbeat round");
}

#[test]
fn safety_holds_under_loss_delay_and_churn() {
    churn(false);
}

/// The same churn, but every restart is a power loss that drops unsynced
/// entries. This fails if a node ever acknowledges an entry before it is durable.
#[test]
fn safety_holds_with_slow_disks_and_power_loss() {
    churn(true);
}

#[test]
fn nothing_commits_until_a_majority_has_synced() {
    let mut sim = Sim::with_disks(3, 77, true);
    let l = sim.wait_leader();
    sim.run(100);
    let before = sim.applied[&l].len();
    // Disks stop completing syncs: entries are replicated but never durable.
    sim.max_sync_delay = 1_000_000;
    let term = sim.nodes[&l].term();
    for i in 0..2_000 {
        // Keep proposing, so followers always have entries that are not yet durable.
        if i % 20 == 0 {
            sim.propose(l).unwrap();
        }
        sim.step();
        assert!(sim.nodes[&l].is_leader(), "a slow disk must not look like a dead peer (step {i})");
    }
    assert_eq!(sim.nodes[&l].term(), term, "no election was started");
    assert_eq!(sim.elections, 1);
    assert_eq!(sim.applied[&l].len(), before, "an entry that is on no disk must not commit");
    // The disks recover.
    for m in &mut sim.syncs {
        m.0 = sim.now + 1;
    }
    sim.max_sync_delay = 5;
    sim.run(200);
    assert_eq!(sim.applied[&l].len(), before + 100);
    for id in 1..=3 {
        assert_eq!(sim.applied[&id].len(), before + 100, "node {id}");
    }
}

fn churn(async_disk: bool) {
    for seed in 0..15 {
        let mut sim = Sim::with_disks(3, 1_000 + seed, async_disk);
        sim.drop_rate = 0.15;
        sim.max_delay = 25;
        let mut accepted = Vec::new();
        for round in 0..300u64 {
            // Randomly silence one node at a time, restart nodes, and compact.
            match sim.rng.below(40) {
                0 => {
                    sim.silent.clear();
                    let v = 1 + sim.rng.below(3) as NodeId;
                    sim.silent.insert(v);
                }
                1 | 2 => sim.silent.clear(),
                3 => {
                    let v = 1 + sim.rng.below(3) as NodeId;
                    sim.restart(v);
                }
                4 => {
                    let v = 1 + sim.rng.below(3) as NodeId;
                    if sim.nodes[&v].applied_index() > sim.nodes[&v].snapshot_index() {
                        sim.snapshot_node(v);
                    }
                }
                _ => {}
            }
            if let Some(l) = sim.leader() {
                if let Some(v) = sim.propose(l) {
                    accepted.push(v);
                }
            }
            sim.run(5 + round % 7);
        }
        // Heal and let everything settle.
        sim.silent.clear();
        sim.drop_rate = 0.0;
        sim.max_delay = 3;
        let l = sim.wait_leader();
        sim.run(3_000);
        let l = sim.leader().unwrap_or(l);
        let last = sim.nodes[&l].applied_index();
        for id in 1..=3 {
            assert_eq!(sim.nodes[&id].applied_index(), last, "seed {seed}: node {id} converges");
        }
        // Applied values were all proposed, and none is applied twice.
        let values = sim.values(l);
        assert!(values.iter().all(|v| accepted.contains(v)));
        let unique: HashSet<u64> = values.iter().copied().collect();
        assert_eq!(unique.len(), values.len(), "seed {seed}: a value was applied twice");
    }
}

/// A vote must not be revealed before it is on disk. If it were, a node could grant
/// it, lose power, forget it, and grant a different candidate in the same term.
#[test]
fn a_vote_is_not_revealed_before_it_is_durable() {
    let disk = MemStorage::new_async();
    let boot = |disk: &MemStorage| Raft::new(RaftConfig::new(1, vec![2, 3]), Box::new(disk.clone()), 1, 9).0;
    let mut node = boot(&disk);
    let ask = RaftMsg::RequestVote { term: 5, last_index: 0, last_term: 0, transfer: false };

    let mut out = Out::default();
    node.handle(2, ask.clone(), 10, &mut out);
    node.flush(&mut out);
    assert!(out.msgs.is_empty(), "the vote is held while the write is in flight");
    let ticket = *disk.pending_tickets().last().expect("a term/vote write was queued");

    // Power loss before the write completes: the vote never happened, so a second candidate may win it.
    disk.crash();
    let mut node = boot(&disk);
    let mut out = Out::default();
    node.handle(3, RaftMsg::RequestVote { term: 5, last_index: 0, last_term: 0, transfer: false }, 20, &mut out);
    node.flush(&mut out);
    assert!(out.msgs.is_empty());
    let ticket2 = *disk.pending_tickets().last().unwrap();

    // Once the disk confirms, the answer is released and survives a restart.
    disk.complete(ticket2);
    node.on_synced(ticket2, 0, &mut out);
    assert!(matches!(out.msgs.as_slice(), [(3, RaftMsg::RequestVoteResp { term: 5, granted: true })]), "{:?}", out.msgs);
    disk.crash();
    let node = boot(&disk);
    assert_eq!(node.term(), 5);
    let _ = ticket;
}

/// A follower that lost entries it had acknowledged (a crash without fsync) must be repaired,
/// not left in an endless exchange of the same rejected position.
#[test]
fn follower_that_lost_acknowledged_entries_is_repaired() {
    let mut sim = Sim::new(3, 55);
    let l = sim.wait_leader();
    for _ in 0..30 {
        sim.propose(l);
        sim.run(3);
    }
    sim.run(200);
    let victim = (1..=3).find(|n| *n != l).unwrap();
    let last = sim.nodes[&victim].last_index();
    sim.disks[&victim].lose_entries_after(last - 20);
    sim.restart(victim);
    for _ in 0..2_000 {
        sim.step();
        assert!(sim.wire.len() < 1_000, "messages pile up: the leader and follower keep repeating themselves");
    }
    let l = sim.wait_leader();
    assert_eq!(sim.nodes[&victim].applied_index(), sim.nodes[&l].applied_index());
    assert_eq!(sim.values(victim), sim.values(l));
}

/// A peer that is far behind is sent its backlog a few batches at a time, paced by its
/// answers, not all at once.
#[test]
fn catch_up_is_paced_by_acknowledgements() {
    let mut sim = Sim::new(3, 91);
    sim.keep_tail = 10_000;
    let l = sim.wait_leader();
    let victim = (1..=3).find(|n| *n != l).unwrap();
    sim.silent.insert(victim);
    for _ in 0..400 {
        sim.propose(l);
        sim.run(1);
    }
    sim.run(100);
    sim.silent.remove(&victim);
    let mut most = 0;
    for _ in 0..3_000 {
        sim.step();
        let flying = sim.wire.iter().filter(|m| m.2 == victim && matches!(&m.3, RaftMsg::Append { entries, .. } if !entries.is_empty())).count();
        most = most.max(flying);
    }
    // A window of two batches; a resend after a reordered batch can briefly overlap it.
    assert!(most <= 6, "{most} entry-carrying Appends were on the wire to one peer at once");
    assert_eq!(sim.nodes[&victim].applied_index(), sim.nodes[&l].applied_index());
}

/// While a snapshot is on its way (or lost and waiting to be sent again), the peer that needs it
/// must keep hearing from its leader, or it times out and starts elections.
#[test]
fn a_peer_waiting_for_a_snapshot_still_hears_its_leader() {
    let mut sim = Sim::new(3, 71);
    let l = sim.wait_leader();
    let victim = (1..=3).find(|n| *n != l).unwrap();
    sim.silent.insert(victim);
    for _ in 0..60 {
        sim.propose(l);
        sim.run(2);
    }
    sim.run(200);
    for id in 1..=3 {
        if id != victim {
            sim.snapshot_node(id);
        }
    }
    assert!(sim.nodes[&l].base_index() > sim.nodes[&victim].last_index(), "the victim needs a snapshot");
    sim.silent.remove(&victim);
    // Every snapshot is lost for a long time; only heartbeats get through.
    for step in 0..1_500 {
        sim.wire.retain(|m| !(m.2 == victim && matches!(m.3, RaftMsg::Snapshot { .. })));
        sim.step();
        if step > 400 {
            assert_eq!(sim.nodes[&victim].role(), Role::Follower, "step {step}: the victim gave up on its leader");
            assert_eq!(sim.nodes[&victim].leader(), Some(l), "step {step}");
        }
    }
    assert_eq!(sim.nodes[&victim].snapshot_index(), 0, "no snapshot arrived yet");
    // Then the snapshot is allowed through and the victim catches up.
    sim.run(3_000);
    assert!(sim.nodes[&victim].snapshot_index() > 0);
    assert_eq!(sim.nodes[&victim].applied_index(), sim.nodes[&l].applied_index());
}

fn gc_entry(index: Index, term: Term) -> Entry {
    Entry { term, index, cmd: Command { origin: 2, seq: index, ts_ms: 0, kind: CmdKind::Gc { before_ms: index } } }
}

/// A snapshot that ends inside what a follower already holds must not cost it the entries after
/// that point. It acknowledged them, so the leader may have counted them towards a majority;
/// dropping them would leave a committed entry on fewer nodes than committed it.
#[test]
fn a_snapshot_keeps_the_entries_a_follower_already_holds() {
    let disk = MemStorage::new();
    let boot = |disk: &MemStorage, now| Raft::new(RaftConfig::new(1, vec![2, 3]), Box::new(disk.clone()), now, 9).0;
    let mut node = boot(&disk, 1);
    let mut out = Out::default();
    let entries: Vec<Entry> = (1..=10).map(|i| gc_entry(i, 1)).collect();
    node.handle(2, RaftMsg::Append { term: 1, prev_index: 0, prev_term: 0, entries, commit: 3, seq: 1 }, 10, &mut out);
    node.flush(&mut out);
    assert!(out.msgs.iter().any(|(to, m)| *to == 2 && matches!(m, RaftMsg::AppendResp { success: true, match_index: 10, .. })), "all ten are acknowledged: {:?}", out.msgs);
    assert_eq!(out.applies.len(), 3);

    // The leader sends a snapshot that ends at entry 5 (it wrongly believes this peer is far behind).
    let mut out = Out::default();
    node.handle(2, RaftMsg::Snapshot { term: 1, last_index: 5, last_term: 1, data: Vec::new(), seq: 2 }, 20, &mut out);
    node.flush(&mut out);
    assert_eq!(node.last_index(), 10, "entries 6 to 10 were acknowledged and must stay");
    assert_eq!(node.commit_index(), 5, "the snapshot still tells the follower that 5 is committed");
    assert_eq!(out.applies.len(), 2, "entries 4 and 5 are applied from the follower's own log");
    assert!(out.applies.iter().all(|a| matches!(a, Apply::Entry(_))), "its state is not replaced");
    assert!(out.msgs.iter().any(|(to, m)| *to == 2 && matches!(m, RaftMsg::SnapshotResp { match_index: 5, .. })), "{:?}", out.msgs);
    assert_eq!(boot(&disk, 30).last_index(), 10, "and they are still on disk after a restart");
}

/// Adopting a new term starts a term write. Until it is on disk nothing that carries the new term
/// may leave the node, including an acknowledgement that an older log sync happens to release.
#[test]
fn an_acknowledgement_waits_for_the_term_write_too() {
    let disk = MemStorage::new_async();
    let mut node = Raft::new(RaftConfig::new(1, vec![2, 3]), Box::new(disk.clone()), 1, 9).0;
    let newest = |disk: &MemStorage| disk.pending_tickets().into_iter().max().expect("a write is in flight");

    // Leader 2 of term 1 stores entries 1 and 2 here; the disk confirms them.
    let mut out = Out::default();
    node.handle(2, RaftMsg::Append { term: 1, prev_index: 0, prev_term: 0, entries: vec![gc_entry(1, 1), gc_entry(2, 1)], commit: 0, seq: 1 }, 10, &mut out);
    node.flush(&mut out);
    let t = newest(&disk);
    disk.complete(t);
    node.on_synced(t, 0, &mut out);

    // Entry 3 arrives; its sync is still in flight.
    let mut out = Out::default();
    node.handle(2, RaftMsg::Append { term: 1, prev_index: 2, prev_term: 1, entries: vec![gc_entry(3, 1)], commit: 0, seq: 2 }, 20, &mut out);
    node.flush(&mut out);
    let entry_sync = newest(&disk);

    // Node 3 has become leader of term 2 and sends the same entry. Adopting term 2 starts a term write.
    let mut out = Out::default();
    node.handle(3, RaftMsg::Append { term: 2, prev_index: 2, prev_term: 1, entries: vec![gc_entry(3, 1)], commit: 0, seq: 1 }, 30, &mut out);
    node.flush(&mut out);
    assert!(out.msgs.is_empty(), "everything waits for the term write: {:?}", out.msgs);
    let term_write = newest(&disk);
    assert!(term_write > entry_sync);

    // The disk finishes the older log sync first. Entry 3 is now durable, but term 2 is not.
    disk.complete(entry_sync);
    node.on_synced(entry_sync, 0, &mut out);
    assert!(out.msgs.is_empty(), "term 2 was revealed before it was on disk: {:?}", out.msgs);

    disk.complete(term_write);
    node.on_synced(term_write, 0, &mut out);
    assert!(out.msgs.iter().any(|(to, m)| *to == 3 && matches!(m, RaftMsg::AppendResp { term: 2, success: true, match_index: 3, .. })), "{:?}", out.msgs);
}

/// Leadership transfer: the leader names its successor, which is elected at once, without anyone
/// waiting for a timeout and without losing anything that was committed.
#[test]
fn leadership_is_handed_over_without_waiting_for_a_timeout() {
    for seed in 0..10 {
        let mut sim = Sim::new(3, 300 + seed);
        let old = sim.wait_leader();
        let mut sent = Vec::new();
        for _ in 0..10 {
            sent.push(sim.propose(old).unwrap());
            sim.run(2);
        }
        sim.run(100);
        let target = (1..=3).find(|n| *n != old).unwrap();
        let (term, elections, at) = (sim.nodes[&old].term(), sim.elections, sim.now);

        let mut out = Out::default();
        let now = sim.now;
        sim.nodes.get_mut(&old).unwrap().transfer_leadership(target, now, &mut out).unwrap();
        sim.absorb(old, out);
        assert!(sim.propose(old).is_none(), "nothing new is accepted while the transfer is under way");
        while !sim.nodes[&target].is_leader() {
            sim.step();
            assert!(sim.now < at + 40, "seed {seed}: the target is elected within a few message delays, far inside the 150 ms timeout");
        }
        assert_eq!(sim.nodes[&target].term(), term + 1, "seed {seed}: one new term");
        assert_eq!(sim.elections, elections + 1, "seed {seed}: one election, started by the target");
        sim.run(200);
        assert_eq!(sim.leader(), Some(target), "seed {seed}");
        assert!(!sim.nodes[&old].is_leader());
        // The new leader works, and nothing committed before was lost.
        sent.push(sim.propose(target).unwrap());
        sim.run(100);
        for id in 1..=3 {
            assert_eq!(sim.values(id), sent, "seed {seed}: node {id}");
        }
    }
}

/// A transfer to a peer that does not answer is given up, and the leader serves again.
#[test]
fn a_transfer_to_an_unreachable_peer_is_abandoned() {
    let mut sim = Sim::new(3, 77);
    let l = sim.wait_leader();
    sim.run(50);
    let target = (1..=3).find(|n| *n != l).unwrap();
    sim.silent.insert(target);
    let mut out = Out::default();
    let now = sim.now;
    sim.nodes.get_mut(&l).unwrap().transfer_leadership(target, now, &mut out).unwrap();
    sim.absorb(l, out);
    assert!(sim.propose(l).is_none());
    sim.run(350);
    assert!(sim.nodes[&l].is_leader() && !sim.nodes[&l].transferring(), "the leader gave the transfer up");
    assert!(sim.propose(l).is_some(), "and accepts commands again");
    // A follower cannot hand over what it does not hold.
    let f = (1..=3).find(|n| *n != l && *n != target).unwrap();
    let mut out = Out::default();
    assert!(sim.nodes.get_mut(&f).unwrap().transfer_leadership(l, now, &mut out).is_err());
}

/// Enumerate all 2^6 directed link graphs, both disk models and all pre-vote /
/// check-quorum combinations. Safety is checked at every virtual millisecond;
/// liveness is required only once the network is healed. No NIC faults implied.
#[test]
fn every_directed_partition_graph_preserves_raft_safety_and_heals() {
    let edges = [(1, 2), (1, 3), (2, 1), (2, 3), (3, 1), (3, 2)];
    for async_disk in [false, true] {
        for flags in 0..4 {
            for mask in 0..64u64 {
                let mut sim = Sim::with_disks(3, 80_000 + mask + flags * 64, async_disk);
                sim.pre_vote = flags & 1 != 0;
                sim.check_quorum = flags & 2 != 0;
                for node in sim.nodes.values_mut() {
                    node.cfg.pre_vote = sim.pre_vote;
                    node.cfg.check_quorum = sim.check_quorum;
                }
                let leader = sim.wait_leader();
                let first = sim.propose(leader).unwrap();
                sim.run(300);
                assert!(sim.values(leader).contains(&first));
                for id in 1..=3 {
                    sim.snapshot_node(id);
                }
                for (bit, edge) in edges.iter().enumerate() {
                    if mask & (1 << bit) != 0 {
                        sim.blocked.insert(*edge);
                    }
                }
                sim.max_delay = 40;
                sim.max_sync_delay = 60;
                for round in 0..30 {
                    for id in 1..=3 {
                        sim.propose(id);
                    }
                    if round == 10 {
                        sim.restart(1 + (mask % 3) as u8);
                    }
                    sim.run(35);
                }
                // Crash the whole cluster after some cut schedules; only synced writes survive.
                if mask % 4 == 0 {
                    for id in 1..=3 {
                        sim.restart(id);
                    }
                }
                sim.blocked.clear();
                sim.max_delay = 3;
                sim.max_sync_delay = 5;
                // With check-quorum disabled a stale leader can remain until it hears
                // the healed network. A locally accepted proposal is not a commit.
                sim.run(2_000);
                let leader = sim.wait_leader();
                let marker = sim.propose(leader).unwrap();
                sim.run(3_000);
                for id in 1..=3 {
                    let values = sim.values(id);
                    assert!(values.contains(&first), "durable prefix lost: mask {mask}, flags {flags}, async {async_disk}");
                    assert!(values.contains(&marker), "no post-heal progress: mask {mask}, flags {flags}, async {async_disk}");
                    assert_eq!(values, sim.values(leader));
                }
            }
        }
    }
}
