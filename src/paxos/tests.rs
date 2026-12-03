//! The shared log under hand-fed messages and under a simulated network: virtual time, message
//! delay, loss, duplication, silent peers, restarts and disks that lose unsynced writes.

use std::collections::{HashMap, HashSet};

use super::storage::MemStorage;
use super::*;
use crate::types::{CmdKind, Command};
use crate::util::SplitMix64;

fn b(round: u64, node: NodeId) -> Ballot {
    Ballot { round, node }
}

fn v(x: u64) -> Value {
    vec![Command { origin: 9, seq: x, ts_ms: 0, kind: CmdKind::Gc { before_ms: x } }]
}

fn peers_of(id: NodeId) -> Vec<NodeId> {
    (1..=3).filter(|p| *p != id).collect()
}

/// Start node `id` on `disk` and tell it that the cluster is new, so an empty disk may vote.
fn boot(disk: &MemStorage, id: NodeId) -> Paxos {
    let mut node = Paxos::new(PaxosConfig::new(id, peers_of(id)), Box::new(disk.clone()), 1, 9).0;
    let mut out = Out::default();
    let other = peers_of(id)[0];
    node.handle(other, PaxosMsg::Alive { chosen_upto: 0, applied: 0, max_slot: 0, max_round: 0, ready: true }, 1, &mut out);
    node.tick(1, &mut out);
    node.flush(&mut out);
    // The rounds it may propose with are on the disk (design log D171).
    if !disk.pending_tickets().is_empty() {
        sync_newest(disk, &mut node);
    }
    node
}

/// Hand one message to a node and flush; return what it sent.
fn feed(node: &mut Paxos, from: NodeId, msg: PaxosMsg, now: u64) -> Vec<(NodeId, PaxosMsg)> {
    let mut out = Out::default();
    node.handle(from, msg, now, &mut out);
    node.flush(&mut out);
    out.msgs
}

/// The disk finishes its newest sync request and the node is told.
fn sync_newest(disk: &MemStorage, node: &mut Paxos) -> Vec<(NodeId, PaxosMsg)> {
    let t = disk.pending_tickets().into_iter().max().expect("a sync was requested");
    disk.complete(t);
    let mut out = Out::default();
    node.on_synced(t, 0, &mut out);
    node.flush(&mut out);
    out.msgs
}

fn promised(msgs: &[(NodeId, PaxosMsg)], to: NodeId) -> Option<(Ballot, Option<(Ballot, Value)>)> {
    msgs.iter().find_map(|(n, m)| match m {
        PaxosMsg::Promise { ballot, accepted, .. } if *n == to => Some((*ballot, accepted.clone())),
        _ => None,
    })
}

fn accepted(msgs: &[(NodeId, PaxosMsg)], to: NodeId) -> Option<Ballot> {
    msgs.iter().find_map(|(n, m)| match m {
        PaxosMsg::Accepted { ballot, .. } if *n == to => Some(*ballot),
        _ => None,
    })
}

fn rejected(msgs: &[(NodeId, PaxosMsg)], to: NodeId) -> Option<Ballot> {
    msgs.iter().find_map(|(n, m)| match m {
        PaxosMsg::Reject { highest, .. } if *n == to => Some(*highest),
        _ => None,
    })
}

#[test]
fn a_lower_ballot_is_rejected_after_a_promise() {
    let disk = MemStorage::new();
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(5, 2) }, 10);
    assert_eq!(promised(&msgs, 2), Some((b(5, 2), None)));
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 1, ballot: b(4, 3) }, 11);
    assert_eq!(promised(&msgs, 3), None, "a promise to a lower ballot breaks the earlier promise");
    assert_eq!(rejected(&msgs, 3), Some(b(5, 2)));
    // Another slot is independent.
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 2, ballot: b(4, 3) }, 12);
    assert_eq!(promised(&msgs, 3), Some((b(4, 3), None)));
}

#[test]
fn an_accept_below_the_promise_is_rejected() {
    let disk = MemStorage::new();
    let mut n = boot(&disk, 1);
    feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(5, 2) }, 10);
    let msgs = feed(&mut n, 3, PaxosMsg::Accept { slot: 1, ballot: b(4, 3), value: v(1) }, 11);
    assert_eq!(accepted(&msgs, 3), None);
    assert_eq!(rejected(&msgs, 3), Some(b(5, 2)));
    let msgs = feed(&mut n, 2, PaxosMsg::Accept { slot: 1, ballot: b(5, 2), value: v(2) }, 12);
    assert_eq!(accepted(&msgs, 2), Some(b(5, 2)));
    // What was accepted is reported to the next proposer.
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 1, ballot: b(6, 3) }, 13);
    assert_eq!(promised(&msgs, 3), Some((b(6, 3), Some((b(5, 2), v(2))))));
}

/// A promise must not be revealed before it is on disk. If it were, a node could promise, lose
/// power, forget the promise, and accept a value the promise had ruled out.
#[test]
fn a_promise_is_not_revealed_before_it_is_durable() {
    let disk = MemStorage::new_async();
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(5, 2) }, 10);
    assert_eq!(promised(&msgs, 2), None, "the promise is held while its write is in flight");
    assert!(!disk.pending_tickets().is_empty(), "a sync was requested");

    // Power loss before the write completes: the promise never happened, so a lower ballot may have it.
    disk.crash();
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 1, ballot: b(4, 3) }, 20);
    assert_eq!(promised(&msgs, 3), None);
    let msgs = sync_newest(&disk, &mut n);
    assert_eq!(promised(&msgs, 3), Some((b(4, 3), None)), "released once the disk confirms");

    // That promise survives a restart.
    disk.crash();
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(3, 2) }, 30);
    assert_eq!(rejected(&msgs, 2), Some(b(4, 3)));
}

#[test]
fn an_accepted_is_not_revealed_before_it_is_durable() {
    let disk = MemStorage::new_async();
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 2, PaxosMsg::Accept { slot: 1, ballot: b(5, 2), value: v(7) }, 10);
    assert_eq!(accepted(&msgs, 2), None, "held while the write is in flight");
    disk.crash();
    let mut n = boot(&disk, 1);
    feed(&mut n, 3, PaxosMsg::Prepare { slot: 1, ballot: b(6, 3) }, 20);
    let msgs = sync_newest(&disk, &mut n);
    assert_eq!(promised(&msgs, 3), Some((b(6, 3), None)), "the lost accept was never revealed, so it may be forgotten");

    let msgs = feed(&mut n, 3, PaxosMsg::Accept { slot: 1, ballot: b(6, 3), value: v(8) }, 30);
    assert_eq!(accepted(&msgs, 3), None);
    let msgs = sync_newest(&disk, &mut n);
    assert_eq!(accepted(&msgs, 3), Some(b(6, 3)));
    disk.crash();
    let mut n = boot(&disk, 1);
    feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(9, 2) }, 40);
    let msgs = sync_newest(&disk, &mut n);
    assert_eq!(promised(&msgs, 2), Some((b(9, 2), Some((b(6, 3), v(8))))), "a revealed accept survives power loss");
}

#[test]
fn restart_keeps_promises_and_accepted_values() {
    let disk = MemStorage::new();
    let mut n = boot(&disk, 1);
    feed(&mut n, 2, PaxosMsg::Prepare { slot: 1, ballot: b(5, 2) }, 10);
    feed(&mut n, 2, PaxosMsg::Accept { slot: 2, ballot: b(5, 2), value: v(3) }, 11);
    let mut n = boot(&disk, 1);
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 1, ballot: b(4, 3) }, 20);
    assert_eq!(rejected(&msgs, 3), Some(b(5, 2)));
    let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 2, ballot: b(6, 3) }, 21);
    assert_eq!(promised(&msgs, 3), Some((b(6, 3), Some((b(5, 2), v(3))))));
}

// ---------------------------------------------------------------------------
// Proposer and learner, hand-fed
// ---------------------------------------------------------------------------

/// A ballot carries one value for ever. A proposer does not wait for its own disk before it asks the others,
/// so after a power loss it may know nothing of a ballot that the others have promised, and that carried a value:
/// it must not use it again for another one.
#[test]
fn a_ballot_is_not_used_again_after_a_power_loss() {
    let disk = MemStorage::new_async();
    let mut ballots = Vec::new();
    for x in 500..504 {
        let mut n = boot(&disk, 1);
        assert!(n.propose(Command { origin: 1, seq: x, ts_ms: 0, kind: CmdKind::Gc { before_ms: x } }));
        let mut out = Out::default();
        n.flush(&mut out);
        let ballot = out.msgs.iter().find_map(|(_, m)| if let PaxosMsg::Prepare { slot: 1, ballot } = m { Some(*ballot) } else { None });
        let ballot = ballot.expect("phase 1 for slot 1");
        // The other two promise and phase 2 starts; nothing of it is on this node's disk.
        feed(&mut n, 2, PaxosMsg::Promise { slot: 1, ballot, accepted: None }, 10);
        let msgs = feed(&mut n, 3, PaxosMsg::Promise { slot: 1, ballot, accepted: None }, 11);
        assert!(msgs.iter().any(|(_, m)| matches!(m, PaxosMsg::Accept { value, .. } if value[0].seq == x)), "a value went out under the ballot");
        ballots.push(ballot);
        disk.crash();
    }
    assert!(ballots.windows(2).all(|w| w[0] < w[1]), "a ballot was used for two values: {ballots:?}");
}

#[test]
fn a_snapshot_keeps_the_reserved_rounds() {
    let disk = MemStorage::new();
    let mut rounds = Vec::new();
    for slot in 1..=2 {
        let mut n = boot(&disk, 1);
        let mut out = Out::default();
        n.propose(Command { origin: 1, seq: slot, ts_ms: 0, kind: CmdKind::Gc { before_ms: slot } });
        n.flush(&mut out);
        let ballot = out.msgs.iter().find_map(|(_, m)| if let PaxosMsg::Prepare { ballot, .. } = m { Some(*ballot) } else { None });
        rounds.push(ballot.expect("phase 1").round);
        feed(&mut n, 2, PaxosMsg::Chosen { slot, ballot: b(1, 2), value: Some(v(slot)) }, 10);
        n.compact(slot, vec![]);
        n.flush(&mut Out::default());
    }
    assert!(rounds[0] < rounds[1], "{rounds:?}");
}

/// A node that has lost its disk waits before it votes again. What it learns meanwhile is on the new disk, so after a
/// restart in that time the disk is not empty any more: it must remember all the same that it forgot.
#[test]
fn a_lost_disk_is_remembered_over_a_restart() {
    let peers_at = |upto| PaxosMsg::Alive { chosen_upto: upto, applied: upto, max_slot: upto, max_round: 7, ready: true };
    for learn_first in [false, true] {
        let disk = MemStorage::new();
        // It starts, and stops again before it hears anyone: the rounds it reserved make no difference.
        let mut n = Paxos::new(PaxosConfig::new(1, peers_of(1)), Box::new(disk.clone()), 1, 9).0;
        n.tick(2, &mut Out::default());
        n.flush(&mut Out::default());
        drop(n);
        for boot in 0..3 {
            let mut n = Paxos::new(PaxosConfig::new(1, peers_of(1)), Box::new(disk.clone()), 1, 9).0;
            if !learn_first {
                feed(&mut n, 2, peers_at(3), 5);
            }
            feed(&mut n, 2, PaxosMsg::Slots { first: 1, values: vec![v(1), v(2), v(3)] }, 6);
            let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 9, ballot: b(5, 3) }, 10);
            assert_eq!(promised(&msgs, 3), None, "boot {boot}: it may have promised something else before it lost its disk");
            assert!(n.amnesic(), "boot {boot}");
            if boot == 1 {
                n.compact(3, vec![]);
            }
        }
        // Heard from both, caught up, and the wait is over: it votes, and after a restart too.
        let mut n = Paxos::new(PaxosConfig::new(1, peers_of(1)), Box::new(disk.clone()), 1, 9).0;
        for (from, at) in [(2, 20), (3, 21)] {
            feed(&mut n, from, peers_at(3), at);
        }
        for now in [30, 2_500] {
            n.tick(now, &mut Out::default());
        }
        assert!(!n.amnesic());
        drop(n);
        let mut n = Paxos::new(PaxosConfig::new(1, peers_of(1)), Box::new(disk.clone()), 1, 9).0;
        let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 9, ballot: b(5, 3) }, 2_600);
        assert!(rejected(&msgs, 3).is_some(), "from before the loss");
        let msgs = feed(&mut n, 3, PaxosMsg::Prepare { slot: 9, ballot: b(900, 3) }, 2_601);
        assert!(promised(&msgs, 3).is_some());
    }
}

#[test]
fn no_ballot_is_used_before_its_round_is_reserved_on_the_disk() {
    let disk = MemStorage::new_async();
    let mut n = Paxos::new(PaxosConfig::new(1, peers_of(1)), Box::new(disk.clone()), 1, 9).0;
    feed(&mut n, 2, PaxosMsg::Alive { chosen_upto: 0, applied: 0, max_slot: 0, max_round: 0, ready: true }, 1);
    n.propose(Command { origin: 1, seq: 1, ts_ms: 0, kind: CmdKind::Gc { before_ms: 1 } });
    let prepares = |out: &Out| out.msgs.iter().filter(|(_, m)| matches!(m, PaxosMsg::Prepare { .. })).count();
    let mut out = Out::default();
    for now in 2..100 {
        n.tick(now, &mut out);
        n.flush(&mut out);
    }
    assert_eq!((prepares(&out), n.queued()), (0, 1), "the disk has not confirmed the block of rounds");
    out.msgs = sync_newest(&disk, &mut n);
    n.tick(100, &mut out);
    n.flush(&mut out);
    assert_eq!((prepares(&out), n.queued()), (2, 0), "and now it has");
}

/// With a promise that reports an accepted value, the proposer must propose that value (it may
/// already be chosen), and its own batch goes back to the queue.
#[test]
fn the_highest_accepted_value_is_adopted() {
    // A slow disk holds back the node's promise to itself, so the majority is nodes 2 and 3.
    let disk = MemStorage::new_async();
    let mut n = boot(&disk, 1);
    assert!(n.propose(Command { origin: 1, seq: 500, ts_ms: 0, kind: CmdKind::Gc { before_ms: 500 } }));
    let mut out = Out::default();
    n.flush(&mut out);
    let ballot = out
        .msgs
        .iter()
        .find_map(|(to, m)| match m {
            PaxosMsg::Prepare { slot: 1, ballot } if *to == 3 => Some(*ballot),
            _ => None,
        })
        .expect("phase 1 for slot 1 went to node 3");
    assert_eq!(n.queued(), 0, "the batch is in flight");
    let older = Some((b(0, 2), v(66)));
    let newer = Some((b(0, 3), v(77)));
    let mut msgs = feed(&mut n, 2, PaxosMsg::Promise { slot: 1, ballot, accepted: older }, 10);
    msgs.extend(feed(&mut n, 3, PaxosMsg::Promise { slot: 1, ballot, accepted: newer }, 11));
    let proposed: Vec<&Value> = msgs
        .iter()
        .filter_map(|(_, m)| match m {
            PaxosMsg::Accept { slot: 1, value, .. } => Some(value),
            _ => None,
        })
        .collect();
    assert!(!proposed.is_empty(), "phase 2 started: {msgs:?}");
    assert!(proposed.iter().all(|x| **x == v(77)), "the value accepted at the highest ballot is proposed: {proposed:?}");
    assert_eq!(n.queued(), 1, "the node's own command waits for another slot");
}

/// A proposer that gave way to an accepted value has no batch of its own left for that slot. If
/// a later round finds no accepted value, it must still propose something: an empty slot would
/// be applied as nothing and leave the state machine's index behind the log's.
#[test]
fn a_proposer_that_gave_way_never_proposes_an_empty_slot() {
    let disk = MemStorage::new_async();
    let mut n = boot(&disk, 1);
    assert!(n.propose(Command { origin: 1, seq: 500, ts_ms: 0, kind: CmdKind::Gc { before_ms: 500 } }));
    let mut out = Out::default();
    n.flush(&mut out);
    let prepared = |msgs: &[(NodeId, PaxosMsg)]| {
        msgs.iter().find_map(|(to, m)| match m {
            PaxosMsg::Prepare { slot: 1, ballot } if *to == 3 => Some(*ballot),
            _ => None,
        })
    };
    let ballot = prepared(&out.msgs).expect("phase 1");
    feed(&mut n, 2, PaxosMsg::Promise { slot: 1, ballot, accepted: Some((b(0, 2), v(66))) }, 10);
    feed(&mut n, 3, PaxosMsg::Promise { slot: 1, ballot, accepted: None }, 11);
    // Phase 2 for the adopted value is rejected; after the pause, phase 1 again.
    feed(&mut n, 2, PaxosMsg::Reject { slot: 1, ballot, highest: b(ballot.round, 3) }, 12);
    let mut out = Out::default();
    n.tick(1_000, &mut out);
    n.flush(&mut out);
    let again = prepared(&out.msgs).expect("phase 1 retried");
    let mut msgs = feed(&mut n, 2, PaxosMsg::Promise { slot: 1, ballot: again, accepted: None }, 1_001);
    msgs.extend(feed(&mut n, 3, PaxosMsg::Promise { slot: 1, ballot: again, accepted: None }, 1_002));
    let proposed: Vec<&Value> = msgs
        .iter()
        .filter_map(|(_, m)| match m {
            PaxosMsg::Accept { slot: 1, value, .. } => Some(value),
            _ => None,
        })
        .collect();
    assert!(!proposed.is_empty(), "phase 2 started: {msgs:?}");
    assert!(proposed.iter().all(|x| !x.is_empty()), "an empty slot was proposed");
}

// ---------------------------------------------------------------------------
// The simulated network
// ---------------------------------------------------------------------------

type DropRule = Box<dyn Fn(NodeId, NodeId, &PaxosMsg) -> bool>;

struct Sim {
    now: u64,
    rng: SplitMix64,
    nodes: BTreeMap<NodeId, Paxos>,
    disks: BTreeMap<NodeId, MemStorage>,
    /// Messages in flight: `(deliver_at, from, to, msg)`.
    wire: Vec<(u64, NodeId, NodeId, PaxosMsg)>,
    /// What each node has applied: `(slot, value)` per command; a no-op is value 0.
    applied: BTreeMap<NodeId, Vec<(Slot, u64)>>,
    /// The order every node must agree on (property 2), grown as nodes apply.
    canon: Vec<(Slot, u64)>,
    /// One value per slot over all nodes (property 1).
    chosen: HashMap<Slot, Value>,
    silent: HashSet<NodeId>,
    blocked: HashSet<(NodeId, NodeId)>,
    drop_rate: f64,
    dup_rate: f64,
    /// Every message takes `min_delay` ms, and up to `max_delay` more.
    min_delay: u64,
    max_delay: u64,
    /// Share of the messages that take `stall` ms more: what TCP makes of a lost packet.
    stalls: (f64, u64),
    keep_tail: u64,
    async_disk: bool,
    /// Pending disk sync completions: `(deliver_at, node, ticket)`.
    syncs: Vec<(u64, NodeId, u64)>,
    scheduled: BTreeMap<NodeId, u64>,
    max_sync_delay: u64,
    /// This node's disk takes `.1` ms more.
    slow_disk: Option<(NodeId, u64)>,
    next_value: u64,
    /// Extra losses chosen by a test: `(from, to, msg) -> drop?`.
    rule: Option<DropRule>,
    /// Messages sent that match a test's predicate.
    count: Option<(fn(NodeId, NodeId, &PaxosMsg) -> bool, u64)>,
}

fn encode(log: &[(Slot, u64)]) -> Vec<u8> {
    bincode::serialize(log).unwrap()
}
fn decode(data: &[u8]) -> Vec<(Slot, u64)> {
    bincode::deserialize(data).unwrap()
}

impl Sim {
    fn new(seed: u64) -> Self {
        Self::with_disks(seed, false)
    }

    fn with_disks(seed: u64, async_disk: bool) -> Self {
        let mut s = Sim {
            now: 1,
            rng: SplitMix64::new(seed),
            nodes: BTreeMap::new(),
            disks: BTreeMap::new(),
            wire: Vec::new(),
            applied: BTreeMap::new(),
            canon: Vec::new(),
            chosen: HashMap::new(),
            silent: HashSet::new(),
            blocked: HashSet::new(),
            drop_rate: 0.0,
            dup_rate: 0.0,
            min_delay: 0,
            max_delay: 3,
            stalls: (0.0, 0),
            keep_tail: 5,
            async_disk,
            syncs: Vec::new(),
            scheduled: BTreeMap::new(),
            max_sync_delay: 5,
            slow_disk: None,
            next_value: 1,
            rule: None,
            count: None,
        };
        for id in 1..=3 {
            s.disks.insert(id, if async_disk { MemStorage::new_async() } else { MemStorage::new() });
            s.applied.insert(id, Vec::new());
        }
        for id in 1..=3 {
            s.start(id);
        }
        s
    }

    fn start(&mut self, id: NodeId) {
        let mut cfg = PaxosConfig::new(id, peers_of(id));
        cfg.keep_tail = self.keep_tail;
        cfg.max_batch = 8;
        let seed = self.rng.next_u64();
        let (node, restore) = Paxos::new(cfg, Box::new(self.disks[&id].clone()), self.now, seed);
        let log = match restore {
            Some((_, data)) => decode(&data),
            None => Vec::new(),
        };
        self.check_restored(&log);
        self.applied.insert(id, log);
        self.nodes.insert(id, node);
        self.absorb(id, Out::default());
    }

    /// Power loss and restart: whatever the disk had not synced is gone.
    fn restart(&mut self, id: NodeId) {
        self.nodes.remove(&id);
        self.wire.retain(|m| m.2 != id);
        self.syncs.retain(|m| m.1 != id);
        self.scheduled.insert(id, 0);
        self.disks[&id].crash();
        self.start(id);
    }

    /// The node comes back with an empty disk.
    fn wipe(&mut self, id: NodeId) {
        self.nodes.remove(&id);
        self.wire.retain(|m| m.2 != id);
        self.syncs.retain(|m| m.1 != id);
        self.scheduled.insert(id, 0);
        self.disks.insert(id, if self.async_disk { MemStorage::new_async() } else { MemStorage::new() });
        self.start(id);
    }

    fn check_restored(&self, log: &[(Slot, u64)]) {
        let n = log.len().min(self.canon.len());
        assert_eq!(&log[..n], &self.canon[..n], "a restored state differs from what the others applied");
    }

    fn absorb(&mut self, id: NodeId, mut out: Out) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.flush(&mut out);
        let learned = std::mem::take(&mut node.learned);
        for (slot, value) in learned {
            match self.chosen.get(&slot) {
                Some(other) => assert_eq!(other, &value, "slot {slot} chosen with two values (node {id})"),
                None => {
                    self.chosen.insert(slot, value);
                }
            }
        }
        let seen = self.scheduled.entry(id).or_insert(0);
        for t in self.disks[&id].pending_tickets() {
            if t > *seen {
                *seen = t;
                let slow = self.slow_disk.filter(|d| d.0 == id).map_or(0, |d| d.1);
                self.syncs.push((self.now + slow + self.rng.below(self.max_sync_delay + 1), id, t));
            }
        }
        for a in out.applies {
            match a {
                Apply::Entry(e) => {
                    let x = match e.cmd.kind {
                        CmdKind::Gc { before_ms } => before_ms,
                        _ => 0,
                    };
                    let log = self.applied.get_mut(&id).unwrap();
                    if let Some(last) = log.last() {
                        assert!(e.index >= last.0, "node {id} applied slot {} after {}", e.index, last.0);
                    }
                    log.push((e.index, x));
                    let i = log.len() - 1;
                    if i < self.canon.len() {
                        assert_eq!(self.canon[i], (e.index, x), "node {id} applied something else at position {i}");
                    } else {
                        self.canon.push((e.index, x));
                    }
                }
                Apply::Snapshot(_, data) => {
                    let log = decode(&data);
                    self.check_restored(&log);
                    self.applied.insert(id, log);
                }
            }
        }
        for (to, msg) in out.msgs {
            if let Some((pred, n)) = self.count.as_mut() {
                if pred(id, to, &msg) {
                    *n += 1;
                }
            }
            if self.silent.contains(&id) || self.rng.next_f64() < self.drop_rate {
                continue;
            }
            if self.rule.as_ref().map_or(false, |r| r(id, to, &msg)) {
                continue;
            }
            let copies = if self.rng.next_f64() < self.dup_rate { 2 } else { 1 };
            for _ in 0..copies {
                let stall = if self.stalls.0 > 0.0 && self.rng.next_f64() < self.stalls.0 { self.stalls.1 } else { 0 };
                let at = self.now + 1 + self.min_delay + self.rng.below(self.max_delay) + stall;
                self.wire.push((at, id, to, msg.clone()));
            }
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
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.step();
        }
    }

    /// Node `id` asks for a new, unique value to be put into the log.
    fn propose(&mut self, id: NodeId) -> u64 {
        let x = self.next_value;
        self.next_value += 1;
        let cmd = Command { origin: id, seq: x, ts_ms: 0, kind: CmdKind::Gc { before_ms: x } };
        assert!(self.nodes.get_mut(&id).unwrap().propose(cmd));
        self.absorb(id, Out::default());
        x
    }

    /// Values node `id` has applied, without no-ops.
    fn values(&self, id: NodeId) -> Vec<u64> {
        self.applied[&id].iter().map(|x| x.1).filter(|x| *x != 0).collect()
    }

    fn snapshot_node(&mut self, id: NodeId) {
        let data = encode(&self.applied[&id]);
        let node = self.nodes.get_mut(&id).unwrap();
        let index = node.applied_index();
        node.compact(index, data);
        self.absorb(id, Out::default());
    }

    fn lost(&self) -> u64 {
        self.nodes.values().map(|n| n.counters().slots_lost).sum()
    }
}

fn sorted(mut v: Vec<u64>) -> Vec<u64> {
    v.sort_unstable();
    v
}

#[test]
fn one_proposer_chooses_in_order() {
    let mut sim = Sim::new(7);
    let mut sent = Vec::new();
    for _ in 0..50 {
        sent.push(sim.propose(1));
        sim.run(2);
    }
    sim.run(300);
    for id in 1..=3 {
        assert_eq!(sim.values(id), sent, "node {id}");
    }
}

#[test]
fn three_proposers_at_once_collide_safely() {
    let mut lost = 0;
    for seed in 0..20 {
        let mut sim = Sim::new(100 + seed);
        let mut sent = Vec::new();
        for _ in 0..20 {
            for id in 1..=3 {
                sent.push(sim.propose(id));
            }
        }
        sim.run(3_000);
        for id in 1..=3 {
            assert_eq!(sorted(sim.values(id)), sorted(sent.clone()), "seed {seed}: node {id} applied each value exactly once");
        }
        lost += sim.lost();
    }
    assert!(lost > 0, "proposers that start together collide on the same slot");
}

#[test]
fn three_proposers_keep_proposing_and_every_value_is_chosen_once() {
    let mut sim = Sim::new(5);
    let mut sent = Vec::new();
    for _ in 0..500 {
        for id in 1..=3 {
            sent.push(sim.propose(id));
        }
        sim.step();
    }
    sim.run(3_000);
    for id in 1..=3 {
        assert_eq!(sorted(sim.values(id)), sorted(sent.clone()), "node {id}");
    }
}

#[test]
fn one_silent_peer_does_not_stop_proposals() {
    let mut sim = Sim::new(9);
    sim.silent.insert(3);
    let mut sent = Vec::new();
    for _ in 0..20 {
        sent.push(sim.propose(1));
        sent.push(sim.propose(2));
        sim.run(3);
    }
    sim.run(1_000);
    for id in 1..=2 {
        assert_eq!(sorted(sim.values(id)), sorted(sent.clone()), "node {id}");
    }
}

#[test]
fn two_silent_peers_choose_nothing() {
    let mut sim = Sim::new(11);
    // Every peer has heard the others, so every acceptor votes, including node 1's own.
    sim.run(100);
    sim.silent.insert(2);
    sim.silent.insert(3);
    let x = sim.propose(1);
    sim.run(2_000);
    assert!(sim.values(1).is_empty(), "nothing is chosen without a majority");
    sim.silent.clear();
    sim.run(2_000);
    for id in 1..=3 {
        assert_eq!(sim.values(id), vec![x], "node {id}: chosen once the majority is back");
    }
}

/// Run until node `id` has accepted a value for `slot`.
fn until_accepted(sim: &mut Sim, id: NodeId, slot: Slot) {
    for _ in 0..1_000 {
        if sim.nodes[&id].acceptors.get(&slot).map_or(false, |a| a.accepted.is_some()) {
            return;
        }
        sim.step();
    }
    panic!("node {id} never accepted a value for slot {slot}");
}

/// Node 3 gets a value accepted by node 2 for slot 1 and dies before it learns the outcome.
/// Node 1 then fills slot 1 and must finish node 3's value: it may have been chosen.
#[test]
fn a_gap_left_by_a_dead_proposer_is_filled_with_its_accepted_value() {
    for seed in 0..10 {
        let mut sim = Sim::new(200 + seed);
        sim.rule = Some(Box::new(|from, to, m| from == 3 && to == 1 && matches!(m, PaxosMsg::Accept { .. }) || to == 3 && matches!(m, PaxosMsg::Accepted { .. })));
        let x = sim.propose(3);
        until_accepted(&mut sim, 2, 1);
        sim.run(5);
        sim.silent.insert(3);
        sim.rule = None;
        let y = sim.propose(1);
        sim.run(1_500);
        for id in 1..=2 {
            assert_eq!(sim.values(id), vec![x, y], "seed {seed}: node {id} finished the dead proposer's value in slot 1");
        }
        assert!(sim.nodes.values().map(|n| n.counters().gap_fills).sum::<u64>() >= 1, "seed {seed}");
    }
}

/// The dead proposer's value reached no other acceptor, so it cannot have been chosen: the gap
/// is filled with a no-op.
#[test]
fn a_gap_with_no_accepted_value_is_filled_with_a_noop() {
    for seed in 0..10 {
        let mut sim = Sim::new(300 + seed);
        sim.rule = Some(Box::new(|from, _, m| from == 3 && matches!(m, PaxosMsg::Accept { .. })));
        sim.propose(3);
        until_accepted(&mut sim, 3, 1);
        // Let node 3's messages arrive, so node 1 knows slot 1 is taken.
        sim.run(5);
        sim.silent.insert(3);
        sim.rule = None;
        let y = sim.propose(1);
        sim.run(1_500);
        for id in 1..=2 {
            assert_eq!(sim.applied[&id], vec![(1, 0), (2, y)], "seed {seed}: node {id}");
        }
    }
}

// ---------------------------------------------------------------------------
// Catch-up, compaction and snapshots
// ---------------------------------------------------------------------------

/// A slot whose `Chosen` message was lost is fetched from a peer that has it; nobody has to run
/// Paxos on it again.
#[test]
fn a_gap_fill_waits_for_a_lost_chosen_message() {
    let mut sim = Sim::new(17);
    sim.rule = Some(Box::new(|_, to, m| to == 2 && matches!(m, PaxosMsg::Chosen { slot: 1, .. })));
    let x = sim.propose(1);
    sim.run(10);
    let y = sim.propose(1);
    sim.run(1_000);
    assert_eq!(sim.values(2), vec![x, y]);
    assert_eq!(sim.nodes[&2].counters().gap_fills, 0, "the slot was fetched, not filled");
    assert!(sim.nodes[&2].counters().catchup_slots >= 1);
}

/// Silence node 3 and propose from nodes 1 and 2 until `n` slots are chosen.
fn fill_while_three_is_away(sim: &mut Sim, n: u64) -> Vec<u64> {
    sim.silent.insert(3);
    let mut sent = Vec::new();
    let mut i = 0;
    while sim.nodes[&1].chosen_upto() < n {
        assert!(i < 20 * n + 1_000, "slots are not being chosen");
        sent.push(sim.propose(1 + (i % 2) as NodeId));
        i += 1;
        sim.run(2);
    }
    sim.run(200);
    sent
}

#[test]
fn catch_up_after_1000_missed_slots_while_new_slots_are_chosen() {
    let mut sim = Sim::new(19);
    sim.keep_tail = 100_000;
    for id in 1..=3 {
        sim.nodes.get_mut(&id).unwrap().cfg.keep_tail = 100_000;
    }
    let mut sent = fill_while_three_is_away(&mut sim, 1_000);
    sim.silent.clear();
    for i in 0..200u64 {
        sent.push(sim.propose(1 + (i % 2) as NodeId));
        sim.run(2);
    }
    sim.run(2_000);
    assert_eq!(sorted(sim.values(1)), sorted(sent));
    assert_eq!(sim.values(3), sim.values(1));
    assert!(sim.nodes[&3].counters().catchup_slots >= 1_000, "{:?}", sim.nodes[&3].counters());
}

#[test]
fn a_peer_behind_the_compaction_point_gets_the_snapshot() {
    let mut sim = Sim::new(23);
    fill_while_three_is_away(&mut sim, 60);
    sim.snapshot_node(1);
    sim.snapshot_node(2);
    assert!(sim.nodes[&1].base_index() > 40, "the slots node 3 needs were compacted away");
    sim.silent.clear();
    sim.run(3_000);
    assert!(sim.nodes[&3].counters().catchup_snapshots >= 1);
    assert_eq!(sim.values(3), sim.values(1));
    assert!(sim.nodes[&3].snapshot_index() > 0);
    // It keeps working afterwards, including across a restart from that snapshot.
    let x = sim.propose(2);
    sim.run(200);
    sim.restart(3);
    sim.run(1_000);
    assert_eq!(sim.values(3).last(), Some(&x));
    assert_eq!(sim.values(3), sim.values(1));
}

/// A peer far behind is sent its backlog a few batches at a time, paced by its answers (D31).
#[test]
fn catch_up_is_paced() {
    let mut sim = Sim::new(29);
    fill_while_three_is_away(&mut sim, 400);
    sim.silent.clear();
    let mut most = 0;
    for _ in 0..3_000 {
        sim.step();
        let flying = sim.wire.iter().filter(|m| m.2 == 3 && matches!(m.3, PaxosMsg::Slots { .. })).count();
        most = most.max(flying);
    }
    assert!(most >= 1, "the backlog was sent as slot batches");
    assert!(most <= 2, "{most} batches were on the wire to one peer at once");
    assert_eq!(sim.values(3), sim.values(1));
}

/// Peers are always a few slots apart while slots are being chosen. That alone must not start
/// catch-up traffic.
#[test]
fn no_catch_up_traffic_without_loss() {
    let mut sim = Sim::new(31);
    sim.count = Some((|_, _, m| matches!(m, PaxosMsg::CatchUp { .. }), 0));
    for i in 0..1_000u64 {
        sim.propose(1 + (i % 3) as NodeId);
        sim.step();
    }
    sim.run(500);
    assert_eq!(sim.count.unwrap().1, 0, "catch-up requests on a healthy, lossless cluster");
    assert_eq!(sim.values(1).len(), 1_000);
}

#[test]
fn a_prepare_for_a_compacted_slot_is_answered_compacted() {
    let mut sim = Sim::new(37);
    let mut i = 0;
    while sim.nodes[&1].chosen_upto() < 30 {
        assert!(i < 3_000, "slots are not being chosen");
        sim.propose(1);
        i += 1;
        sim.run(2);
    }
    sim.run(100);
    sim.snapshot_node(1);
    let n = sim.nodes.get_mut(&1).unwrap();
    let (base, snap) = (n.base_index(), n.snapshot_index());
    assert!(base >= 1 && snap > base);
    let mut out = Out::default();
    n.handle(2, PaxosMsg::Prepare { slot: 1, ballot: b(99, 2) }, 10_000, &mut out);
    n.handle(2, PaxosMsg::Accept { slot: snap, ballot: b(99, 2), value: v(5) }, 10_000, &mut out);
    assert!(matches!(out.msgs[0], (2, PaxosMsg::Compacted { slot: 1, snapshot }) if snapshot == snap), "{:?}", out.msgs);
    assert!(matches!(&out.msgs[1], (2, PaxosMsg::Chosen { value: Some(_), .. })), "a slot still in the tail is answered with its value: {:?}", out.msgs);
}

// ---------------------------------------------------------------------------
// Readiness and the lost disk
// ---------------------------------------------------------------------------

/// A peer that returns is caught up only once it has applied what the first peer it hears from
/// had chosen; that peer and itself are a majority.
#[test]
fn a_returning_peer_is_not_caught_up_until_it_reaches_the_bookmark() {
    let mut sim = Sim::new(41);
    sim.run(100);
    fill_while_three_is_away(&mut sim, 200);
    sim.nodes.get_mut(&3).unwrap().rejoin();
    assert!(!sim.nodes[&3].caught_up(), "nothing heard since rejoining");
    sim.silent.clear();
    let mut at = None;
    for _ in 0..3_000 {
        sim.step();
        if sim.nodes[&3].caught_up() {
            at = Some(sim.nodes[&3].applied_index());
            break;
        }
    }
    let at = at.expect("node 3 caught up");
    assert!(at >= 200, "caught up at slot {at}, before reaching what its peers had chosen");
}

#[test]
fn three_empty_peers_vote_at_once() {
    let mut sim = Sim::new(43);
    // Proposed before anyone has heard a peer: the first try finds nobody voting yet, the retry
    // after the phase timeout succeeds. No 2 s lost-disk wait.
    let x = sim.propose(1);
    sim.run(500);
    for id in 1..=3 {
        assert_eq!(sim.values(id), vec![x], "node {id}");
        assert!(!sim.nodes[&id].amnesic());
    }
}

/// A node whose disk was lost may have promised or accepted something it no longer remembers.
/// It must not vote until it has caught up from both peers and waited; after that it refuses
/// ballots from before the loss.
#[test]
fn a_lost_disk_does_not_vote_until_caught_up_from_both_and_waited() {
    let mut sim = Sim::new(47);
    let mut i = 0;
    while sim.nodes[&1].chosen_upto() < 100 {
        assert!(i < 3_000, "slots are not being chosen");
        sim.propose(1 + (i % 3) as NodeId);
        i += 1;
        sim.run(2);
    }
    sim.run(100);
    sim.silent.insert(2);
    sim.wipe(3);
    sim.count = Some((|from, _, m| from == 3 && matches!(m, PaxosMsg::Promise { .. } | PaxosMsg::Accepted { .. }), 0));
    let x = sim.propose(1);
    sim.run(1_000);
    assert!(sim.nodes[&3].amnesic(), "node 3 knows its disk was lost");
    assert!(!sim.values(1).contains(&x), "node 3 must not vote while it has heard from only one peer");
    assert_eq!(sim.count.unwrap().1, 0);

    sim.silent.clear();
    sim.run(1_000);
    assert!(sim.nodes[&3].amnesic(), "still waiting after catching up");
    assert_eq!(sim.count.unwrap().1, 0, "no vote during the wait");
    sim.run(1_500);
    assert!(!sim.nodes[&3].amnesic(), "votes again after the wait");
    // Node 3 now completes a majority with node 1.
    sim.silent.insert(2);
    let y = sim.propose(1);
    sim.run(500);
    assert!(sim.values(1).contains(&y));
    assert_eq!(sim.values(3), sim.values(1));
    // A ballot from before the loss is refused.
    let mut out = Out::default();
    let now = sim.now;
    sim.nodes.get_mut(&3).unwrap().handle(1, PaxosMsg::Prepare { slot: 100_000, ballot: b(1, 1) }, now, &mut out);
    assert!(matches!(out.msgs.as_slice(), [(1, PaxosMsg::Reject { .. })]), "{:?}", out.msgs);
}

#[test]
fn an_inactive_peer_votes_but_does_not_propose() {
    let mut sim = Sim::new(53);
    sim.run(100);
    sim.nodes.get_mut(&3).unwrap().set_active(false);
    let x = sim.propose(3);
    sim.silent.insert(2);
    let y = sim.propose(1);
    sim.run(500);
    assert_eq!(sim.values(1), vec![y], "node 3 voted for node 1's proposal but proposed nothing");
    assert_eq!(sim.nodes[&3].queued(), 1);
    sim.silent.clear();
    sim.nodes.get_mut(&3).unwrap().set_active(true);
    sim.run(500);
    assert_eq!(sim.values(1), vec![y, x]);
}

// ---------------------------------------------------------------------------
// Randomized safety
// ---------------------------------------------------------------------------

#[test]
fn safety_holds_under_loss_delay_duplication_and_churn() {
    churn(false, 0..200);
}

/// The same churn, but every restart is a power loss that drops unsynced writes. This fails if
/// a node ever reveals a promise or an accepted value before it is durable.
#[test]
fn safety_holds_with_slow_disks_and_power_loss() {
    churn(true, 1_000..1_200);
}

/// Loss, duplication, delay up to 25 ms, random silence, restarts and compaction, all three
/// peers proposing. The harness checks after every message that no slot is chosen with two
/// values and that every node's applied log is a prefix of the others'. After healing, all
/// converge to the same log, made only of proposed values.
fn churn(async_disk: bool, seeds: std::ops::Range<u64>) {
    let mut duplicates = 0;
    let mut applied = 0;
    let mut offered = 0;
    let mut slots = 0;
    for seed in seeds {
        let mut sim = Sim::with_disks(seed, async_disk);
        sim.drop_rate = 0.15;
        sim.dup_rate = 0.05;
        sim.max_delay = 25;
        sim.max_sync_delay = 15;
        let mut proposed = HashSet::new();
        for round in 0..150u64 {
            match sim.rng.below(40) {
                0 => {
                    sim.silent.clear();
                    let n = 1 + sim.rng.below(3) as NodeId;
                    sim.silent.insert(n);
                }
                1 | 2 => sim.silent.clear(),
                3 => {
                    let n = 1 + sim.rng.below(3) as NodeId;
                    sim.restart(n);
                }
                4 => {
                    let n = 1 + sim.rng.below(3) as NodeId;
                    if sim.nodes[&n].applied_index() > sim.nodes[&n].snapshot_index() {
                        sim.snapshot_node(n);
                    }
                }
                _ => {}
            }
            let n = 1 + sim.rng.below(3) as NodeId;
            proposed.insert(sim.propose(n));
            sim.run(5 + round % 7);
        }
        sim.silent.clear();
        sim.drop_rate = 0.0;
        sim.dup_rate = 0.0;
        sim.max_delay = 3;
        sim.max_sync_delay = 5;
        sim.run(5_000);
        let last = sim.nodes[&1].applied_index();
        for id in 1..=3 {
            assert_eq!(sim.nodes[&id].applied_index(), last, "seed {seed}: node {id} converges");
            assert_eq!(sim.values(id), sim.values(1), "seed {seed}: node {id}");
        }
        let values = sim.values(1);
        assert!(values.iter().all(|x| proposed.contains(x)), "seed {seed}: a value nobody proposed was applied");
        let unique: HashSet<u64> = values.iter().copied().collect();
        duplicates += values.len() - unique.len();
        applied += values.len();
        offered += proposed.len();
        slots += last;
    }
    eprintln!("churn: {applied} of {offered} proposed values applied in {slots} slots, {duplicates} duplicates");
    // Values are lost only with a restarting proposer's in-memory queue; most must get through.
    assert!(applied * 2 > offered, "only {applied} of {offered} proposed values were applied");
    // A command can end up in the log twice (a proposer that lost track of its slot); the state
    // machine makes that harmless. It must stay rare.
    assert!(duplicates * 100 <= applied, "{duplicates} duplicates among {applied} applied values");
}

/// Every answer comes later than `phase_timeout_ms` (a long link, or a short one whose packets get lost):
/// a proposal that raised its ballot at each timeout would never see an answer to the one it has.
#[test]
fn the_log_goes_on_when_a_round_trip_takes_longer_than_the_timeout() {
    for (min_delay, stalls, within) in [(150, (0.0, 0), 20_000), (300, (0.0, 0), 40_000), (1, (0.4, 350), 20_000), (20, (0.5, 900), 60_000)] {
        let mut sim = Sim::new(400 + min_delay);
        sim.run(100);
        sim.min_delay = min_delay;
        sim.stalls = stalls;
        let mut sent = Vec::new();
        // All three propose all the time, so they collide as well.
        for _ in 0..20 {
            for id in 1..=3 {
                sent.push(sim.propose(id));
            }
            sim.run(100);
        }
        sim.run(within);
        for id in 1..=3 {
            assert_eq!(sorted(sim.values(id)), sorted(sent.clone()), "delay {min_delay}, stalls {stalls:?}: node {id} after {within} ms");
        }
    }
}

/// The same `Accept` again (its sender had no answer in time) is answered again and not written again; another
/// value under the same ballot is.
#[test]
fn a_copy_of_an_accept_is_not_written_again() {
    let disk = MemStorage::new_async();
    let mut n = boot(&disk, 1);
    let accept = |x| PaxosMsg::Accept { slot: 1, ballot: b(5, 2), value: v(x) };
    feed(&mut n, 2, accept(7), 10);
    sync_newest(&disk, &mut n);
    let before = disk.pending_tickets().len();
    let msgs = feed(&mut n, 2, accept(7), 20);
    assert_eq!(accepted(&msgs, 2), Some(b(5, 2)), "answered at once: it is on the disk");
    assert_eq!(disk.pending_tickets().len(), before, "nothing was written");
    let msgs = feed(&mut n, 2, accept(8), 30);
    assert_eq!(accepted(&msgs, 2), None, "another value waits for its write");
    assert_eq!(disk.pending_tickets().len(), before + 1);
}

/// A proposal that waited long without a majority is sent again as soon as a peer is heard, not only when
/// its time is up.
#[test]
fn a_proposal_is_sent_again_when_a_silent_majority_is_back() {
    for seed in 0..20 {
        let mut sim = Sim::new(500 + seed);
        sim.run(100);
        sim.silent.extend([2, 3]);
        let x = sim.propose(1);
        sim.run(10_000 + seed * 130);
        // After 0.2, 0.4, 0.8 and 1.6 s, and every 1.6 s from there: not five times a second.
        let resends = sim.nodes[&1].counters().resends;
        assert!((6..=10).contains(&resends), "seed {seed}: {resends} resends");
        sim.silent.clear();
        sim.run(200);
        for id in 1..=3 {
            assert_eq!(sim.values(id), vec![x], "seed {seed}: node {id}");
        }
    }
}

#[test]
fn nothing_is_chosen_until_a_majority_has_synced() {
    let mut sim = Sim::with_disks(13, true);
    sim.max_sync_delay = 1_000_000;
    let mut sent = Vec::new();
    for _ in 0..10 {
        for id in 1..=3 {
            sent.push(sim.propose(id));
        }
        sim.run(5);
    }
    sim.run(2_000);
    for id in 1..=3 {
        assert!(sim.values(id).is_empty(), "node {id}: a value that is on no disk was chosen");
    }
    // The disks recover.
    for m in &mut sim.syncs {
        m.0 = sim.now + 1;
    }
    sim.max_sync_delay = 5;
    sim.run(3_000);
    for id in 1..=3 {
        assert_eq!(sorted(sim.values(id)), sorted(sent.clone()), "node {id}");
    }
}

/// All directed cuts of a three-peer network, including asymmetric cycles and
/// total isolation, with simultaneous proposers, compaction and cached writes.
#[test]
fn every_directed_partition_graph_preserves_paxos_safety_and_heals() {
    let edges = [(1, 2), (1, 3), (2, 1), (2, 3), (3, 1), (3, 2)];
    for async_disk in [false, true] {
        for mask in 0..64u64 {
            let mut sim = Sim::with_disks(90_000 + mask, async_disk);
            sim.run(200);
            let first = sim.propose(1);
            sim.run(500);
            assert!(sim.values(1).contains(&first));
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
            sim.dup_rate = 0.2;
            for round in 0..30 {
                for id in 1..=3 {
                    sim.propose(id);
                }
                if round == 10 {
                    sim.restart(1 + (mask % 3) as u8);
                }
                sim.run(35);
            }
            if mask % 4 == 0 {
                for id in 1..=3 {
                    sim.restart(id);
                }
            }
            sim.blocked.clear();
            sim.max_delay = 3;
            sim.max_sync_delay = 5;
            sim.dup_rate = 0.0;
            sim.run(300);
            let marker = sim.propose(2);
            sim.run(5_000);
            for id in 1..=3 {
                let values = sim.values(id);
                assert!(values.contains(&first), "durable prefix lost: mask {mask}, async {async_disk}");
                assert!(values.contains(&marker), "no post-heal progress: mask {mask}, async {async_disk}");
                assert_eq!(values, sim.values(1));
            }
        }
    }
}

/// Three proposers that never stop (a command each every 10 ms for 15 s) over a network with this delay:
/// the slots chosen per second, and the times from a command to its place in its proposer's log, sorted.
fn contention(min_delay: u64, jitter: u64, seeds: u64) -> (u64, Vec<u64>) {
    let (mut slots, mut times): (u64, Vec<u64>) = (0, Vec::new());
    for seed in 0..seeds {
        let mut sim = Sim::new(7_000 + seed);
        for id in 1..=3 {
            sim.nodes.get_mut(&id).unwrap().cfg.max_batch = 512;
        }
        sim.run(200);
        (sim.min_delay, sim.max_delay) = (min_delay, jitter);
        let mut born: HashMap<u64, (u64, NodeId)> = HashMap::new();
        let mut seen: HashMap<NodeId, usize> = HashMap::new();
        let base = sim.nodes[&1].applied_index();
        for t in 0..25_000u64 {
            if t < 15_000 && t % 10 == 0 {
                for id in 1..=3 {
                    born.insert(sim.propose(id), (sim.now, id));
                }
            }
            sim.step();
            for id in 1..=3 {
                let from = seen.entry(id).or_insert(0);
                for (_, x) in &sim.applied[&id][*from..] {
                    if born.get(x).is_some_and(|(_, who)| *who == id) {
                        times.push(sim.now - born.remove(x).unwrap().0);
                    }
                }
                *from = sim.applied[&id].len();
            }
            if t == 15_000 {
                slots += sim.nodes[&1].applied_index() - base;
            }
        }
        assert!(born.is_empty(), "{} commands never reached the log", born.len());
    }
    times.sort_unstable();
    (slots / seeds / 15, times)
}

/// The losers of a slot learn it at the same moment. If all three proposed the next one together every time,
/// the same two could lose for seconds (equal rounds are decided by the node ID), and every slot would cost
/// a collision (design log D170).
#[test]
fn a_proposer_that_keeps_losing_goes_first_next_time() {
    for (min_delay, jitter, slots_at_least, p99_at_most) in [(0, 1, 250, 60), (1, 1, 150, 60), (2, 4, 90, 150)] {
        let (slots, times) = contention(min_delay, jitter, 4);
        let p99 = times[times.len() * 99 / 100];
        assert!(slots >= slots_at_least && p99 <= p99_at_most, "delay {min_delay} + {jitter} ms: {slots} slots/s, p99 {p99} ms, slowest {:?}", times.last());
    }
}

/// Not a check: `cargo test --release --lib contention_measured -- --ignored --nocapture`.
#[test]
#[ignore]
fn contention_measured() {
    for (min_delay, jitter) in [(0, 3), (0, 1), (1, 1), (2, 4), (5, 2), (20, 2), (50, 5), (100, 10)] {
        let (slots, t) = contention(min_delay, jitter, 6);
        let p = |q: usize| t[(t.len() * q / 100).min(t.len() - 1)];
        eprintln!("one way {min_delay} + up to {jitter} ms: {slots} slots/s, p50 {} p99 {} max {} ms", p(50), p(99), p(100));
    }
}

/// The same on the simulated network: the proposer's disk is slow, and it loses power while its proposals are under
/// way. (`absorb` fails if a slot is chosen with two values.)
#[test]
fn a_proposer_with_a_slow_disk_that_loses_power_chooses_one_value() {
    let seeds = std::env::var("RM_POWER_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(300);
    for seed in 0..seeds {
        let mut sim = Sim::with_disks(31_000 + seed, true);
        let victim = 1 + (seed % 3) as NodeId;
        sim.slow_disk = Some((victim, 40));
        sim.max_delay = 25;
        sim.drop_rate = 0.25;
        sim.run(150);
        for _ in 0..4 {
            sim.propose(victim);
            let wait = 5 + sim.rng.below(70);
            sim.run(wait);
            sim.restart(victim);
        }
        sim.propose(victim);
        sim.drop_rate = 0.0;
        sim.run(3_000);
        assert_eq!(sim.values(1), sim.values(2), "seed {seed}");
        assert_eq!(sim.values(1), sim.values(3), "seed {seed}");
        assert!(!sim.values(1).is_empty(), "seed {seed}: the log goes on");
    }
}
