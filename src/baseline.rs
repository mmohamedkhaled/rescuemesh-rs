//! The two textbook election algorithms from the Phase 0 survey, classic Bully and the
//! Chang-Roberts ring, as baselines for the coordinator election.
//!
//! They are measured "under their own assumptions", as the survey's evaluation plan says: reliable
//! channels with a known delay bound, crash failures, and a failure detector that is right. They
//! are not connected to the cloud node. Neither algorithm replicates state or says what a
//! returning node must learn before it leads, so neither can order the shared records; what can
//! be compared with Raft is the cost of choosing a leader (messages and time) and what happens
//! when the assumptions do not hold (`examples/election_baselines.rs`, and the tests below).
//!
//! Like the Raft core, the algorithms do no I/O: input is messages and ticks, output is messages.

use std::collections::BTreeSet;

use crate::types::NodeId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Msg {
    /// Bully: "I think the leader is dead. Is anyone above me alive?"
    Election,
    /// Bully: "I am alive and above you. Stop; I will continue."
    Answer,
    /// Bully: "I am the new leader."
    Coordinator,
    /// Ring: an election token carrying the highest identifier seen so far.
    RingElection(NodeId),
    /// Ring: the winner's identifier, passed once around the ring.
    RingElected(NodeId),
}

type Outbox = Vec<(NodeId, Msg)>;

pub trait Elector {
    fn id(&self) -> NodeId;
    /// Who this node believes is the leader.
    fn leader(&self) -> Option<NodeId>;
    /// This node's failure detector reports the leader dead, or the node has just restarted.
    fn start(&mut self, now: u64, out: &mut Outbox);
    fn handle(&mut self, from: NodeId, msg: Msg, now: u64, out: &mut Outbox);
    fn tick(&mut self, now: u64, out: &mut Outbox);
    /// The failure detector's current view of who is alive (the ring needs it to skip a dead node).
    fn set_alive(&mut self, _alive: &BTreeSet<NodeId>) {}
}

/// Classic Bully (Garcia-Molina): the live node with the highest identifier leads.
pub struct Bully {
    id: NodeId,
    others: Vec<NodeId>,
    /// How long to wait for an answer: two message delays plus processing time.
    timeout: u64,
    leader: Option<NodeId>,
    waiting_for_answer: Option<u64>,
    waiting_for_coordinator: Option<u64>,
}

impl Bully {
    pub fn new(id: NodeId, all: &[NodeId], timeout: u64, leader: Option<NodeId>) -> Self {
        Bully { id, others: all.iter().copied().filter(|n| *n != id).collect(), timeout, leader, waiting_for_answer: None, waiting_for_coordinator: None }
    }

    fn announce(&mut self, out: &mut Outbox) {
        self.leader = Some(self.id);
        self.waiting_for_answer = None;
        self.waiting_for_coordinator = None;
        for n in self.others.iter().filter(|n| **n < self.id) {
            out.push((*n, Msg::Coordinator));
        }
    }
}

impl Elector for Bully {
    fn id(&self) -> NodeId {
        self.id
    }
    fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    fn start(&mut self, now: u64, out: &mut Outbox) {
        self.leader = None;
        let higher: Vec<NodeId> = self.others.iter().copied().filter(|n| *n > self.id).collect();
        if higher.is_empty() {
            // Nobody above: take the role at once. This is the "bully" step, and it does not ask
            // what happened while this node was away.
            self.announce(out);
            return;
        }
        for n in higher {
            out.push((n, Msg::Election));
        }
        self.waiting_for_answer = Some(now + self.timeout);
        self.waiting_for_coordinator = None;
    }

    fn handle(&mut self, from: NodeId, msg: Msg, now: u64, out: &mut Outbox) {
        match msg {
            Msg::Election => {
                out.push((from, Msg::Answer));
                if self.waiting_for_answer.is_none() && self.waiting_for_coordinator.is_none() {
                    self.start(now, out);
                }
            }
            Msg::Answer => {
                self.waiting_for_answer = None;
                self.waiting_for_coordinator = Some(now + 2 * self.timeout);
            }
            Msg::Coordinator if from > self.id => {
                self.leader = Some(from);
                self.waiting_for_answer = None;
                self.waiting_for_coordinator = None;
            }
            // A lower node claims the role: bully it.
            Msg::Coordinator => self.start(now, out),
            Msg::RingElection(_) | Msg::RingElected(_) => {}
        }
    }

    fn tick(&mut self, now: u64, out: &mut Outbox) {
        if matches!(self.waiting_for_answer, Some(t) if now >= t) {
            // Silence from everyone above is taken as proof that they are dead.
            self.announce(out);
        } else if matches!(self.waiting_for_coordinator, Some(t) if now >= t) {
            self.start(now, out);
        }
    }
}

/// Chang-Roberts: tokens travel one way around a ring; the highest identifier wins.
pub struct Ring {
    id: NodeId,
    ring: Vec<NodeId>,
    alive: BTreeSet<NodeId>,
    participant: bool,
    leader: Option<NodeId>,
}

impl Ring {
    pub fn new(id: NodeId, all: &[NodeId], leader: Option<NodeId>) -> Self {
        let mut ring = all.to_vec();
        ring.sort_unstable();
        Ring { id, alive: ring.iter().copied().collect(), ring, participant: false, leader }
    }

    /// The next live node clockwise. The algorithm itself assumes nobody fails during an
    /// election; skipping a node known to be dead is the usual repair.
    fn successor(&self) -> NodeId {
        let at = self.ring.iter().position(|n| *n == self.id).unwrap_or(0);
        (1..=self.ring.len()).map(|k| self.ring[(at + k) % self.ring.len()]).find(|n| self.alive.contains(n) || *n == self.id).unwrap_or(self.id)
    }
}

impl Elector for Ring {
    fn id(&self) -> NodeId {
        self.id
    }
    fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    fn set_alive(&mut self, alive: &BTreeSet<NodeId>) {
        self.alive = alive.clone();
    }

    fn start(&mut self, _now: u64, out: &mut Outbox) {
        self.leader = None;
        self.participant = true;
        out.push((self.successor(), Msg::RingElection(self.id)));
    }

    fn handle(&mut self, _from: NodeId, msg: Msg, _now: u64, out: &mut Outbox) {
        match msg {
            Msg::RingElection(j) if j > self.id => {
                self.participant = true;
                out.push((self.successor(), Msg::RingElection(j)));
            }
            Msg::RingElection(j) if j < self.id => {
                // Replace a lower identifier with our own, once.
                if !self.participant {
                    self.participant = true;
                    out.push((self.successor(), Msg::RingElection(self.id)));
                }
            }
            Msg::RingElection(_) => {
                // Our own identifier came back around: nobody higher is alive.
                self.participant = false;
                self.leader = Some(self.id);
                out.push((self.successor(), Msg::RingElected(self.id)));
            }
            Msg::RingElected(j) => {
                self.participant = false;
                if j != self.id {
                    self.leader = Some(j);
                    out.push((self.successor(), Msg::RingElected(j)));
                }
            }
            Msg::Election | Msg::Answer | Msg::Coordinator => {}
        }
    }

    fn tick(&mut self, _now: u64, _out: &mut Outbox) {}
}

/// A simulated network with virtual time for the baselines: every message takes `delay`
/// milliseconds, none is lost, and every message sent is counted.
pub struct Net<E: Elector> {
    pub now: u64,
    pub nodes: Vec<E>,
    pub delay: u64,
    /// Nodes that have crashed: they send, receive and do nothing.
    pub crashed: BTreeSet<NodeId>,
    /// Nodes that are alive but late: what they send takes `slow_delay`.
    pub slow: BTreeSet<NodeId>,
    pub slow_delay: u64,
    /// Messages sent, including those addressed to a crashed node.
    pub sent: u64,
    wire: Vec<(u64, NodeId, NodeId, Msg)>,
}

impl<E: Elector> Net<E> {
    pub fn new(nodes: Vec<E>, delay: u64) -> Self {
        Net { now: 0, nodes, delay, crashed: BTreeSet::new(), slow: BTreeSet::new(), slow_delay: 0, sent: 0, wire: Vec::new() }
    }

    fn post(&mut self, from: NodeId, out: Outbox) {
        let delay = if self.slow.contains(&from) { self.slow_delay } else { self.delay };
        for (to, msg) in out {
            self.sent += 1;
            self.wire.push((self.now + delay, from, to, msg));
        }
    }

    fn at(&mut self, id: NodeId) -> &mut E {
        self.nodes.iter_mut().find(|n| n.id() == id).expect("a member")
    }

    /// Node `id` starts an election now. Every node's failure detector is given the true set of
    /// live nodes first: the algorithms assume that it is right.
    pub fn start(&mut self, id: NodeId) {
        let alive: BTreeSet<NodeId> = self.nodes.iter().map(|n| n.id()).filter(|n| !self.crashed.contains(n)).collect();
        for n in &mut self.nodes {
            n.set_alive(&alive);
        }
        let (now, mut out) = (self.now, Vec::new());
        self.at(id).start(now, &mut out);
        self.post(id, out);
    }

    pub fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.now += 1;
            let now = self.now;
            let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.wire).into_iter().partition(|m| m.0 <= now);
            self.wire = rest;
            for (_, from, to, msg) in due {
                if self.crashed.contains(&to) {
                    continue;
                }
                let mut out = Vec::new();
                self.at(to).handle(from, msg, now, &mut out);
                self.post(to, out);
            }
            let ids: Vec<NodeId> = self.nodes.iter().map(|n| n.id()).filter(|n| !self.crashed.contains(n)).collect();
            for id in ids {
                let mut out = Vec::new();
                self.at(id).tick(now, &mut out);
                self.post(id, out);
            }
        }
    }

    /// Run until every live node names the same leader. Returns the time that took, or `None`
    /// if they still disagree after `limit` milliseconds.
    pub fn run_until_agreed(&mut self, limit: u64) -> Option<u64> {
        let started = self.now;
        while self.now < started + limit {
            self.run(1);
            let views: BTreeSet<Option<NodeId>> = self.nodes.iter().filter(|n| !self.crashed.contains(&n.id())).map(|n| n.leader()).collect();
            if views.len() == 1 && views.iter().all(|v| v.is_some()) && self.wire.is_empty() {
                return Some(self.now - started);
            }
        }
        None
    }

    pub fn leader_of(&self, id: NodeId) -> Option<NodeId> {
        self.nodes.iter().find(|n| n.id() == id).and_then(|n| n.leader())
    }
}

/// Three (or `n`) Bully nodes that all follow the highest identifier.
pub fn bully_group(n: NodeId, delay: u64) -> Net<Bully> {
    let all: Vec<NodeId> = (1..=n).collect();
    // The textbook timeout: two message delays plus processing time.
    Net::new(all.iter().map(|id| Bully::new(*id, &all, 2 * delay + 1, Some(n))).collect(), delay)
}

pub fn ring_group(n: NodeId, delay: u64) -> Net<Ring> {
    let all: Vec<NodeId> = (1..=n).collect();
    Net::new(all.iter().map(|id| Ring::new(*id, &all, Some(n))).collect(), delay)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The three cases worked out by hand in the survey (section 3.2), leader 3 crashed.
    #[test]
    fn bully_message_counts_match_the_survey() {
        // Case A: node 2 notices. It asks node 3, hears nothing, and tells node 1.
        let mut net = bully_group(3, 2);
        net.crashed.insert(3);
        net.start(2);
        assert!(net.run_until_agreed(100).is_some());
        assert_eq!((net.sent, net.leader_of(1), net.leader_of(2)), (2, Some(2), Some(2)));

        // Case B: node 1 notices. Node 2 answers, runs its own election, and wins: the worst case.
        let mut net = bully_group(3, 2);
        net.crashed.insert(3);
        net.start(1);
        assert!(net.run_until_agreed(100).is_some());
        assert_eq!((net.sent, net.leader_of(1), net.leader_of(2)), (5, Some(2), Some(2)));
    }

    /// Case C: the old leader returns and takes the role back at once, whatever it missed.
    #[test]
    fn a_returning_bully_leader_takes_over_without_catching_up() {
        let mut net = bully_group(3, 2);
        net.crashed.insert(3);
        net.start(2);
        net.run_until_agreed(100).unwrap();
        let before = net.sent;
        net.crashed.remove(&3);
        net.start(3);
        let took = net.run_until_agreed(100).unwrap();
        assert_eq!(net.sent - before, 2, "two announcements, no question asked");
        assert_eq!(took, net.delay, "one message delay: there is no step in which it could learn anything");
        assert!((1..=3).all(|n| net.leader_of(n) == Some(3)));
    }

    /// The assumption that fails in RescueMesh: a leader that is only late is taken for dead.
    #[test]
    fn a_slow_bully_leader_gives_two_leaders() {
        let mut net = bully_group(3, 2);
        net.slow.insert(3);
        net.slow_delay = 1_000;
        net.start(2);
        net.run(50);
        assert_eq!(net.leader_of(1), Some(2), "node 1 follows the new leader");
        assert_eq!(net.leader_of(2), Some(2));
        assert_eq!(net.leader_of(3), Some(3), "node 3 never crashed and still leads");
        assert!(net.run_until_agreed(100).is_none(), "nothing in the algorithm settles the disagreement until node 3's late answer arrives");
    }

    #[test]
    fn the_ring_elects_the_highest_live_identifier() {
        // Leader 3 crashed; nodes 1 and 2 form the ring. The lowest node starts: the worst case, 3n - 1.
        let mut net = ring_group(3, 2);
        net.crashed.insert(3);
        net.start(1);
        assert!(net.run_until_agreed(100).is_some());
        assert_eq!((net.sent, net.leader_of(1), net.leader_of(2)), (5, Some(2), Some(2)));

        // Five live nodes: between 2n and 3n - 1 messages, depending on who starts.
        for starter in 1..=5 {
            let mut net = ring_group(5, 2);
            net.start(starter);
            assert!(net.run_until_agreed(200).is_some());
            assert!((1..=5).all(|n| net.leader_of(n) == Some(5)));
            assert!((10..=14).contains(&net.sent), "starter {starter}: {} messages", net.sent);
        }
    }

    /// Two nodes that notice at the same time both start; the ring still elects one leader.
    #[test]
    fn concurrent_ring_elections_agree() {
        let mut net = ring_group(5, 2);
        net.crashed.insert(5);
        net.start(1);
        net.start(3);
        assert!(net.run_until_agreed(200).is_some());
        assert!((1..=4).all(|n| net.leader_of(n) == Some(4)));
    }
}
