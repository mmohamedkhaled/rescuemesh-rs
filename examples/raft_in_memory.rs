//! The Raft core does no I/O, so three of them can run in one loop with a made-up clock and a
//! made-up network. This is how the protocol tests work (`src/raft/tests.rs`), reduced to the
//! minimum: elect a coordinator, commit commands, cut the coordinator off, and heal.
//!
//!   cargo run --release --example raft_in_memory

use std::collections::{BTreeMap, BTreeSet};

use rescuemesh::raft::storage::MemStorage;
use rescuemesh::raft::{Apply, Out, Raft, RaftConfig, RaftEvent, RaftMsg};
use rescuemesh::types::{CmdKind, Command, NodeId};

struct Net {
    now: u64,
    nodes: BTreeMap<NodeId, Raft>,
    /// Messages on their way: `(deliver at, from, to, message)`. Every message takes 2 ms.
    wire: Vec<(u64, NodeId, NodeId, RaftMsg)>,
    /// Peers whose traffic is dropped in both directions.
    cut: BTreeSet<NodeId>,
    /// What each node has applied, in order.
    applied: BTreeMap<NodeId, Vec<u64>>,
}

impl Net {
    /// Everything a caller does with the core's output: send, apply, report.
    fn absorb(&mut self, id: NodeId, mut out: Out) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.replicate(self.now, &mut out);
        node.flush(&mut out);
        node.replicate(self.now, &mut out);
        for ev in out.events {
            match ev {
                RaftEvent::ElectionStarted { term, pre_vote: false } => println!("  t={:>4} ms  node {id} asks for votes in term {term}", self.now),
                RaftEvent::BecameLeader { term, .. } => println!("  t={:>4} ms  node {id} is coordinator of term {term}", self.now),
                RaftEvent::SteppedDown { term } => println!("  t={:>4} ms  node {id} steps down in term {term} (it cannot reach a majority)", self.now),
                _ => {}
            }
        }
        for a in out.applies {
            if let Apply::Entry(e) = a {
                if let CmdKind::Gc { before_ms } = e.cmd.kind {
                    self.applied.entry(id).or_default().push(before_ms);
                }
            }
        }
        for (to, msg) in out.msgs {
            if !self.cut.contains(&id) {
                self.wire.push((self.now + 2, id, to, msg));
            }
        }
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.now += 1;
            let now = self.now;
            let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.wire).into_iter().partition(|m| m.0 <= now);
            self.wire = rest;
            for (_, from, to, msg) in due {
                if self.cut.contains(&to) {
                    continue;
                }
                let mut out = Out::default();
                self.nodes.get_mut(&to).unwrap().handle(from, msg, now, &mut out);
                self.absorb(to, out);
            }
            for id in 1..=3 {
                let mut out = Out::default();
                self.nodes.get_mut(&id).unwrap().tick(now, &mut out);
                self.absorb(id, out);
            }
        }
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes.iter().find(|(id, r)| r.is_leader() && !self.cut.contains(id)).map(|(id, _)| *id)
    }

    /// Hand a command (here just a number) to the coordinator.
    fn propose(&mut self, value: u64) {
        let Some(l) = self.leader() else { return };
        let cmd = Command { origin: l, seq: value, ts_ms: 0, kind: CmdKind::Gc { before_ms: value } };
        if self.nodes.get_mut(&l).unwrap().propose(cmd).is_ok() {
            self.absorb(l, Out::default());
        }
    }
}

fn main() {
    let mut net = Net { now: 0, nodes: BTreeMap::new(), wire: Vec::new(), cut: BTreeSet::new(), applied: BTreeMap::new() };
    for id in 1..=3u8 {
        let peers = (1..=3).filter(|p| *p != id).collect();
        // The seed fixes each node's election timeouts, so this run is the same every time.
        let (raft, _) = Raft::new(RaftConfig::new(id, peers), Box::new(MemStorage::new()), 0, 2026);
        net.nodes.insert(id, raft);
    }

    println!("Three peers start with no coordinator. The first election timeout (150-300 ms) fires:");
    net.run(400);
    let first = net.leader().expect("a coordinator");

    println!("\nFive commands are handed to node {first}; each is applied once a majority has stored it:");
    for v in 1..=5 {
        net.propose(v);
        net.run(3);
    }
    net.run(60);
    for (id, v) in &net.applied {
        println!("  node {id} applied {v:?}");
    }

    println!("\nNode {first} is cut off. It keeps running, but nobody hears it:");
    net.cut.insert(first);
    net.run(700);
    let second = net.leader().expect("the other two elect a coordinator");
    for v in 6..=8 {
        net.propose(v);
        net.run(3);
    }
    net.run(60);
    println!("  commands 6-8 went to node {second}; node {first} has applied {:?}", net.applied[&first]);

    println!("\nNode {first} returns. With pre-vote it cannot disturb the working coordinator, and it catches up:");
    net.cut.remove(&first);
    net.run(500);
    for (id, v) in &net.applied {
        println!("  node {id} applied {v:?}");
    }
    println!("  coordinator is still node {:?}, term {}", net.leader().unwrap(), net.nodes[&second].term());
}
