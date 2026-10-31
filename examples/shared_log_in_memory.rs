//! The shared-log core does no I/O, so three of them can run in one loop with a made-up clock
//! and a made-up network. This is how the protocol tests work (`src/paxos/tests.rs`), reduced to
//! four short scenes: three peers proposing at once (a collision), a silent peer, a gap left by a
//! peer that died half way through, and a peer catching up.
//!
//!   cargo run --release --example shared_log_in_memory

use std::collections::{BTreeMap, BTreeSet};

use rescuemesh::paxos::storage::MemStorage;
use rescuemesh::paxos::{Apply, Out, Paxos, PaxosConfig, PaxosEvent, PaxosMsg};
use rescuemesh::types::{CmdKind, Command, NodeId};

struct Net {
    now: u64,
    nodes: BTreeMap<NodeId, Paxos>,
    /// Messages on their way: `(deliver at, from, to, message)`. Every message takes 2 ms.
    wire: Vec<(u64, NodeId, NodeId, PaxosMsg)>,
    /// Peers whose traffic is dropped in both directions.
    cut: BTreeSet<NodeId>,
    /// Drop node 3's phase-2 messages to the others (to leave a gap behind).
    drop_accepts_from_3: bool,
    /// What each node has applied: one entry per command, `0` for a no-op.
    applied: BTreeMap<NodeId, Vec<u64>>,
}

impl Net {
    fn new() -> Net {
        let mut nodes = BTreeMap::new();
        for id in 1..=3 {
            let peers = (1..=3).filter(|p| *p != id).collect();
            nodes.insert(id, Paxos::new(PaxosConfig::new(id, peers), Box::new(MemStorage::new()), 0, id as u64).0);
        }
        Net { now: 0, nodes, wire: Vec::new(), cut: BTreeSet::new(), drop_accepts_from_3: false, applied: BTreeMap::new() }
    }

    /// Everything a caller does with the core's output: send, apply, report.
    fn absorb(&mut self, id: NodeId, mut out: Out) {
        self.nodes.get_mut(&id).unwrap().flush(&mut out);
        for ev in out.events {
            if let PaxosEvent::GapFill { slot } = ev {
                println!("  t={:>4} ms  node {id} sees slot {slot} empty while later slots are chosen, and fills it", self.now);
            }
        }
        for a in out.applies {
            if let Apply::Entry(e) = a {
                let v = if let CmdKind::Gc { before_ms } = e.cmd.kind { before_ms } else { 0 };
                self.applied.entry(id).or_default().push(v);
            }
        }
        for (to, msg) in out.msgs {
            let accept = matches!(msg, PaxosMsg::Accept { .. });
            if self.cut.contains(&id) || (self.drop_accepts_from_3 && id == 3 && accept) {
                continue;
            }
            self.wire.push((self.now + 2, id, to, msg));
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

    /// Node `id` wants `value` (here just a number) in the log.
    fn propose(&mut self, id: NodeId, value: u64) {
        let cmd = Command { origin: id, seq: value, ts_ms: 0, kind: CmdKind::Gc { before_ms: value } };
        self.nodes.get_mut(&id).unwrap().propose(cmd);
        self.absorb(id, Out::default());
    }

    fn show(&self) {
        for (id, n) in &self.nodes {
            let c = n.counters();
            println!(
                "  node {id}: slots chosen 1..{:<3} applied {:?}   proposals {}, slots lost to another peer {}, gap fills {}, slots caught up {}",
                n.chosen_upto(),
                self.applied.get(id).cloned().unwrap_or_default(),
                c.proposals,
                c.slots_lost,
                c.gap_fills,
                c.catchup_slots
            );
        }
    }
}

fn main() {
    let mut net = Net::new();
    // The peers hear each other's `Alive` first: a new cluster, so every acceptor votes.
    net.run(60);

    println!("1. All three peers propose at the same moment, each for the next empty slot.");
    for id in 1..=3 {
        net.propose(id, 10 * id as u64);
    }
    net.run(300);
    net.show();
    println!("   Two of them lost slot 1 and tried the next one; every value is in the log once, in");
    println!("   the same order on every peer.\n");

    println!("2. Node 3 goes silent. Nodes 1 and 2 are a majority and keep choosing slots.");
    net.cut.insert(3);
    for v in [41, 42, 43] {
        net.propose(1, v);
        net.run(20);
    }
    net.run(100);
    net.show();
    println!("   Nothing had to be elected; node 3 simply hears nothing.\n");

    println!("3. Node 3 returns and catches up from the `Alive` messages of the others.");
    net.cut.clear();
    net.run(400);
    net.show();
    println!();

    println!("4. Node 3 proposes, but its phase-2 messages are lost and it dies at once. Node 1 then");
    println!("   proposes in the next slot, which leaves the earlier one empty: a gap.");
    net.drop_accepts_from_3 = true;
    net.propose(3, 99);
    net.run(10);
    net.cut.insert(3);
    net.propose(1, 50);
    net.run(600);
    net.show();
    println!("   Node 3's value reached nobody, so it cannot have been chosen: the gap was filled with");
    println!("   a no-op (0). Had it reached node 2, the filler would have finished node 3's value instead.");
    let agree = net.applied[&1] == net.applied[&2];
    println!("\nNodes 1 and 2 applied the same log: {agree}");
}
