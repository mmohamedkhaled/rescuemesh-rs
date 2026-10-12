//! The coordinator election compared with the two textbook algorithms from the survey: classic
//! Bully and the Chang-Roberts ring. All three run on a simulated network of three peers with a
//! 2 ms message delay; the leader (node 3) fails and the cost of replacing it is counted.
//!
//! Bully and the ring are run under their own assumptions (no lost messages, a failure detector
//! that is right). The last part shows what happens to Bully when those do not hold.
//!
//!   cargo run --release --example election_baselines

use std::collections::{BTreeMap, BTreeSet};

use rescuemesh::baseline::{bully_group, ring_group};
use rescuemesh::raft::storage::MemStorage;
use rescuemesh::raft::{Out, Raft, RaftConfig, RaftEvent, RaftMsg};
use rescuemesh::types::NodeId;

const DELAY: u64 = 2;

/// Three Raft cores on the same kind of network. Returns `(messages, milliseconds)` from the
/// moment the leader is cut off until another node has been elected, and whether the old leader
/// was let back in as leader when it returned.
fn raft_failover(seed: u64) -> (u64, u64, bool) {
    let mut nodes: BTreeMap<NodeId, Raft> = BTreeMap::new();
    for id in 1..=3u8 {
        let peers = (1..=3).filter(|p| *p != id).collect();
        nodes.insert(id, Raft::new(RaftConfig::new(id, peers), Box::new(MemStorage::new()), 0, seed).0);
    }
    let mut wire: Vec<(u64, NodeId, NodeId, RaftMsg)> = Vec::new();
    let mut cut: BTreeSet<NodeId> = BTreeSet::new();
    let (mut now, mut sent, mut elected_at) = (0u64, 0u64, None);
    let mut step = |nodes: &mut BTreeMap<NodeId, Raft>, cut: &BTreeSet<NodeId>, sent: &mut u64, elected_at: &mut Option<u64>| {
        now += 1;
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut wire).into_iter().partition(|m| m.0 <= now);
        wire = rest;
        let mut inputs: Vec<(NodeId, Option<(NodeId, RaftMsg)>)> = due.into_iter().filter(|m| !cut.contains(&m.2)).map(|(_, from, to, msg)| (to, Some((from, msg)))).collect();
        inputs.extend((1..=3).map(|id| (id, None)));
        for (id, input) in inputs {
            let node = nodes.get_mut(&id).unwrap();
            let mut out = Out::default();
            match input {
                Some((from, msg)) => node.handle(from, msg, now, &mut out),
                None => node.tick(now, &mut out),
            }
            node.replicate(now, &mut out);
            node.flush(&mut out);
            node.replicate(now, &mut out);
            if out.events.iter().any(|e| matches!(e, RaftEvent::BecameLeader { .. })) && !cut.contains(&id) {
                *elected_at = Some(now);
            }
            if !cut.contains(&id) {
                *sent += out.msgs.len() as u64;
                wire.extend(out.msgs.into_iter().map(|(to, msg)| (now + DELAY, id, to, msg)));
            }
        }
        now
    };
    // Let a first leader settle, then cut it off and count until someone else is elected.
    for _ in 0..600 {
        step(&mut nodes, &cut, &mut sent, &mut elected_at);
    }
    let old = *nodes.iter().find(|(_, r)| r.is_leader()).expect("a leader").0;
    cut.insert(old);
    let (mut cut_at, mut before) = (0, 0);
    elected_at = None;
    for i in 0..1_000 {
        let t = step(&mut nodes, &cut, &mut sent, &mut elected_at);
        if i == 0 {
            (cut_at, before) = (t, sent);
        }
        if elected_at.is_some() {
            break;
        }
    }
    let (messages, ms) = (sent - before, elected_at.expect("a new leader") - cut_at);
    let new = *nodes.iter().find(|(id, r)| r.is_leader() && **id != old).unwrap().0;
    // The old leader returns after 2 s of silence.
    for _ in 0..2_000 {
        step(&mut nodes, &cut, &mut sent, &mut elected_at);
    }
    cut.remove(&old);
    for _ in 0..1_000 {
        step(&mut nodes, &cut, &mut sent, &mut elected_at);
    }
    (messages, ms, nodes[&new].is_leader() && !nodes[&old].is_leader())
}

fn main() {
    println!("Three peers, {DELAY} ms per message. Node 3 leads and then fails. Cost of replacing it:\n");
    println!("{:<34} {:>9} {:>12}   leader chosen", "algorithm and who notices", "messages", "time");

    for (who, label) in [(2, "Bully, node 2 notices"), (1, "Bully, node 1 notices (worst case)")] {
        let mut net = bully_group(3, DELAY);
        net.crashed.insert(3);
        net.start(who);
        let ms = net.run_until_agreed(1_000).expect("bully agrees");
        println!("{label:<34} {:>9} {:>9} ms   node {:?}", net.sent, ms, net.leader_of(1).unwrap());
    }
    for (who, label) in [(2, "Ring, node 2 notices"), (1, "Ring, node 1 notices (worst case)")] {
        let mut net = ring_group(3, DELAY);
        net.crashed.insert(3);
        net.start(who);
        let ms = net.run_until_agreed(1_000).expect("the ring agrees");
        println!("{label:<34} {:>9} {:>9} ms   node {:?}", net.sent, ms, net.leader_of(1).unwrap());
    }
    let runs: Vec<(u64, u64, bool)> = (1..=20).map(raft_failover).collect();
    let mean = |f: &dyn Fn(&(u64, u64, bool)) -> u64| runs.iter().map(f).sum::<u64>() as f64 / runs.len() as f64;
    println!("{:<34} {:>9.1} {:>9.0} ms   either survivor", "Raft with pre-vote (20 seeds)", mean(&|r| r.0), mean(&|r| r.1));
    println!("\nBully and the ring are counted from the moment a node already knows the leader is dead.");
    println!("Raft's time includes finding that out: its election timeout of 150-300 ms is the detector.");
    println!("Its messages: pre-vote and vote to both peers, the live peer's two answers, and the first heartbeat to both.");

    println!("\nWhat the message counts do not show:\n");

    // 1. The old leader returns.
    let mut net = bully_group(3, DELAY);
    net.crashed.insert(3);
    net.start(2);
    net.run_until_agreed(1_000).unwrap();
    net.crashed.remove(&3);
    net.start(3);
    let ms = net.run_until_agreed(1_000).unwrap();
    println!("1. The old leader returns after missing everything.");
    println!("   Bully: node 3 is leader again after {ms} ms, having asked nobody anything: leader is node {:?}.", net.leader_of(1).unwrap());
    println!("   Raft:  the new leader stayed leader in {} of {} runs; the returning node catches up as a follower.", runs.iter().filter(|r| r.2).count(), runs.len());

    // 2. A leader that is only slow.
    let mut net = bully_group(3, DELAY);
    net.slow.insert(3);
    net.slow_delay = 1_000;
    net.start(2);
    net.run(50);
    println!("\n2. The leader is alive but its messages are a second late, and node 2 suspects it.");
    println!(
        "   Bully: node 1 follows node {:?}, node 2 follows node {:?}, node 3 follows node {:?}: two leaders at once.",
        net.leader_of(1).unwrap(),
        net.leader_of(2).unwrap(),
        net.leader_of(3).unwrap()
    );
    println!("   Raft:  a leader needs the votes of a majority in a numbered term, and a command needs a majority to");
    println!("          commit, so two nodes may both believe they lead, but only one of them can commit anything.");

    println!("\n3. Neither Bully nor the ring replicates anything. Choosing a leader is all they do; the assignments,");
    println!("   leases and request records that the leader orders would need a second protocol on top.");
}
