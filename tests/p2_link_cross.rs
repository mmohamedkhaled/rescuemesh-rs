//! Cross-test of student 1's peer runtime, by student 6 (the ring 6 → 1, design log D158): the Phase 2
//! workload over a `PeerLink`, under load and with peers going offline and back, checking the link's
//! promises from outside (`peer::PeerLink`, promises 1-3) and the workload's own results.
//!
//! It is written against the contract only, so it runs on any link: `SimLinks` (with peers going
//! offline and back), and student 1's TCP link (D102, `peer::net::TcpLinks`) on real sockets, where four
//! listeners each serve a quarter of the peers, as `PeerHost`s will. Offline peers are not played over
//! TCP here: the link's own tests (`tests/peer_tcp.rs`) cut, stall and restart its connections.

use std::collections::BTreeMap;

use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::msg::{MsgId, PeerId};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::sim::{SimFaults, SimLinks};
use rescuemesh::peer::workload::{PeerWorld, WorldConfig};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::*;
use rescuemesh::util::{Clock, SplitMix64};

/// What the test needs from a link beyond the contract: to add a peer and to take one offline.
trait TestNet: PeerLink {
    fn add(&mut self, id: PeerId, addr: &str);
    fn set_online(&mut self, id: PeerId, online: bool);
}

impl TestNet for SimLinks {
    fn add(&mut self, id: PeerId, addr: &str) {
        self.add_peer(id, addr);
    }
    fn set_online(&mut self, id: PeerId, online: bool) {
        SimLinks::set_online(self, id, online);
    }
}

/// A link that records what crosses its interface, to check the promises from outside.
struct Recording<L> {
    inner: L,
    sends: BTreeMap<(PeerId, PeerId, MsgId), u32>,
    received: BTreeMap<(PeerId, PeerId, MsgId), u32>,
    endings: BTreeMap<(PeerId, PeerId, MsgId), u32>,
}

impl<L: PeerLink> PeerLink for Recording<L> {
    fn send(&mut self, out: Outgoing) {
        *self.sends.entry((out.env.from, out.env.to, out.env.id)).or_default() += 1;
        self.inner.send(out);
    }

    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        let evs = self.inner.poll(now_ms);
        for ev in &evs {
            match ev {
                LinkEvent::Received(e) => *self.received.entry((e.from, e.to, e.id)).or_default() += 1,
                LinkEvent::Delivered { from, to, id } => *self.endings.entry((*from, *to, *id)).or_default() += 1,
                LinkEvent::GaveUp(e) => *self.endings.entry((e.from, e.to, e.id)).or_default() += 1,
            }
        }
        evs
    }
}

fn change(reporter: PeerId, seq: u64, zone: ZoneId, version: u64, worker: Option<NodeId>) -> IncidentChange {
    let spec = IncidentSpec { reporter, category: Category::Medical, zone, severity: 2, created_ms: 0, ttl_ms: u64::MAX / 4 };
    let outcome = worker.map(|w| IncidentOutcome { worker: w, attempt: 1, plan: Plan::default() });
    let status = if outcome.is_some() { IncidentStatus::Planned } else { IncidentStatus::Open };
    IncidentChange { incident: Incident { id: RequestId { client: reporter, seq }, spec, status }, changed_at: version, outcome }
}

/// The workload on one link: `peers` peers behind four addresses (as behind `PeerHost`s), in ten zones,
/// a stream of reports with peers going offline and back, then everyone back and a quiet period.
fn workload<L: TestNet>(link: L, peers: u64, seed: u64) {
    let mut rng = SplitMix64::new(seed);
    let rec = Recording { inner: link, sends: BTreeMap::new(), received: BTreeMap::new(), endings: BTreeMap::new() };
    let mut w = PeerWorld::new(rec, WorldConfig { fanout: 6, ..WorldConfig::default() });
    let zones = 10u64;
    let addr = |id: u64| format!("host:{}", id % 4);
    for id in 1..=peers {
        w.link_mut().inner.add(id, &addr(id));
        w.add_peer(id, 1, (id % zones) as ZoneId, &addr(id));
    }
    for z in 0..zones {
        let who: Vec<(PeerId, String)> = (1..=peers).filter(|id| id % zones == z).map(|id| (id, addr(id))).collect();
        w.set_listeners(z as ZoneId, who);
    }
    let mut t = 0u64;
    let mut seq = 0;
    for _ in 0..400 {
        let p = 1 + rng.below(peers);
        if rng.below(12) == 0 {
            let on = !w.is_online(p);
            w.link_mut().inner.set_online(p, on);
            w.set_online(p, on);
        } else {
            seq += 1;
            let worker = (rng.below(2) == 0).then(|| 1 + rng.below(3) as NodeId);
            w.cloud(p, &change(p, seq, (p % zones) as ZoneId, seq, worker), t);
        }
        t += rng.below(30);
        w.poll(t);
    }
    for p in 1..=peers {
        w.link_mut().inner.set_online(p, true);
        w.set_online(p, true);
    }
    let mut until = t + 30_000;
    while t < until {
        t += 20;
        w.poll(t);
        if t + 20 >= until && w.held_now() > 0 {
            // Held envelopes still waiting: give the store's retries their time.
            until += 5_000;
        }
    }
    let (got, sent) = w.delivery(t);
    let st = w.stats();
    let rec = w.link();
    // Promise 1: at most once per (from, to, id).
    let twice: Vec<_> = rec.received.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "seed {seed}: received more than once: {twice:?}");
    // Promise 3: one ending per send, once the network is quiet (a resend of a held envelope is a send of
    // its own, so a key can have several sends and as many endings).
    for (k, n) in &rec.sends {
        assert_eq!(rec.endings.get(k), Some(n), "seed {seed}: {k:?} sent {n} times");
    }
    // Promise 2 and the workload: every peer a summary was sent to holds it. (Not every peer of a zone:
    // with a fanout of 6 and 20 peers per zone, one hop reaches only some; forwarding is student 2's.)
    assert_eq!(got, sent, "seed {seed}: delivered {got} of {sent}; {st:?}");
    assert!(st.news > 0 && st.received > 0);
}

#[test]
fn every_link_keeps_its_promises_under_the_workload() {
    for seed in 0..10 {
        let faults = SimFaults { loss_permille: 50, dup_permille: 30, delay_ms: (1, 30) };
        workload(SimLinks::with(seed, faults, LinkTimers::default()), 200, seed);
    }
    // Student 1's TCP link, once merged:
    // workload(TcpLink::bind(..), 200, 1);
}

// ---------------------------------------------------------------------------------------------------
// The same workload on student 1's TCP link (D102), on real sockets
// ---------------------------------------------------------------------------------------------------

/// Several TCP links, one listener each, as one `PeerLink` for the workload: a send leaves through its
/// sender's link, and a poll gathers every link's events.
struct TcpHosts {
    hosts: Vec<TcpLinks>,
    host_of: BTreeMap<PeerId, usize>,
}

impl PeerLink for TcpHosts {
    fn send(&mut self, out: Outgoing) {
        let h = self.host_of[&out.env.from];
        self.hosts[h].send(out);
    }

    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        self.hosts.iter_mut().flat_map(|h| h.poll(now_ms)).collect()
    }
}

/// Short times, as in the link's own tests, so the quiet period at the end is a few seconds.
fn fast() -> TcpConfig {
    TcpConfig {
        timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 },
        connect_timeout_ms: 200,
        backoff_first_ms: 50,
        backoff_max_ms: 200,
        idle_ms: 300,
        stall_ms: 500,
        queue_age_ms: 200,
        inbox_age_ms: 500,
        ..TcpConfig::default()
    }
}

/// 200 peers behind four TCP listeners, in ten zones; 600 reports at full speed (a few thousand
/// summaries and acknowledgements over real sockets), then a quiet period. The link's promises hold from
/// outside, and every peer a summary was sent to holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tcp_link_keeps_its_promises_under_the_workload() {
    let clock = Clock::new();
    let mut hosts = Vec::new();
    for _ in 0..4 {
        let mut link = TcpLinks::start(Some("127.0.0.1:0"), fast()).await.expect("bind a port");
        // A link on the wall clock polls once before its first send.
        assert!(link.poll(clock.ms()).is_empty());
        hosts.push(link);
    }
    let addrs: Vec<String> = hosts.iter().map(|h| h.addr().expect("listening").to_string()).collect();
    let (peers, zones) = (200u64, 10u64);
    let mut host_of = BTreeMap::new();
    for id in 1..=peers {
        let h = (id % 4) as usize;
        hosts[h].add_peer(id);
        host_of.insert(id, h);
    }
    let rec = Recording { inner: TcpHosts { hosts, host_of }, sends: BTreeMap::new(), received: BTreeMap::new(), endings: BTreeMap::new() };
    let mut w = PeerWorld::new(rec, WorldConfig { fanout: 6, ..WorldConfig::default() });
    for id in 1..=peers {
        w.add_peer(id, 1, (id % zones) as ZoneId, &addrs[(id % 4) as usize]);
    }
    for z in 0..zones {
        let who: Vec<(PeerId, String)> = (1..=peers).filter(|id| id % zones == z).map(|id| (id, addrs[(id % 4) as usize].clone())).collect();
        w.set_listeners(z as ZoneId, who);
    }
    let mut rng = SplitMix64::new(7);
    for seq in 1..=600u64 {
        let p = 1 + rng.below(peers);
        let worker = (rng.below(2) == 0).then(|| 1 + rng.below(3) as NodeId);
        w.cloud(p, &change(p, seq, (p % zones) as ZoneId, seq, worker), clock.ms());
        w.poll(clock.ms());
        if seq % 20 == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
    // Quiet: every send ends (delivered, or given up after 1 s and held for another try).
    let quiet_until = clock.ms() + 4_000;
    while clock.ms() < quiet_until || w.held_now() > 0 {
        w.poll(clock.ms());
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        assert!(clock.ms() < quiet_until + 20_000, "held envelopes never drained: {:?}", w.stats());
    }
    let (got, sent) = w.delivery(clock.ms());
    let st = w.stats();
    let rec = w.link();
    let twice: Vec<_> = rec.received.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "received more than once over TCP: {twice:?}");
    for (k, n) in &rec.sends {
        assert_eq!(rec.endings.get(k), Some(n), "{k:?} sent {n} times over TCP");
    }
    assert_eq!(got, sent, "delivered {got} of {sent} over TCP; {st:?}");
    assert!(st.news > 1_000 && st.received > 2_000, "the workload ran: {st:?}");
    let tcp: Vec<_> = rec.inner.hosts.iter().map(|h| h.counters()).collect();
    assert!(tcp.iter().all(|c| c.connects > 0), "every host opened connections: {tcp:?}");
}
