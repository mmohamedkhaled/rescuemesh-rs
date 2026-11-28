//! `SimLinks`, the fake network between peers (design log D101): each promise of the peer contract
//! (D100) under the fault that tests it, and the faults themselves.

use std::collections::{BTreeMap, BTreeSet};

use rescuemesh::net::encode;
use rescuemesh::peer::link::{deliver_len, LinkTimers};
use rescuemesh::peer::msg::{Body, Envelope, IncidentAck, MsgId, MsgIds, P2pFrame, PeerId};
use rescuemesh::peer::sim::{DropRule, SimCounters, SimFaults, SimLinks};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::{Category, Frame, Incident, IncidentChange, IncidentOutcome, IncidentSpec, IncidentStatus, Plan, RequestId};
use rescuemesh::util::SplitMix64;

fn env(ids: &mut MsgIds, from: PeerId, to: PeerId) -> Envelope {
    let ack = IncidentAck { incident: RequestId { client: from, seq: 1 }, by: from, version: 1 };
    Envelope { id: ids.fresh(), from, to, hops: 0, created_ms: 0, body: Body::IncidentAck(ack) }
}

fn out(addr: &str, env: &Envelope) -> Outgoing {
    Outgoing { addr: addr.to_string(), env: env.clone() }
}

fn addr(p: PeerId) -> String {
    format!("peer-{p}")
}

/// A world with these faults, each peer at `peer-<id>`, polled once at 0 so it is ready to send.
fn world(seed: u64, faults: SimFaults, peers: &[PeerId]) -> SimLinks {
    let mut link = SimLinks::with(seed, faults, LinkTimers::default());
    for &p in peers {
        link.add_peer(p, &addr(p));
    }
    assert_eq!(link.poll(0), Vec::new());
    link
}

/// Polls at each time something is due up to `until`, then at `until`: the events with their times.
fn run_to(link: &mut SimLinks, until: u64) -> Vec<(u64, LinkEvent)> {
    let mut log = Vec::new();
    for _ in 0..10_000_000 {
        match link.next_due() {
            Some(t) if t <= until => log.extend(link.poll(t).into_iter().map(|ev| (t, ev))),
            _ => {
                log.extend(link.poll(until).into_iter().map(|ev| (until, ev)));
                return log;
            }
        }
    }
    panic!("the link never ran out of work before {until}");
}

fn events(log: Vec<(u64, LinkEvent)>) -> Vec<LinkEvent> {
    log.into_iter().map(|(_, ev)| ev).collect()
}

/// 50 sends among five peers under loss, duplication and delay, run to 10 s.
fn noisy_run(seed: u64) -> Vec<(u64, LinkEvent)> {
    let peers = [1, 2, 3, 4, 5];
    let mut link = world(seed, SimFaults { loss_permille: 200, dup_permille: 200, delay_ms: (1, 50) }, &peers);
    let mut ids: Vec<MsgIds> = peers.iter().map(|&p| MsgIds::new(p, 1)).collect();
    for i in 0..50 {
        let (from, to) = (peers[i % 5], peers[(i % 5 + 1 + (i / 5) % 4) % 5]);
        let e = env(&mut ids[i % 5], from, to);
        link.send(out(&addr(to), &e));
    }
    run_to(&mut link, 10_000)
}

#[test]
fn the_same_seed_gives_the_same_events() {
    let first = noisy_run(1);
    assert!(first.len() >= 90, "every send has an ending, and most are received");
    assert_eq!(first, noisy_run(1));
    assert_ne!(first, noisy_run(2));
}

#[test]
fn delay_reorders_envelopes_between_two_peers() {
    let mut link = world(3, SimFaults { delay_ms: (1, 100), ..SimFaults::default() }, &[7, 9]);
    let mut ids = MsgIds::new(7, 1);
    for _ in 0..50 {
        let e = env(&mut ids, 7, 9);
        link.send(out("peer-9", &e));
    }
    let seqs: Vec<u64> = events(run_to(&mut link, 10_000))
        .into_iter()
        .filter_map(|ev| match ev {
            LinkEvent::Received(e) => Some(e.id.seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs.len(), 50);
    assert!(seqs.windows(2).any(|w| w[0] > w[1]), "promise 5: no order, {seqs:?}");
}

#[test]
fn an_offline_receiver_ends_in_gave_up_then_delivers_when_back() {
    let mut link = world(4, SimFaults::default(), &[7, 9]);
    let mut ids = MsgIds::new(7, 1);
    link.set_online(9, false);
    let e = env(&mut ids, 7, 9);
    link.send(out("peer-9", &e));
    assert_eq!(run_to(&mut link, 5_999), Vec::new());
    assert_eq!(run_to(&mut link, 6_000), vec![(6_000, LinkEvent::GaveUp(e))]);
    link.set_online(9, true);
    let f = env(&mut ids, 7, 9);
    link.send(out("peer-9", &f));
    let after = events(run_to(&mut link, 6_020));
    assert!(after.contains(&LinkEvent::Received(f.clone())), "{after:?}");
    assert!(after.contains(&LinkEvent::Delivered { from: 7, to: 9, id: f.id }), "{after:?}");
}

#[test]
fn lost_acks_give_one_received_and_gave_up() {
    let mut link = world(5, SimFaults::default(), &[7, 9]);
    link.block(9, 7);
    let e = env(&mut MsgIds::new(7, 1), 7, 9);
    link.send(out("peer-9", &e));
    assert_eq!(events(run_to(&mut link, 6_000)), vec![LinkEvent::Received(e.clone()), LinkEvent::GaveUp(e.clone())], "promise 4");
    let n = link.counters();
    assert_eq!(n.link.duplicates, 5, "the five resends were copies");
    assert_eq!(n.dropped_blocked, 6, "every Ack was lost");
    assert_eq!((n.delivers_sent, n.acks_sent), (6, 6));
    let ack_len = encode(&Frame::P2p(P2pFrame::Ack { from: 9, to: 7, id: e.id })).len();
    assert_eq!(n.bytes_sent, 6 * (deliver_len(&e) + ack_len) as u64);
}

#[test]
fn one_id_to_two_peers_at_one_address_reaches_both() {
    let mut link = SimLinks::new(6);
    link.add_peer(7, "peer-7");
    link.add_peer(9, "host-a");
    link.add_peer(11, "host-a");
    link.poll(0);
    let to9 = env(&mut MsgIds::new(7, 1), 7, 9);
    let to11 = Envelope { to: 11, ..to9.clone() };
    link.send(out("host-a", &to9));
    link.send(out("host-a", &to11));
    let got = events(run_to(&mut link, 1_000));
    assert_eq!(got.len(), 4, "{got:?}");
    for e in [&to9, &to11] {
        assert!(got.contains(&LinkEvent::Received(e.clone())), "{got:?}");
        assert!(got.contains(&LinkEvent::Delivered { from: 7, to: e.to, id: e.id }), "{got:?}");
    }
}

#[test]
fn a_bad_envelope_is_never_received_and_its_sender_gives_up() {
    let mut link = world(7, SimFaults::default(), &[7, 9]);
    let e = env(&mut MsgIds::new(7, 0), 7, 9);
    link.send(out("peer-9", &e));
    assert_eq!(run_to(&mut link, 6_000), vec![(6_000, LinkEvent::GaveUp(e))], "promise 7");
    assert_eq!(link.counters().link.refused, 6);
}

#[test]
fn a_send_to_an_old_address_gives_up() {
    let mut link = world(8, SimFaults::default(), &[7]);
    link.add_peer(9, "a");
    link.add_peer(9, "b");
    let mut ids = MsgIds::new(7, 1);
    let old = env(&mut ids, 7, 9);
    link.send(out("a", &old));
    assert_eq!(run_to(&mut link, 6_000), vec![(6_000, LinkEvent::GaveUp(old))]);
    assert_eq!(link.counters().misrouted, 6);
    let new = env(&mut ids, 7, 9);
    link.send(out("b", &new));
    assert!(events(run_to(&mut link, 7_000)).contains(&LinkEvent::Delivered { from: 7, to: 9, id: new.id }));
}

#[test]
fn a_restart_ends_pending_sends_with_no_event() {
    let mut link = world(9, SimFaults::default(), &[7, 9]);
    link.set_online(9, false);
    link.send(out("peer-9", &env(&mut MsgIds::new(7, 1), 7, 9)));
    assert_eq!(link.poll(100), Vec::new());
    link.restart(7);
    assert_eq!(run_to(&mut link, 20_000), Vec::new(), "promise 6");
}

/// 30 sends among three peers under loss, duplication and delay, made at 0.
fn thirty_sends(seed: u64) -> SimLinks {
    let peers = [1, 2, 3];
    let mut link = world(seed, SimFaults { loss_permille: 100, dup_permille: 100, delay_ms: (1, 30) }, &peers);
    let mut ids: Vec<MsgIds> = peers.iter().map(|&p| MsgIds::new(p, 1)).collect();
    for i in 0..30 {
        let (from, to) = (peers[i % 3], peers[(i + 1) % 3]);
        let e = env(&mut ids[i % 3], from, to);
        link.send(out(&addr(to), &e));
    }
    link
}

#[test]
fn one_long_poll_matches_many_short_ones() {
    let mut short = thirty_sends(10);
    let mut each_ms = Vec::new();
    for t in 1..=20_000 {
        each_ms.extend(short.poll(t));
    }
    let once = thirty_sends(10).poll(20_000);
    assert!(once.len() >= 30);
    assert_eq!(each_ms, once);
}

#[test]
fn a_poll_on_the_wall_clock_jumps_straight_there() {
    let mut link = world(11, SimFaults::default(), &[7, 9]);
    let t0 = 1_700_000_000_000;
    assert_eq!(link.poll(t0), Vec::new());
    assert_eq!(link.now(), t0);
    assert_eq!(link.poll(5), Vec::new());
    assert_eq!(link.now(), t0, "a poll back in time changes nothing");
    link.set_online(9, false);
    let e = env(&mut MsgIds::new(7, 1), 7, 9);
    link.send(out("peer-9", &e));
    assert_eq!(run_to(&mut link, t0 + 6_000), vec![(t0 + 6_000, LinkEvent::GaveUp(e))]);
}

#[test]
fn an_ack_that_arrives_at_the_deadline_counts() {
    let mut link = world(12, SimFaults { delay_ms: (700, 700), ..SimFaults::default() }, &[7, 9]);
    let mut dropped = 0;
    // Lose the first five Delivers: the sixth leaves at 4 600, arrives at 5 300, and its Ack at 6 000.
    let rule: DropRule = Box::new(move |_, _, frame| {
        let drop = matches!(frame, P2pFrame::Deliver(_)) && dropped < 5;
        dropped += usize::from(drop);
        drop
    });
    link.set_drop_rule(Some(rule));
    let e = env(&mut MsgIds::new(7, 1), 7, 9);
    link.send(out("peer-9", &e));
    let expected = vec![(5_300, LinkEvent::Received(e.clone())), (6_000, LinkEvent::Delivered { from: 7, to: 9, id: e.id })];
    assert_eq!(run_to(&mut link, 10_000), expected);
    assert_eq!(link.counters().dropped_by_rule, 5);
}

#[test]
#[should_panic(expected = "remember_ms")]
fn a_delay_longer_than_the_memory_is_refused() {
    SimLinks::with(1, SimFaults { delay_ms: (1, 6_001), ..SimFaults::default() }, LinkTimers::default());
}

#[test]
fn refused_fault_settings() {
    let ok = SimFaults { delay_ms: (1, 6_000), loss_permille: 1_000, dup_permille: 1_000 };
    SimLinks::with(1, ok, LinkTimers::default());
    let bad = [
        SimFaults { delay_ms: (5, 1), ..SimFaults::default() },
        SimFaults { loss_permille: 1_001, ..SimFaults::default() },
        SimFaults { dup_permille: 1_001, ..SimFaults::default() },
    ];
    for f in bad {
        assert!(std::panic::catch_unwind(|| SimLinks::with(1, f, LinkTimers::default())).is_err(), "{f:?}");
    }
    let set = std::panic::catch_unwind(|| {
        let mut link = SimLinks::new(1);
        link.set_faults(SimFaults { delay_ms: (1, 6_001), ..SimFaults::default() });
    });
    assert!(set.is_err(), "set_faults checks the bound too");
}

#[test]
fn a_restarted_receiver_receives_a_resend_again() {
    let mut link = world(13, SimFaults { delay_ms: (100, 100), ..SimFaults::default() }, &[7, 9]);
    link.block(9, 7);
    let e = env(&mut MsgIds::new(7, 1), 7, 9);
    link.send(out("peer-9", &e));
    // Received at 100; the copy sent at 200 is a duplicate; the one sent at 600 is in flight at 650.
    assert_eq!(run_to(&mut link, 650), vec![(100, LinkEvent::Received(e.clone()))]);
    link.restart(9);
    link.unblock(9, 7);
    let expected = vec![(1_500, LinkEvent::Received(e.clone())), (1_600, LinkEvent::Delivered { from: 7, to: 9, id: e.id })];
    assert_eq!(run_to(&mut link, 3_000), expected, "the new process received the resend of 1 400 again");
    let n = link.counters();
    assert_eq!((n.dropped_restart, n.link.duplicates), (1, 1));
}

#[test]
fn a_removed_peer_neither_sends_nor_receives() {
    let mut link = world(14, SimFaults::default(), &[7, 9]);
    link.remove_peer(9);
    let from9 = env(&mut MsgIds::new(9, 1), 9, 7);
    link.send(out("peer-7", &from9));
    assert_eq!(link.poll(0), vec![LinkEvent::GaveUp(from9)], "a send from a peer that left");
    let to9 = env(&mut MsgIds::new(7, 1), 7, 9);
    link.send(out("peer-9", &to9));
    assert_eq!(run_to(&mut link, 6_000), vec![(6_000, LinkEvent::GaveUp(to9))]);
    assert_eq!(link.counters().misrouted, 6);
}

/// An envelope over `MAX_P2P_FRAME` (a plan with a long route), whose send gives up at once.
fn too_large(ids: &mut MsgIds, from: PeerId, to: PeerId) -> Envelope {
    let id = RequestId { client: from, seq: 1 };
    let spec = IncidentSpec { reporter: from, category: Category::Flooding, zone: 3, severity: 4, created_ms: 0, ttl_ms: 600_000 };
    let plan = Plan { route: vec![0; 40_000], ..Plan::default() };
    let outcome = IncidentOutcome { worker: 1, attempt: 1, plan };
    let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Planned }, changed_at: 1, outcome: Some(outcome) };
    Envelope { body: Body::Summary(change), ..env(ids, from, to) }
}

#[test]
fn a_restart_or_leave_drops_an_ending_not_yet_polled() {
    let mut link = world(15, SimFaults::default(), &[7, 9]);
    let mut ids = MsgIds::new(7, 1);
    let e = too_large(&mut ids, 7, 9);
    link.send(out("peer-9", &e));
    assert_eq!(link.poll(0), vec![LinkEvent::GaveUp(e)], "a send too large gives up at the next poll");
    link.send(out("peer-9", &too_large(&mut ids, 7, 9)));
    link.restart(7);
    assert_eq!(link.poll(0), Vec::new(), "promise 6: the old process's send ends with no event");
    link.send(out("peer-9", &too_large(&mut ids, 7, 9)));
    link.remove_peer(7);
    assert_eq!(link.poll(0), Vec::new(), "nor does the send of a peer that left");
}

#[test]
fn simlinks_can_move_into_a_task() {
    fn is_send<T: Send>() {}
    is_send::<SimLinks>();
}

// ---------------------------------------------------------------------------
// The randomized invariant test and the storm
// ---------------------------------------------------------------------------

const SEEDS: u64 = 50;
const PEERS: u64 = 20;
/// Random faults and actions until here, then a quiet period with good sends until `QUIET_END_MS`.
const CHAOS_MS: u64 = 30_000;
const QUIET_END_MS: u64 = 31_000;
/// Every send has had time to end: the last one is made before 31 000 and gives up 6 s later.
const RUN_END_MS: u64 = 40_000;

struct Sent {
    /// The sender's incarnation when it sent.
    incarnation: u64,
    quiet: bool,
    endings: u32,
    delivered: bool,
}

/// What the test saw, checked as each event arrives and at the end.
#[derive(Default)]
struct Book {
    sends: BTreeMap<(PeerId, PeerId, MsgId), Sent>,
    /// `(to, to's incarnation, from, id)` for each `Received`.
    received: BTreeSet<(PeerId, u64, PeerId, MsgId)>,
    /// `(from, to, id)` received by any incarnation of `to`.
    got: BTreeSet<(PeerId, PeerId, MsgId)>,
}

impl Book {
    fn ending(&mut self, seed: u64, key: (PeerId, PeerId, MsgId), delivered: bool, inc: &BTreeMap<PeerId, u64>) {
        let sent = self.sends.get_mut(&key).unwrap_or_else(|| panic!("seed {seed}: an ending for a send never made: {key:?}"));
        assert_eq!(sent.incarnation, inc[&key.0], "seed {seed}: an ending after its sender restarted (promise 6): {key:?}");
        sent.endings += 1;
        sent.delivered |= delivered;
        assert_eq!(sent.endings, 1, "seed {seed}: two endings for one send (promise 3): {key:?}");
    }

    fn event(&mut self, seed: u64, ev: LinkEvent, inc: &BTreeMap<PeerId, u64>) {
        match ev {
            LinkEvent::Received(e) => {
                assert_eq!(e.check(), Ok(()), "seed {seed}: a Received envelope failed check (promise 7)");
                let first = self.received.insert((e.to, inc[&e.to], e.from, e.id));
                assert!(first, "seed {seed}: {:?} received twice by one process (promise 1)", (e.from, e.to, e.id));
                self.got.insert((e.from, e.to, e.id));
            }
            LinkEvent::Delivered { from, to, id } => {
                assert!(self.got.contains(&(from, to, id)), "seed {seed}: Delivered but never received: {:?}", (from, to, id));
                self.ending(seed, (from, to, id), true, inc);
            }
            LinkEvent::GaveUp(e) => self.ending(seed, (e.from, e.to, e.id), false, inc),
        }
    }
}

/// Polls at each due time up to `until`, handing each event to `f`.
fn drive(link: &mut SimLinks, until: u64, mut f: impl FnMut(LinkEvent)) {
    loop {
        let t = match link.next_due() {
            Some(t) if t <= until => t,
            _ => until,
        };
        link.poll(t).into_iter().for_each(&mut f);
        if t == until {
            return;
        }
    }
}

/// One seed. Returns the link's counters and the number of restarts, so that the caller can check
/// that every fault really happened somewhere.
fn invariant_run(seed: u64) -> (SimCounters, u64) {
    let mut rng = SplitMix64::new(seed ^ 0x5EED);
    let faults = SimFaults { loss_permille: rng.below(301) as u32, dup_permille: rng.below(201) as u32, delay_ms: (1, 1 + rng.below(200)) };
    let mut link = SimLinks::with(seed, faults, LinkTimers::default());
    let peers: Vec<PeerId> = (1..=PEERS).collect();
    let mut addr_of: BTreeMap<PeerId, String> = peers.iter().map(|&p| (p, format!("host-{}", p % 4))).collect();
    for (&p, a) in &addr_of {
        link.add_peer(p, a);
    }
    let mut inc: BTreeMap<PeerId, u64> = peers.iter().map(|&p| (p, 1)).collect();
    let mut ids: BTreeMap<PeerId, MsgIds> = peers.iter().map(|&p| (p, MsgIds::new(p, 1))).collect();
    let (mut offline, mut blocked) = (BTreeSet::new(), BTreeSet::new());
    let mut book = Book::default();
    let mut restarts = 0;
    let pick = |rng: &mut SplitMix64| 1 + rng.below(PEERS);

    let mut t = 0;
    while t < QUIET_END_MS {
        drive(&mut link, t, |ev| book.event(seed, ev, &inc));
        if t == CHAOS_MS {
            link.set_faults(SimFaults::default());
            for p in std::mem::take(&mut offline) {
                link.set_online(p, true);
            }
            for (a, b) in std::mem::take(&mut blocked) {
                link.unblock(a, b);
            }
        }
        let quiet = t >= CHAOS_MS;
        let sends = if quiet { 1 } else { 1 + rng.below(3) };
        for _ in 0..sends {
            let from = pick(&mut rng);
            let mut to = pick(&mut rng);
            while to == from {
                to = pick(&mut rng);
            }
            let mut e = env(ids.get_mut(&from).expect("a peer"), from, to);
            if !quiet && rng.below(100) < 2 {
                e.id.incarnation = 0; // a bad envelope: it must never be received
            }
            book.sends.insert((from, to, e.id), Sent { incarnation: inc[&from], quiet, endings: 0, delivered: false });
            link.send(out(&addr_of[&to], &e));
        }
        if !quiet {
            if rng.below(100) < 3 {
                let p = pick(&mut rng);
                let back = offline.remove(&p);
                if !back {
                    offline.insert(p);
                }
                link.set_online(p, back);
            }
            if rng.below(100) < 3 {
                let (a, b) = (pick(&mut rng), pick(&mut rng));
                if blocked.remove(&(a, b)) {
                    link.unblock(a, b);
                } else {
                    blocked.insert((a, b));
                    link.block(a, b);
                }
            }
            if rng.below(100) < 1 {
                let p = pick(&mut rng);
                link.restart(p);
                let next = inc[&p] + 1;
                inc.insert(p, next);
                ids.insert(p, MsgIds::new(p, next));
                restarts += 1;
            }
            if rng.below(100) < 1 {
                let p = pick(&mut rng);
                let a = format!("host-{}", rng.below(4));
                link.add_peer(p, &a);
                addr_of.insert(p, a);
            }
        }
        t += 100;
    }
    drive(&mut link, RUN_END_MS, |ev| book.event(seed, ev, &inc));

    for (key, sent) in &book.sends {
        if sent.incarnation == inc[&key.0] {
            assert_eq!(sent.endings, 1, "seed {seed}: a send with no ending (promise 3): {key:?}");
        }
        if sent.quiet {
            assert!(sent.delivered && book.got.contains(key), "seed {seed}: a quiet send was not delivered (promise 2): {key:?}");
        }
    }
    (link.counters(), restarts)
}

/// Student 1's invariant (D101): every message reaches the application at most once, and it arrives
/// once both ends are reachable long enough, under random loss, duplication, delay, offline peers,
/// one-way blocks, restarts and moves. Each run is reproducible from its seed.
#[test]
fn delivery_invariant_holds_under_random_faults() {
    let (mut total, mut restarts) = (SimCounters::default(), 0);
    for seed in 0..SEEDS {
        let (n, r) = invariant_run(seed);
        restarts += r;
        total.lost += n.lost;
        total.duplicated += n.duplicated;
        total.dropped_offline += n.dropped_offline;
        total.dropped_blocked += n.dropped_blocked;
        total.misrouted += n.misrouted;
        total.link.refused += n.link.refused;
        total.link.duplicates += n.link.duplicates;
        total.link.gave_up += n.link.gave_up;
        total.link.stray_acks += n.link.stray_acks;
    }
    // Every fault happened somewhere, so the test did not pass by never meeting one.
    let n = total;
    for (what, count) in [
        ("lost", n.lost),
        ("duplicated", n.duplicated),
        ("dropped offline", n.dropped_offline),
        ("dropped blocked", n.dropped_blocked),
        ("misrouted", n.misrouted),
        ("refused", n.link.refused),
        ("duplicates", n.link.duplicates),
        ("gave up", n.link.gave_up),
        ("stray acks", n.link.stray_acks),
        ("restarts", restarts),
    ] {
        assert!(count > 0, "no {what} in {SEEDS} seeds");
    }
}

/// Student 2's storm at the size the plan names: 1 000 peers, 100 000 sends, 10% loss each way.
#[test]
fn a_storm_of_1000_peers_ends_every_send() {
    let mut link = SimLinks::with(7, SimFaults { loss_permille: 100, dup_permille: 0, delay_ms: (1, 20) }, LinkTimers::default());
    let mut rng = SplitMix64::new(77);
    let host = |p: PeerId| format!("host-{}", p % 50);
    for p in 1..=1_000 {
        link.add_peer(p, &host(p));
    }
    link.poll(0);
    let mut endings: BTreeMap<(PeerId, PeerId, MsgId), u32> = BTreeMap::new();
    for from in 1..=1_000 {
        let mut ids = MsgIds::new(from, 1);
        for _ in 0..100 {
            let mut to = 1 + rng.below(1_000);
            while to == from {
                to = 1 + rng.below(1_000);
            }
            let e = env(&mut ids, from, to);
            endings.insert((from, to, e.id), 0);
            link.send(out(&host(to), &e));
        }
    }
    let (mut delivered, mut received) = (0, BTreeSet::new());
    for (_, ev) in run_to(&mut link, 10_000) {
        let key = match ev {
            LinkEvent::Received(e) => {
                assert!(received.insert((e.from, e.to, e.id)), "received twice");
                continue;
            }
            LinkEvent::Delivered { from, to, id } => {
                delivered += 1;
                (from, to, id)
            }
            LinkEvent::GaveUp(e) => (e.from, e.to, e.id),
        };
        *endings.get_mut(&key).expect("a send of this test") += 1;
    }
    assert_eq!(endings.len(), 100_000);
    assert!(endings.values().all(|&n| n == 1), "every send has exactly one ending");
    assert!(delivered >= 99_900, "{delivered} delivered");
}
