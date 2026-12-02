//! The receipt protocol between peers (design log D101), written once with no I/O and no clock. The
//! fake network (`sim::SimLinks`) and the TCP link (`net::TcpLinks`, D102) both run it, so tests on the
//! fake network exercise the code that runs on the real one. Every call takes `now_ms` and returns what to
//! put on the wire and what to report. The rules, for every peer one link serves:
//!
//! 1. **Send.** A send is pending under `(from, to, id)` and its `Deliver` is transmitted at once, then
//!    again after `first_resend_ms`, each gap twice the last up to `max_resend_ms`. If no `Ack` came
//!    `give_up_ms` after the send, it ends in `GaveUp` and is not transmitted again. A send from a peer
//!    the link does not serve, or one whose frame is over `MAX_P2P_FRAME` (the TCP link would refuse
//!    it), ends in `GaveUp` at once.
//! 2. **The same key again.** A second send of a pending `(from, to, id)` is folded into the first: the
//!    two end together, each with its own event (promise 3).
//! 3. **A `Deliver` arrives.** For a receiver the link does not serve, or an envelope that fails
//!    `Envelope::check`: nothing, no `Ack` (promise 7). Otherwise an `Ack` goes back, and `Received`
//!    only if the receiver does not remember `(from, to, id)`; it remembers it for `remember_ms`.
//! 4. **An `Ack` arrives.** It ends its pending send with `Delivered`; one with no pending send is a stray.
//! 5. **Forget a peer** (its process stopped): its pending sends end with no event (promise 6) and its
//!    memory is gone.

use std::collections::{BTreeMap, BTreeSet};

use super::msg::{Envelope, MsgId, P2pFrame, PeerId, MAX_P2P_FRAME};
use super::{LinkEvent, Outgoing};

/// The protocol's times. Promise 1 needs `remember_ms` to cover `give_up_ms` plus the longest time a
/// frame can spend on the wire; each transport states that bound (`SimLinks` refuses longer delays).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkTimers {
    /// The first resend; each next one waits twice as long, up to `max_resend_ms`.
    pub first_resend_ms: u64,
    pub max_resend_ms: u64,
    /// A send not acknowledged this long after it was made ends in `GaveUp`. Equal to the directory's
    /// `expiry_ms`: when the link gives up, the directory is about to call the peer offline.
    pub give_up_ms: u64,
    /// How long a receiver remembers `(from, to, id)` after its first copy.
    pub remember_ms: u64,
}

impl Default for LinkTimers {
    fn default() -> Self {
        LinkTimers { first_resend_ms: 200, max_resend_ms: 1_600, give_up_ms: 6_000, remember_ms: 12_000 }
    }
}

/// What the protocol did, for tests and measurements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LinkCounters {
    /// `send` calls.
    pub sent: u64,
    /// `Deliver` frames handed to the transport, first copies and resends.
    pub transmitted: u64,
    pub resent: u64,
    pub delivered: u64,
    pub gave_up: u64,
    pub received: u64,
    /// `Deliver`s acknowledged but not passed on: copies the receiver remembered.
    pub duplicates: u64,
    /// `Deliver`s that failed `Envelope::check`.
    pub refused: u64,
    /// `Deliver`s for a receiver this link does not serve.
    pub not_served: u64,
    /// `Ack`s with no pending send: late, after a give-up, or after a restart.
    pub stray_acks: u64,
    /// Sends from a peer this link does not serve.
    pub unknown_sender: u64,
    /// Sends whose frame is over `MAX_P2P_FRAME`.
    pub too_large: u64,
}

/// What a send or a tick asks of the transport.
#[derive(Debug, Default, PartialEq)]
pub struct Step {
    /// Put `P2pFrame::Deliver(o.env)` on the wire to `o.addr`.
    pub transmit: Vec<Outgoing>,
    pub events: Vec<LinkEvent>,
}

/// What a frame's arrival asks of the transport.
#[derive(Debug, Default, PartialEq)]
pub struct Arrival {
    /// The frame to send back to the arriving frame's sender: the `Ack` of a `Deliver`.
    pub reply: Option<P2pFrame>,
    pub events: Vec<LinkEvent>,
}

/// The variant tags in front of the envelope in an encoded `Frame::P2p(P2pFrame::Deliver(..))`, a
/// `u32` each.
const DELIVER_TAGS: usize = 8;

/// Drop the events waiting for a poll that belong to `peer`'s stopped process (rule 5): a `GaveUp`
/// from a send that gave up at once, or anything an arrival produced before the restart. Its sends end
/// with no event (promise 6), these included. Shared by `SimLinks` and the TCP link.
pub fn drop_events_of(events: &mut Vec<LinkEvent>, peer: PeerId) {
    events.retain(|ev| match ev {
        LinkEvent::Received(e) => e.to != peer,
        LinkEvent::Delivered { from, .. } => *from != peer,
        LinkEvent::GaveUp(e) => e.from != peer,
    });
}

/// The length of `net::encode(&Frame::P2p(P2pFrame::Deliver(env)))`, without copying the envelope.
pub fn deliver_len(env: &Envelope) -> usize {
    bincode::serialized_size(env).expect("an envelope serializes") as usize + DELIVER_TAGS
}

/// `(from, to, id)` for a send; `(to, from, id)` in a receiver's memory, so it is grouped by receiver.
type Key = (PeerId, PeerId, MsgId);

#[derive(Debug)]
struct Pending {
    out: Outgoing,
    deadline: u64,
    /// The time of this send's entry in `due`: its next resend, or its deadline.
    next_at: u64,
    /// The last gap between two transmissions.
    gap: u64,
    /// How many sends were folded into this one (rule 2); each gets its own ending.
    ends: u32,
}

/// The receipt protocol for every peer one link serves.
#[derive(Debug)]
pub struct LinkCore {
    timers: LinkTimers,
    served: BTreeSet<PeerId>,
    pending: BTreeMap<Key, Pending>,
    /// One entry per pending send: `(next_at, key)`.
    due: BTreeSet<(u64, Key)>,
    /// What each receiver remembers, keyed `(to, from, id)`, with the time it forgets it.
    seen: BTreeMap<Key, u64>,
    expiries: BTreeSet<(u64, Key)>,
    counters: LinkCounters,
}

impl LinkCore {
    pub fn new(timers: LinkTimers) -> Self {
        assert!(
            timers.first_resend_ms > 0 && timers.first_resend_ms <= timers.max_resend_ms,
            "first_resend_ms must be above 0 and at most max_resend_ms"
        );
        assert!(timers.give_up_ms <= timers.remember_ms, "remember_ms must be at least give_up_ms");
        LinkCore {
            timers,
            served: BTreeSet::new(),
            pending: BTreeMap::new(),
            due: BTreeSet::new(),
            seen: BTreeMap::new(),
            expiries: BTreeSet::new(),
            counters: LinkCounters::default(),
        }
    }

    pub fn timers(&self) -> LinkTimers {
        self.timers
    }

    /// Starts serving `peer`, with no state.
    pub fn serve(&mut self, peer: PeerId) {
        self.served.insert(peer);
    }

    pub fn serves(&self, peer: PeerId) -> bool {
        self.served.contains(&peer)
    }

    /// The peer's process stopped (rule 5). It is still served, by its next process.
    pub fn forget(&mut self, peer: PeerId) {
        let sends: Vec<Key> = self.pending.keys().filter(|k| k.0 == peer).copied().collect();
        for key in sends {
            let p = self.pending.remove(&key).expect("listed above");
            self.due.remove(&(p.next_at, key));
        }
        let memory: Vec<(Key, u64)> = self.seen.iter().filter(|(k, _)| k.0 == peer).map(|(k, &at)| (*k, at)).collect();
        for (key, at) in memory {
            self.seen.remove(&key);
            self.expiries.remove(&(at, key));
        }
    }

    /// The peer left: forgotten, and no longer served.
    pub fn stop_serving(&mut self, peer: PeerId) {
        self.forget(peer);
        self.served.remove(&peer);
    }

    /// Rules 1 and 2.
    pub fn send(&mut self, out: Outgoing, now_ms: u64) -> Step {
        self.counters.sent += 1;
        if !self.served.contains(&out.env.from) {
            self.counters.unknown_sender += 1;
            return self.give_up_at_once(out.env);
        }
        if deliver_len(&out.env) > MAX_P2P_FRAME {
            self.counters.too_large += 1;
            return self.give_up_at_once(out.env);
        }
        let key = (out.env.from, out.env.to, out.env.id);
        if let Some(p) = self.pending.get_mut(&key) {
            p.ends += 1;
            return Step::default();
        }
        let gap = self.timers.first_resend_ms;
        let deadline = now_ms + self.timers.give_up_ms;
        let next_at = (now_ms + gap).min(deadline);
        self.due.insert((next_at, key));
        self.pending.insert(key, Pending { out: out.clone(), deadline, next_at, gap, ends: 1 });
        self.counters.transmitted += 1;
        Step { transmit: vec![out], events: Vec::new() }
    }

    fn give_up_at_once(&mut self, env: Envelope) -> Step {
        self.counters.gave_up += 1;
        Step { transmit: Vec::new(), events: vec![LinkEvent::GaveUp(env)] }
    }

    /// Rules 3 and 4.
    pub fn on_frame(&mut self, frame: P2pFrame, now_ms: u64) -> Arrival {
        match frame {
            P2pFrame::Deliver(env) => self.on_deliver(env, now_ms),
            P2pFrame::Ack { from, to, id } => self.on_ack(from, to, id),
        }
    }

    fn on_deliver(&mut self, env: Envelope, now_ms: u64) -> Arrival {
        self.prune(now_ms);
        if !self.served.contains(&env.to) {
            self.counters.not_served += 1;
            return Arrival::default();
        }
        if env.check().is_err() {
            self.counters.refused += 1;
            return Arrival::default();
        }
        let reply = Some(P2pFrame::Ack { from: env.to, to: env.from, id: env.id });
        let key = (env.to, env.from, env.id);
        if self.remembers(&key, now_ms) {
            self.counters.duplicates += 1;
            return Arrival { reply, events: Vec::new() };
        }
        let forget_at = now_ms + self.timers.remember_ms;
        if let Some(old) = self.seen.insert(key, forget_at) {
            self.expiries.remove(&(old, key));
        }
        self.expiries.insert((forget_at, key));
        self.counters.received += 1;
        Arrival { reply, events: vec![LinkEvent::Received(env)] }
    }

    /// Whether the receiver still remembers this key at `now_ms`, even if `on_tick` has not pruned it.
    fn remembers(&self, key: &Key, now_ms: u64) -> bool {
        self.seen.get(key).map_or(false, |&forget_at| now_ms < forget_at)
    }

    fn on_ack(&mut self, from: PeerId, to: PeerId, id: MsgId) -> Arrival {
        // The Ack's `from` is the receiver and its `to` the sender, so the send's key is `(to, from, id)`.
        let key = (to, from, id);
        let Some(p) = self.pending.remove(&key) else {
            self.counters.stray_acks += 1;
            return Arrival::default();
        };
        self.due.remove(&(p.next_at, key));
        self.counters.delivered += u64::from(p.ends);
        let delivered = LinkEvent::Delivered { from: to, to: from, id };
        Arrival { reply: None, events: vec![delivered; p.ends as usize] }
    }

    /// The resends and give-ups due at or before `now_ms`, each send at most once per call, and the
    /// memory that is old enough to forget.
    pub fn on_tick(&mut self, now_ms: u64) -> Step {
        self.prune(now_ms);
        let mut step = Step::default();
        while let Some(&(at, key)) = self.due.first() {
            if at > now_ms {
                break;
            }
            self.due.pop_first();
            let p = self.pending.get_mut(&key).expect("a timer belongs to a pending send");
            if now_ms >= p.deadline {
                let p = self.pending.remove(&key).expect("just read");
                self.counters.gave_up += u64::from(p.ends);
                for _ in 0..p.ends {
                    step.events.push(LinkEvent::GaveUp(p.out.env.clone()));
                }
                continue;
            }
            p.gap = (p.gap * 2).min(self.timers.max_resend_ms);
            p.next_at = (now_ms + p.gap).min(p.deadline);
            self.due.insert((p.next_at, key));
            step.transmit.push(p.out.clone());
            self.counters.transmitted += 1;
            self.counters.resent += 1;
        }
        step
    }

    /// Forgets what is `remember_ms` old. Done as each `Deliver` arrives and on each tick: on a healthy
    /// link no timer fires (every `Ack` is back before the first resend), and memory must still shrink.
    fn prune(&mut self, now_ms: u64) {
        while let Some(&(at, key)) = self.expiries.first() {
            if at > now_ms {
                break;
            }
            self.expiries.pop_first();
            self.seen.remove(&key);
        }
    }

    /// When `on_tick` next has a resend or a give-up to do. Forgetting old memory is not counted: it
    /// happens as frames arrive, and `on_frame` checks the time itself.
    pub fn next_due(&self) -> Option<u64> {
        self.due.first().map(|&(at, _)| at)
    }

    pub fn counters(&self) -> LinkCounters {
        self.counters
    }

    /// How many `(from, to, id)` the receivers remember now: bounded by what arrived in the last
    /// `remember_ms`. For tests and load runs that watch memory.
    pub fn remembered(&self) -> usize {
        self.seen.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::msg::{Body, IncidentAck};
    use crate::types::{Category, Frame, Incident, IncidentChange, IncidentOutcome, IncidentSpec, IncidentStatus, Plan, RequestId};

    fn env(from: PeerId, to: PeerId, seq: u64) -> Envelope {
        let ack = IncidentAck { incident: RequestId { client: from, seq: 1 }, by: from, version: 1 };
        Envelope { id: MsgId { origin: from, incarnation: 1, seq }, from, to, hops: 0, created_ms: 0, body: Body::IncidentAck(ack) }
    }

    /// An envelope whose frame is over `MAX_P2P_FRAME`: a plan with a long route (`ZoneId` is a `u16`).
    fn big() -> Envelope {
        let id = RequestId { client: 7, seq: 1 };
        let spec = IncidentSpec { reporter: 7, category: Category::Flooding, zone: 3, severity: 4, created_ms: 1_000, ttl_ms: 600_000 };
        let plan = Plan { route: vec![0; 40_000], ..Plan::default() };
        let outcome = IncidentOutcome { worker: 1, attempt: 1, plan };
        let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Planned }, changed_at: 42, outcome: Some(outcome) };
        Envelope { body: Body::Summary(change), ..env(7, 9, 1) }
    }

    fn out(env: Envelope) -> Outgoing {
        Outgoing { addr: format!("peer-{}", env.to), env }
    }

    fn ack(from: PeerId, to: PeerId, id: MsgId) -> P2pFrame {
        P2pFrame::Ack { from, to, id }
    }

    /// A core with the default timers, serving 7, 9 and 11.
    fn core() -> LinkCore {
        let mut c = LinkCore::new(LinkTimers::default());
        for p in [7, 9, 11] {
            c.serve(p);
        }
        c
    }

    /// Ticks at each due time until nothing is due; returns the events with their times.
    fn tick_out(c: &mut LinkCore) -> Vec<(u64, LinkEvent)> {
        let mut events = Vec::new();
        for _ in 0..1_000 {
            let Some(t) = c.next_due() else { return events };
            events.extend(c.on_tick(t).events.into_iter().map(|ev| (t, ev)));
        }
        panic!("the core never ran out of work");
    }

    #[test]
    fn a_send_is_transmitted_at_once_then_resent_until_it_gives_up() {
        let mut c = core();
        let e = env(7, 9, 1);
        assert_eq!(c.send(out(e.clone()), 1_000), Step { transmit: vec![out(e.clone())], events: Vec::new() });
        let (mut resends, mut gave_up) = (Vec::new(), None);
        for _ in 0..20 {
            let Some(t) = c.next_due() else { break };
            let step = c.on_tick(t);
            if !step.transmit.is_empty() {
                assert_eq!(step.transmit, vec![out(e.clone())]);
                resends.push(t);
            }
            if !step.events.is_empty() {
                assert!(step.transmit.is_empty(), "nothing is sent at the deadline");
                assert_eq!(step.events, vec![LinkEvent::GaveUp(e.clone())]);
                gave_up = Some(t);
            }
        }
        assert_eq!(resends, vec![1_200, 1_600, 2_400, 4_000, 5_600]);
        assert_eq!(gave_up, Some(7_000));
        assert_eq!(c.next_due(), None);
        let n = c.counters();
        assert_eq!((n.sent, n.transmitted, n.resent, n.gave_up), (1, 6, 5, 1));
    }

    #[test]
    fn an_ack_ends_a_send_and_a_late_ack_is_a_stray() {
        let mut c = core();
        let e = env(7, 9, 1);
        c.send(out(e.clone()), 1_000);
        let delivered = LinkEvent::Delivered { from: 7, to: 9, id: e.id };
        assert_eq!(c.on_frame(ack(9, 7, e.id), 1_050), Arrival { reply: None, events: vec![delivered] });
        assert_eq!(c.next_due(), None, "a delivered send is not resent");
        assert_eq!(c.on_frame(ack(9, 7, e.id), 1_060), Arrival::default());
        assert_eq!(c.counters().stray_acks, 1);
        // An Ack after the give-up is a stray too: the send already had its ending.
        let f = env(7, 9, 2);
        c.send(out(f.clone()), 2_000);
        assert_eq!(c.on_tick(8_000), Step { transmit: Vec::new(), events: vec![LinkEvent::GaveUp(f.clone())] });
        assert_eq!(c.on_frame(ack(9, 7, f.id), 8_010), Arrival::default());
        assert_eq!(c.counters().stray_acks, 2);
        assert_eq!(c.counters().delivered, 1);
    }

    #[test]
    fn a_second_copy_is_acked_but_not_received_again() {
        let mut c = core();
        let e = env(7, 9, 1);
        let reply = Some(ack(9, 7, e.id));
        let first = c.on_frame(P2pFrame::Deliver(e.clone()), 1_000);
        assert_eq!(first, Arrival { reply: reply.clone(), events: vec![LinkEvent::Received(e.clone())] });
        let copy = c.on_frame(P2pFrame::Deliver(e.clone()), 1_000 + 11_999);
        assert_eq!(copy, Arrival { reply: reply.clone(), events: Vec::new() }, "a copy is acked, not received");
        assert_eq!(c.counters().duplicates, 1);
        let later = c.on_frame(P2pFrame::Deliver(e.clone()), 1_000 + 12_000);
        assert_eq!(later, Arrival { reply, events: vec![LinkEvent::Received(e)] }, "forgotten after remember_ms");
    }

    #[test]
    fn one_id_to_two_receivers_is_received_by_both() {
        let mut c = core();
        let to9 = env(7, 9, 1);
        let to11 = Envelope { to: 11, ..to9.clone() };
        let a = c.on_frame(P2pFrame::Deliver(to9.clone()), 5);
        assert_eq!(a, Arrival { reply: Some(ack(9, 7, to9.id)), events: vec![LinkEvent::Received(to9)] });
        let b = c.on_frame(P2pFrame::Deliver(to11.clone()), 5);
        assert_eq!(b, Arrival { reply: Some(ack(11, 7, to11.id)), events: vec![LinkEvent::Received(to11)] });
    }

    #[test]
    fn a_bad_envelope_gets_no_ack_and_no_event() {
        let mut c = core();
        assert_eq!(c.on_frame(P2pFrame::Deliver(env(7, 9, 0)), 5), Arrival::default(), "seq 0");
        assert_eq!(c.on_frame(P2pFrame::Deliver(env(9, 9, 1)), 5), Arrival::default(), "to itself");
        assert_eq!(c.counters().refused, 2);
        assert_eq!(c.counters().received, 0);
    }

    #[test]
    fn a_deliver_for_a_peer_not_served_gets_no_ack() {
        let mut c = core();
        assert_eq!(c.on_frame(P2pFrame::Deliver(env(7, 13, 1)), 5), Arrival::default());
        assert_eq!(c.counters().not_served, 1);
    }

    #[test]
    fn a_send_from_a_peer_not_served_gives_up_at_once() {
        let mut c = core();
        let e = env(13, 9, 1);
        assert_eq!(c.send(out(e.clone()), 0), Step { transmit: Vec::new(), events: vec![LinkEvent::GaveUp(e)] });
        assert_eq!(c.counters().unknown_sender, 1);
        assert_eq!(c.next_due(), None);
    }

    #[test]
    fn an_envelope_over_the_frame_limit_gives_up_at_once() {
        let mut c = core();
        let e = big();
        assert!(deliver_len(&e) > MAX_P2P_FRAME);
        assert_eq!(c.send(out(e.clone()), 0), Step { transmit: Vec::new(), events: vec![LinkEvent::GaveUp(e)] });
        assert_eq!(c.counters().too_large, 1);
        assert_eq!(c.next_due(), None);
    }

    #[test]
    fn deliver_len_matches_the_encoded_frame() {
        for e in [env(7, 9, 1), big()] {
            assert_eq!(deliver_len(&e), crate::net::encode(&Frame::P2p(P2pFrame::Deliver(e.clone()))).len());
        }
    }

    #[test]
    fn a_second_send_of_a_pending_key_ends_twice_together() {
        let mut c = core();
        let e = env(7, 9, 1);
        assert_eq!(c.send(out(e.clone()), 0).transmit.len(), 1);
        assert_eq!(c.send(out(e.clone()), 10), Step::default(), "the second send is folded into the first");
        let delivered = LinkEvent::Delivered { from: 7, to: 9, id: e.id };
        assert_eq!(c.on_frame(ack(9, 7, e.id), 20).events, vec![delivered.clone(), delivered]);
        let f = env(7, 9, 2);
        c.send(out(f.clone()), 100);
        c.send(out(f.clone()), 150);
        assert_eq!(tick_out(&mut c), vec![(6_100, LinkEvent::GaveUp(f.clone())), (6_100, LinkEvent::GaveUp(f))]);
        let n = c.counters();
        assert_eq!((n.sent, n.delivered, n.gave_up), (4, 2, 2));
    }

    #[test]
    fn forgetting_a_peer_ends_its_sends_silently_and_clears_its_memory() {
        let mut c = core();
        c.send(out(env(7, 9, 1)), 0);
        let from11 = env(11, 9, 1);
        assert_eq!(c.on_frame(P2pFrame::Deliver(from11.clone()), 0).events.len(), 1);
        c.forget(7);
        assert_eq!(c.next_due(), None, "the forgotten send has no timer");
        assert_eq!(c.on_tick(5_000), Step::default(), "and no ending");
        c.forget(9);
        let again = c.on_frame(P2pFrame::Deliver(from11.clone()), 5_000);
        assert_eq!(again.events, vec![LinkEvent::Received(from11.clone())], "the new process has no memory");
        assert!(c.serves(7) && c.serves(9), "a restarted peer is still served");
        c.stop_serving(9);
        assert!(!c.serves(9));
        assert_eq!(c.on_frame(P2pFrame::Deliver(from11), 5_010), Arrival::default());
        assert_eq!(c.counters().not_served, 1);
    }

    #[test]
    fn memory_is_forgotten_as_new_copies_arrive() {
        // On a healthy link no timer ever fires: every Ack is back before the first resend. What a
        // receiver remembers must still be forgotten, as new frames arrive.
        let mut c = core();
        for i in 0..5 {
            c.on_frame(P2pFrame::Deliver(env(7, 9, i + 1)), i * 20_000);
            assert_eq!(c.remembered(), 1, "after copy {}, each older one is past remember_ms", i + 1);
        }
    }

    #[test]
    #[should_panic(expected = "first_resend_ms")]
    fn timers_that_cannot_work_are_refused() {
        LinkCore::new(LinkTimers { first_resend_ms: 0, ..LinkTimers::default() });
    }
}
