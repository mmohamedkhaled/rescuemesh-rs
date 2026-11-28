//! The fake network between peers (design log D101): a `PeerLink` in memory, driven by virtual time,
//! for testing cores and for running many peers in one process until the TCP link exists. It runs the
//! real receipt protocol (`link::LinkCore`) over a wire of frames in flight, so every fault acts on a
//! single `Deliver` or `Ack`. The same seed and the same calls give the same events.
//!
//! What each fault means:
//!
//! - **Addresses.** Several peers can share one address, as behind `PeerHost`. A `Deliver` goes to
//!   `Outgoing::addr` and is lost if `env.to` is not registered there (a stale directory row, a peer
//!   that moved); an `Ack` goes to wherever its `to` is registered. `add_peer` for a registered peer
//!   moves it and keeps its state; `remove_peer` is a peer that left for good.
//! - **Offline** (out of coverage, process still running): frames from or to the peer are lost, and its
//!   own sends end in `GaveUp`.
//! - **Block and cut:** frames on that direction are lost. Blocking `b -> a` loses the `Ack`s of `a`'s
//!   sends to `b`: `b` receives once and `a` gets `GaveUp` (promise 4).
//! - **Restart:** the peer's process stops and starts again: the protocol forgets it (its sends end
//!   with no event, its memory is gone) and frames in flight to it are lost. Its frames already sent may
//!   still arrive. The caller gives the new process a new `MsgIds` with a higher incarnation.
//! - **Loss, duplication, delay and the drop rule** are drawn when a frame is sent. A frame is also
//!   lost if its sender is offline then, or if, when it arrives, its receiver is offline or gone, the
//!   direction is blocked, or (a `Deliver`) the receiver is not at the address.
//!
//! Time: `poll(now)` handles every arrival, resend and give-up due at or before `now`, in time order
//! and each at its own time (an arrival before a timer in the same millisecond), so one poll far ahead
//! gives the same events as many small ones. A send counts from the last poll's time, which starts at
//! 0: on the wall clock, poll once before the first send.

use std::collections::{BTreeMap, BTreeSet};

use super::link::{Arrival, LinkCore, LinkCounters, LinkTimers, Step};
use super::msg::{P2pFrame, PeerId};
use super::{LinkEvent, Outgoing, PeerLink};
use crate::util::SplitMix64;

/// The faults drawn for each frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimFaults {
    /// Each frame, each way, per mille.
    pub loss_permille: u32,
    /// A frame sent twice, each copy with its own delay, per mille.
    pub dup_permille: u32,
    /// Uniform, inclusive. Different delays reorder frames (promise 5). The longest is at most
    /// `remember_ms - give_up_ms`, so that no copy arrives after its receiver forgot it (promise 1).
    pub delay_ms: (u64, u64),
}

impl Default for SimFaults {
    fn default() -> Self {
        SimFaults { loss_permille: 0, dup_permille: 0, delay_ms: (1, 5) }
    }
}

/// The protocol's counts and the wire's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimCounters {
    pub link: LinkCounters,
    /// Frames put on the wire, each copy counted.
    pub delivers_sent: u64,
    pub acks_sent: u64,
    /// The encoded length of each frame put on the wire, as `net::encode` would write it.
    pub bytes_sent: u64,
    /// Frames lost to the loss draw.
    pub lost: u64,
    /// Frames sent twice.
    pub duplicated: u64,
    pub dropped_offline: u64,
    pub dropped_blocked: u64,
    pub dropped_by_rule: u64,
    pub dropped_restart: u64,
    /// Frames whose receiver was not registered at their address, or not at all.
    pub misrouted: u64,
}

/// A test's own loss: `(frame's sender, frame's receiver, frame) -> drop?`, applied as a frame is sent,
/// after the other faults. For a `Deliver` the peers are `env.from` and `env.to`; for an `Ack`, its
/// `from` and `to`.
pub type DropRule = Box<dyn FnMut(PeerId, PeerId, &P2pFrame) -> bool + Send>;

struct InFlight {
    from: PeerId,
    to: PeerId,
    /// Where a `Deliver` was sent; `None` for an `Ack`.
    addr: Option<String>,
    frame: P2pFrame,
}

/// A whole fake world: one `LinkCore` serving every peer, their addresses, and the frames in flight.
pub struct SimLinks {
    now: u64,
    rng: SplitMix64,
    faults: SimFaults,
    core: LinkCore,
    at: BTreeMap<PeerId, String>,
    offline: BTreeSet<PeerId>,
    blocked: BTreeSet<(PeerId, PeerId)>,
    /// Keyed by `(due_ms, seq)`: frames due at the same time arrive in the order they were sent.
    wire: BTreeMap<(u64, u64), InFlight>,
    next_seq: u64,
    rule: Option<DropRule>,
    /// Events not yet returned by `poll`.
    events: Vec<LinkEvent>,
    /// The wire's counts; `counters()` adds the protocol's.
    counters: SimCounters,
}

/// Panics on faults that would break a promise or mean nothing.
fn check_faults(f: &SimFaults, t: &LinkTimers) {
    assert!(f.loss_permille <= 1_000 && f.dup_permille <= 1_000, "fault rates are per mille, at most 1_000: {f:?}");
    assert!(f.delay_ms.0 <= f.delay_ms.1, "delay_ms is (shortest, longest): {f:?}");
    assert!(
        f.delay_ms.1 <= t.remember_ms - t.give_up_ms,
        "a delay longer than remember_ms - give_up_ms ({}) would break promise 1: a copy could arrive after \
         its receiver forgot it",
        t.remember_ms - t.give_up_ms
    );
}

impl SimLinks {
    /// A healthy world: no loss, no duplicates, 1-5 ms delay, the default timers.
    pub fn new(seed: u64) -> Self {
        Self::with(seed, SimFaults::default(), LinkTimers::default())
    }

    pub fn with(seed: u64, faults: SimFaults, timers: LinkTimers) -> Self {
        let core = LinkCore::new(timers);
        check_faults(&faults, &timers);
        SimLinks {
            now: 0,
            rng: SplitMix64::new(seed),
            faults,
            core,
            at: BTreeMap::new(),
            offline: BTreeSet::new(),
            blocked: BTreeSet::new(),
            wire: BTreeMap::new(),
            next_seq: 0,
            rule: None,
            events: Vec::new(),
            counters: SimCounters::default(),
        }
    }

    /// New faults for frames sent from now on; frames in flight keep theirs.
    pub fn set_faults(&mut self, faults: SimFaults) {
        check_faults(&faults, &self.core.timers());
        self.faults = faults;
    }

    /// Registers `peer` at `addr`, or moves it there with its state.
    pub fn add_peer(&mut self, peer: PeerId, addr: &str) {
        if !self.at.contains_key(&peer) {
            self.core.serve(peer);
        }
        self.at.insert(peer, addr.to_string());
    }

    /// The peer left for good.
    pub fn remove_peer(&mut self, peer: PeerId) {
        self.core.stop_serving(peer);
        self.drop_events_of(peer);
        self.at.remove(&peer);
        self.offline.remove(&peer);
    }

    /// Events waiting for the next poll that belong to `peer`'s stopped process: a `GaveUp` from a send
    /// that gave up at once. Its sends end with no event (promise 6), these included.
    fn drop_events_of(&mut self, peer: PeerId) {
        self.events.retain(|ev| match ev {
            LinkEvent::Received(e) => e.to != peer,
            LinkEvent::Delivered { from, .. } => *from != peer,
            LinkEvent::GaveUp(e) => e.from != peer,
        });
    }

    pub fn set_online(&mut self, peer: PeerId, online: bool) {
        if online {
            self.offline.remove(&peer);
        } else {
            self.offline.insert(peer);
        }
    }

    /// Frames from `from` to `to` are lost; the other direction is unchanged.
    pub fn block(&mut self, from: PeerId, to: PeerId) {
        self.blocked.insert((from, to));
    }

    pub fn unblock(&mut self, from: PeerId, to: PeerId) {
        self.blocked.remove(&(from, to));
    }

    /// Both directions between `a` and `b`.
    pub fn cut(&mut self, a: PeerId, b: PeerId) {
        self.block(a, b);
        self.block(b, a);
    }

    pub fn heal(&mut self, a: PeerId, b: PeerId) {
        self.unblock(a, b);
        self.unblock(b, a);
    }

    /// The peer's process stopped and started again.
    pub fn restart(&mut self, peer: PeerId) {
        self.core.forget(peer);
        self.drop_events_of(peer);
        let before = self.wire.len();
        self.wire.retain(|_, f| f.to != peer);
        self.counters.dropped_restart += (before - self.wire.len()) as u64;
    }

    pub fn set_drop_rule(&mut self, rule: Option<DropRule>) {
        self.rule = rule;
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    /// When `poll` next has something to do: now, while events wait to be returned; otherwise the
    /// first arrival or timer.
    pub fn next_due(&self) -> Option<u64> {
        if !self.events.is_empty() {
            return Some(self.now);
        }
        let wire = self.wire.keys().next().map(|&(t, _)| t);
        match (wire, self.core.next_due()) {
            (Some(w), Some(c)) => Some(w.min(c)),
            (w, c) => w.or(c),
        }
    }

    pub fn counters(&self) -> SimCounters {
        SimCounters { link: self.core.counters(), ..self.counters }
    }

    /// Puts one frame on the wire from `from` to `to`, drawing its faults.
    fn put(&mut self, from: PeerId, to: PeerId, addr: Option<String>, frame: P2pFrame) {
        if self.offline.contains(&from) {
            self.counters.dropped_offline += 1;
            return;
        }
        if self.rng.below(1_000) < u64::from(self.faults.loss_permille) {
            self.counters.lost += 1;
            return;
        }
        if let Some(rule) = self.rule.as_mut() {
            if rule(from, to, &frame) {
                self.counters.dropped_by_rule += 1;
                return;
            }
        }
        let copies = if self.rng.below(1_000) < u64::from(self.faults.dup_permille) {
            self.counters.duplicated += 1;
            2
        } else {
            1
        };
        // As `net::encode` writes it: the `Frame::P2p` tag (a `u32`), then the P2P frame.
        let len = bincode::serialized_size(&frame).expect("a frame serializes") + 4;
        let (shortest, longest) = self.faults.delay_ms;
        for _ in 0..copies {
            let due = self.now + self.rng.range(shortest, longest + 1);
            match frame {
                P2pFrame::Deliver(_) => self.counters.delivers_sent += 1,
                P2pFrame::Ack { .. } => self.counters.acks_sent += 1,
            }
            self.counters.bytes_sent += len;
            self.wire.insert((due, self.next_seq), InFlight { from, to, addr: addr.clone(), frame: frame.clone() });
            self.next_seq += 1;
        }
    }

    /// What the protocol asked for: frames to put on the wire, and events for the next poll.
    fn apply(&mut self, step: Step) {
        for o in step.transmit {
            let (from, to) = (o.env.from, o.env.to);
            self.put(from, to, Some(o.addr), P2pFrame::Deliver(o.env));
        }
        self.events.extend(step.events);
    }

    /// A frame reaches its receiver, or is lost on the way.
    fn arrive(&mut self, f: InFlight) {
        let there = match &f.frame {
            P2pFrame::Deliver(_) => self.at.get(&f.to) == f.addr.as_ref(),
            P2pFrame::Ack { .. } => self.at.contains_key(&f.to),
        };
        if !there {
            self.counters.misrouted += 1;
            return;
        }
        if self.offline.contains(&f.to) {
            self.counters.dropped_offline += 1;
            return;
        }
        if self.blocked.contains(&(f.from, f.to)) {
            self.counters.dropped_blocked += 1;
            return;
        }
        let Arrival { reply, events } = self.core.on_frame(f.frame, self.now);
        self.events.extend(events);
        if let Some(reply) = reply {
            self.put(f.to, f.from, None, reply);
        }
    }
}

impl PeerLink for SimLinks {
    fn send(&mut self, out: Outgoing) {
        let step = self.core.send(out, self.now);
        self.apply(step);
    }

    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        let now = now_ms.max(self.now);
        loop {
            let wire = self.wire.keys().next().map(|&(t, _)| t).filter(|&t| t <= now);
            let timer = self.core.next_due().filter(|&t| t <= now);
            // In the same millisecond an arrival comes first, so an Ack that arrives at the give-up
            // time still counts.
            let arrival_first = match (wire, timer) {
                (None, None) => break,
                (Some(w), Some(t)) => w <= t,
                (Some(_), None) => true,
                (None, Some(_)) => false,
            };
            if arrival_first {
                let ((due, _), frame) = self.wire.pop_first().expect("just looked");
                self.now = due;
                self.arrive(frame);
            } else {
                let due = timer.expect("not an arrival");
                self.now = due;
                let step = self.core.on_tick(due);
                self.apply(step);
            }
        }
        self.now = now;
        std::mem::take(&mut self.events)
    }
}
