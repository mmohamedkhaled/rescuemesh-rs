//! The peers of the Phase 2 workload (design log D152): many peers in one process, each with its own
//! incident view (`state::IncidentView`), over any `PeerLink` (`sim::SimLinks` now, the TCP link once it
//! exists), with no I/O and no clock. `rm-load --peers` drives it with the real cloud and directory; the
//! tests drive it on virtual time.
//!
//! What a peer does here:
//! - **News from the cloud** (`cloud`): the plan answered to its own request, or a `changes_since`
//!   answer after it was offline. Its view takes it in, and if it is news the peer tells its zone.
//! - **A report of its own** (`report`): taken in as `Source::Local` (speculative), and told.
//! - **Telling the zone:** the summaries of the incident (`IncidentView::summaries`) go to at most
//!   `fanout` of the listeners of the incident's zone (`set_listeners`, from the directory's
//!   `Query::Listening`). A receiver takes each in as `Source::Peer` and acknowledges news to the
//!   incident's reporter with a `Body::IncidentAck`.
//! - **Offline and back** (`set_online`): what the link gave up on is held for its receiver, and sent
//!   again when it is back, then taken in as `Source::Held`.
//!
//! **Stand-ins.** Two parts belong to other roles and are not built yet; this module has the simplest
//! version of each, to be replaced by theirs:
//! - *dissemination* (student 2, `peer::gossip`): one hop, no forwarding, no seen set (the view's own
//!   `Applied` says what is a duplicate);
//! - *the pending store* (student 3, `peer::pending`): per receiver, the newest envelope per incident
//!   and kind, at most `max_held`, the oldest dropped first; sent again when the receiver comes back,
//!   and every `retry_held_ms` while it is online.

use std::collections::{BTreeMap, BTreeSet};

use super::msg::{Body, Envelope, IncidentAck, MsgId, MsgIds, PeerId};
use super::state::{Applied, IncidentView, Source};
use super::{LinkEvent, Outgoing, PeerLink};
use crate::types::{IncidentChange, NodeId, RequestId, ZoneId};
use crate::util::mix;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorldConfig {
    /// Most listeners one summary is sent to.
    pub fanout: usize,
    /// Most envelopes held for one receiver.
    pub max_held: usize,
    /// How often held envelopes for an online receiver are tried again.
    pub retry_held_ms: u64,
}

impl Default for WorldConfig {
    fn default() -> Self {
        WorldConfig { fanout: 8, max_held: 256, retry_held_ms: 2_000 }
    }
}

/// What the peers did, for the workload's measurements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorldStats {
    pub summaries_sent: u64,
    pub acks_sent: u64,
    /// Envelopes received (the link's first copy from each sender).
    pub received: u64,
    /// Summaries that were news to their receiver, and those that were not (the application's
    /// duplicates: the same incident from two senders, or an older version).
    pub news: u64,
    pub duplicates: u64,
    pub acks_received: u64,
    pub delivered: u64,
    pub gave_up: u64,
    /// Envelopes held for a receiver, replaced by a newer one (obsolete), dropped over `max_held`,
    /// sent again, and received from the store.
    pub held: u64,
    pub held_obsolete: u64,
    pub held_dropped: u64,
    pub held_resent: u64,
    pub held_received: u64,
    /// Sends a stopped peer had not seen end, moved to the store (`stop_peer`).
    pub stopped_sends: u64,
}

struct Peer {
    zone: ZoneId,
    online: bool,
    addr: String,
    ids: MsgIds,
    view: IncidentView,
}

/// The kind of a held envelope: one summary and one acknowledgement per incident.
fn held_key(env: &Envelope) -> Option<(RequestId, u8)> {
    match &env.body {
        Body::Summary(c) => Some((c.incident.id, 0)),
        Body::IncidentAck(a) => Some((a.incident, 1)),
    }
}

/// Whether `new` makes `old` obsolete.
fn newer_or_same(new: &Envelope, old: &Envelope) -> bool {
    match (&new.body, &old.body) {
        (Body::Summary(n), Body::Summary(o)) => n.changed_at >= o.changed_at,
        (Body::IncidentAck(n), Body::IncidentAck(o)) => n.version >= o.version,
        _ => true,
    }
}

pub struct PeerWorld<L: PeerLink> {
    link: L,
    cfg: WorldConfig,
    peers: BTreeMap<PeerId, Peer>,
    listeners: BTreeMap<ZoneId, Vec<(PeerId, String)>>,
    /// Per receiver, by `(incident, kind)`.
    held: BTreeMap<PeerId, BTreeMap<(RequestId, u8), Envelope>>,
    /// Held envelopes sent again and not yet received, by `(receiver, id)`.
    held_out: BTreeSet<(PeerId, MsgId)>,
    /// Every send not yet ended (`Delivered` or `GaveUp`), by `(from, to, id)`: a peer that stops
    /// (`stop_peer`) hands its own to the store, since its link drops them with no event (promise 6).
    outstanding: BTreeMap<(PeerId, PeerId, MsgId), Envelope>,
    next_held_retry: u64,
    stats: WorldStats,
    /// Summary delivery times, ms from `created_ms` to receipt: straight from the sender, and from the
    /// pending store (which includes the time the receiver was offline).
    latencies: Vec<u64>,
    held_latencies: Vec<u64>,
    /// Who each incident's summaries were sent to, with the highest version sent to each, and when the
    /// incident expires: the delivery ratio's denominator.
    targets: BTreeMap<RequestId, (u64, BTreeMap<PeerId, u64>)>,
}

impl<L: PeerLink> PeerWorld<L> {
    pub fn new(link: L, cfg: WorldConfig) -> Self {
        PeerWorld {
            link,
            cfg,
            peers: BTreeMap::new(),
            listeners: BTreeMap::new(),
            held: BTreeMap::new(),
            held_out: BTreeSet::new(),
            outstanding: BTreeMap::new(),
            next_held_retry: 0,
            stats: WorldStats::default(),
            latencies: Vec::new(),
            held_latencies: Vec::new(),
            targets: BTreeMap::new(),
        }
    }

    pub fn link(&self) -> &L {
        &self.link
    }

    /// For the link's own controls (`SimLinks::set_online`, faults).
    pub fn link_mut(&mut self) -> &mut L {
        &mut self.link
    }

    /// A peer of this world, at `addr` (its directory row's), in `zone`. `incarnation` is its row's
    /// (message IDs start again with each one).
    pub fn add_peer(&mut self, id: PeerId, incarnation: u64, zone: ZoneId, addr: &str) {
        self.peers.insert(id, Peer { zone, online: true, addr: addr.to_string(), ids: MsgIds::new(id, incarnation.max(1)), view: IncidentView::new() });
    }

    pub fn peer_ids(&self) -> Vec<PeerId> {
        self.peers.keys().copied().collect()
    }

    pub fn zone_of(&self, id: PeerId) -> Option<ZoneId> {
        self.peers.get(&id).map(|p| p.zone)
    }

    pub fn is_online(&self, id: PeerId) -> bool {
        self.peers.get(&id).is_some_and(|p| p.online)
    }

    /// The peer moved to another zone.
    pub fn set_zone(&mut self, id: PeerId, zone: ZoneId) {
        if let Some(p) = self.peers.get_mut(&id) {
            p.zone = zone;
        }
    }

    /// Who listens to `zone` now, with their addresses (from the directory).
    pub fn set_listeners(&mut self, zone: ZoneId, mut who: Vec<(PeerId, String)>) {
        who.sort();
        self.listeners.insert(zone, who);
    }

    /// The peer went offline or came back. The link's own state (`SimLinks::set_online`, a cut) is the
    /// caller's. On its return, what was held for it is sent again.
    /// The peer's process stops, as a peer that goes offline does on a link with no "unreachable"
    /// switch (the TCP link: its process is no longer served). Its link drops its sends with no event
    /// (promise 6), so the sends it had not seen end are kept in the store, as an offline client's
    /// local log keeps what it had not delivered, and sent again once it is back. Call it before the
    /// link forgets the peer; then `set_online(id, false)`.
    pub fn stop_peer(&mut self, id: PeerId) {
        let mine: Vec<(PeerId, PeerId, MsgId)> =
            self.outstanding.range((id, 0, MsgId { origin: 0, incarnation: 0, seq: 0 })..).take_while(|(k, _)| k.0 == id).map(|(k, _)| *k).collect();
        for k in mine {
            if let Some(env) = self.outstanding.remove(&k) {
                self.stats.stopped_sends += 1;
                self.held_out.remove(&(env.to, env.id));
                self.hold(env);
            }
        }
    }

    pub fn set_online(&mut self, id: PeerId, online: bool) {
        let back = match self.peers.get_mut(&id) {
            Some(p) => {
                let back = online && !p.online;
                p.online = online;
                back
            }
            None => false,
        };
        if back {
            self.resend_held(Some(id));
        }
    }

    pub fn view(&self, id: PeerId) -> Option<&IncidentView> {
        self.peers.get(&id).map(|p| &p.view)
    }

    /// News from the cloud for `peer`.
    pub fn cloud(&mut self, peer: PeerId, change: &IncidentChange, now: u64) -> Applied {
        self.take_in(peer, change, Source::Cloud, now)
    }

    /// The peer's own report or action, before the cloud has it.
    pub fn report(&mut self, peer: PeerId, change: &IncidentChange, now: u64) -> Applied {
        self.take_in(peer, change, Source::Local, now)
    }

    /// The cloud refused the plan the peer took (presumed abort, design log D150).
    pub fn refuse(&mut self, peer: PeerId, incident: RequestId, worker: NodeId, attempt: u32) {
        if let Some(p) = self.peers.get_mut(&peer) {
            p.view.refuse(incident, worker, attempt);
        }
    }

    fn take_in(&mut self, peer: PeerId, change: &IncidentChange, source: Source, now: u64) -> Applied {
        let Some(p) = self.peers.get_mut(&peer) else { return Applied::Duplicate };
        let applied = p.view.apply(change, source, now);
        if applied.is_news() {
            self.tell_zone(peer, change.incident.id, change.incident.spec.zone, now);
        }
        applied
    }

    /// Send the summaries of `incident` to at most `fanout` listeners of `zone` (the stand-in for
    /// dissemination). Which listeners depends on the incident, so the load spreads.
    fn tell_zone(&mut self, from: PeerId, incident: RequestId, zone: ZoneId, now: u64) {
        let Some(p) = self.peers.get(&from) else { return };
        let summaries = p.view.summaries(incident);
        let mut to: Vec<(u64, PeerId, String)> = self
            .listeners
            .get(&zone)
            .map(|v| v.iter().filter(|(id, _)| *id != from).map(|(id, a)| (mix(incident.seq ^ incident.client.rotate_left(17) ^ *id), *id, a.clone())).collect())
            .unwrap_or_default();
        to.sort();
        to.truncate(self.cfg.fanout);
        let expires = summaries.first().map_or(0, |s| s.incident.spec.created_ms.saturating_add(s.incident.spec.ttl_ms));
        let version = summaries.iter().map(|s| s.changed_at).max().unwrap_or(0);
        for (_, target, addr) in to {
            let sent = self.targets.entry(incident).or_insert_with(|| (expires, BTreeMap::new()));
            let v = sent.1.entry(target).or_insert(version);
            *v = (*v).max(version);
            for s in &summaries {
                self.send(from, target, &addr, Body::Summary(s.clone()), now);
                self.stats.summaries_sent += 1;
            }
        }
    }

    fn send(&mut self, from: PeerId, to: PeerId, addr: &str, body: Body, now: u64) {
        let Some(p) = self.peers.get_mut(&from) else { return };
        let env = Envelope { id: p.ids.fresh(), from, to, hops: 0, created_ms: now, body };
        self.outstanding.insert((env.from, env.to, env.id), env.clone());
        self.link.send(Outgoing { addr: addr.to_string(), env });
    }

    /// Hold an envelope the link gave up on, for its receiver.
    fn hold(&mut self, env: Envelope) {
        let Some(key) = held_key(&env) else { return };
        if !self.peers.contains_key(&env.to) {
            return;
        }
        let store = self.held.entry(env.to).or_default();
        if let Some(old) = store.get(&key) {
            if !newer_or_same(&env, old) {
                self.stats.held_obsolete += 1;
                return;
            }
            self.stats.held_obsolete += 1;
        }
        store.insert(key, env);
        self.stats.held += 1;
        while store.len() > self.cfg.max_held {
            let oldest = store.iter().min_by_key(|(_, e)| (e.created_ms, e.id)).map(|(k, _)| *k).expect("not empty");
            store.remove(&oldest);
            self.stats.held_dropped += 1;
        }
    }

    /// Send held envelopes again: to one receiver that came back, or (`None`) to every online one.
    fn resend_held(&mut self, only: Option<PeerId>) {
        let receivers: Vec<PeerId> = match only {
            Some(id) => vec![id],
            None => self.held.keys().copied().filter(|id| self.is_online(*id)).collect(),
        };
        for to in receivers {
            let Some(store) = self.held.remove(&to) else { continue };
            let Some(addr) = self.peers.get(&to).map(|p| p.addr.clone()) else { continue };
            for (_, env) in store {
                self.stats.held_resent += 1;
                self.held_out.insert((to, env.id));
                self.outstanding.insert((env.from, env.to, env.id), env.clone());
                self.link.send(Outgoing { addr: addr.clone(), env });
            }
        }
    }

    /// Advance to `now`: take in what arrived, hold what the link gave up on, and try held envelopes
    /// again now and then.
    pub fn poll(&mut self, now: u64) {
        for ev in self.link.poll(now) {
            match ev {
                LinkEvent::Received(env) => self.on_received(env, now),
                LinkEvent::Delivered { from, to, id } => {
                    self.stats.delivered += 1;
                    self.outstanding.remove(&(from, to, id));
                }
                LinkEvent::GaveUp(env) => {
                    self.outstanding.remove(&(env.from, env.to, env.id));
                    self.stats.gave_up += 1;
                    self.held_out.remove(&(env.to, env.id));
                    self.hold(env);
                }
            }
        }
        if now >= self.next_held_retry {
            self.next_held_retry = now + self.cfg.retry_held_ms;
            self.resend_held(None);
        }
    }

    fn on_received(&mut self, env: Envelope, now: u64) {
        self.stats.received += 1;
        let source = if self.held_out.remove(&(env.to, env.id)) {
            self.stats.held_received += 1;
            Source::Held
        } else {
            Source::Peer(env.from)
        };
        let Some(p) = self.peers.get_mut(&env.to) else { return };
        match &env.body {
            Body::Summary(change) => {
                let took = now.saturating_sub(env.created_ms);
                if source == Source::Held {
                    self.held_latencies.push(took);
                } else {
                    self.latencies.push(took);
                }
                let applied = p.view.apply(change, source, now);
                if applied.is_news() {
                    self.stats.news += 1;
                    // Acknowledge to the incident's reporter, if it is one of this world's peers.
                    let id = change.incident.id;
                    let version = p.view.version(id);
                    let reporter = change.incident.spec.reporter;
                    let to = env.to;
                    if reporter != to {
                        if let Some(addr) = self.peers.get(&reporter).map(|r| r.addr.clone()) {
                            self.send(to, reporter, &addr, Body::IncidentAck(IncidentAck { incident: id, by: to, version }), now);
                            self.stats.acks_sent += 1;
                        }
                    }
                } else {
                    self.stats.duplicates += 1;
                }
            }
            Body::IncidentAck(ack) => {
                self.stats.acks_received += 1;
                p.view.ack(ack);
            }
        }
    }

    /// Drop expired incidents from every view.
    pub fn expire(&mut self, now: u64) {
        for p in self.peers.values_mut() {
            p.view.expire(now);
        }
        self.targets.retain(|_, (expires, _)| *expires > now);
    }

    /// The delivery ratio: of every (incident, peer it was sent to) pair whose incident has not expired,
    /// how many peers hold the incident at the version sent to them or a later one. Returns
    /// `(delivered, sent)`.
    pub fn delivery(&self, now: u64) -> (u64, u64) {
        let (mut got, mut sent) = (0, 0);
        for (id, (expires, to)) in &self.targets {
            if *expires <= now {
                continue;
            }
            for (peer, version) in to {
                sent += 1;
                let has = self.peers.get(peer).and_then(|p| p.view.get(*id)).is_some_and(|s| s.version >= *version);
                got += has as u64;
            }
        }
        (got, sent)
    }

    pub fn stats(&self) -> WorldStats {
        self.stats
    }

    /// Summary delivery times since the last call, in ms: straight from the sender, and from the store.
    pub fn take_latencies(&mut self) -> (Vec<u64>, Vec<u64>) {
        (std::mem::take(&mut self.latencies), std::mem::take(&mut self.held_latencies))
    }

    /// Envelopes held now.
    pub fn held_now(&self) -> usize {
        self.held.values().map(|s| s.len()).sum()
    }

    /// How far the zones agree: over every incident and every online peer of the incident's zone that
    /// listens to it, whether the peer shows what the zone's most advanced peer shows (the same
    /// version and plan). Returns `(agreeing, pairs)`.
    pub fn agreement(&self) -> (u64, u64) {
        let mut by_zone: BTreeMap<ZoneId, Vec<&Peer>> = BTreeMap::new();
        for p in self.peers.values().filter(|p| p.online) {
            by_zone.entry(p.zone).or_default().push(p);
        }
        let (mut agree, mut pairs) = (0, 0);
        for (zone, peers) in by_zone {
            let mut best: BTreeMap<RequestId, (u64, Option<(u32, NodeId)>)> = BTreeMap::new();
            for p in &peers {
                for (id, s) in p.view.states() {
                    if s.incident.spec.zone != zone {
                        continue;
                    }
                    let key = (s.version, s.outcome.as_ref().map(|o| (o.attempt, o.worker)));
                    let e = best.entry(id).or_insert(key);
                    if key > *e {
                        *e = key;
                    }
                }
            }
            for (id, want) in &best {
                for p in &peers {
                    pairs += 1;
                    let got = p.view.get(*id).map(|s| (s.version, s.outcome.as_ref().map(|o| (o.attempt, o.worker))));
                    agree += (got.as_ref() == Some(want)) as u64;
                }
            }
        }
        (agree, pairs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::link::LinkTimers;
    use crate::peer::sim::{SimFaults, SimLinks};
    use crate::types::{Category, Incident, IncidentOutcome, IncidentSpec, IncidentStatus, Plan};
    use crate::util::SplitMix64;

    const ADDR: &str = "host:1";

    /// `n` peers behind one address, in `zones` zones, every one listening to its own zone.
    fn world(n: u64, zones: u16, faults: SimFaults, seed: u64) -> PeerWorld<SimLinks> {
        let mut w = PeerWorld::new(SimLinks::with(seed, faults, LinkTimers::default()), WorldConfig { fanout: 64, ..WorldConfig::default() });
        for id in 1..=n {
            w.link_mut().add_peer(id, ADDR);
            w.add_peer(id, 1, (id % zones as u64) as ZoneId, ADDR);
        }
        refresh(&mut w);
        w
    }

    /// The directory's listening query, as the workload reads it.
    fn refresh(w: &mut PeerWorld<SimLinks>) {
        let mut zones: BTreeMap<ZoneId, Vec<(PeerId, String)>> = BTreeMap::new();
        for id in w.peer_ids() {
            zones.entry(w.zone_of(id).unwrap()).or_default().push((id, ADDR.to_string()));
        }
        for (z, who) in zones {
            w.set_listeners(z, who);
        }
    }

    fn change(reporter: PeerId, seq: u64, zone: ZoneId, version: u64, worker: Option<NodeId>) -> IncidentChange {
        let spec = IncidentSpec { reporter, category: Category::Medical, zone, severity: 2, created_ms: 0, ttl_ms: 10_000_000 };
        let outcome = worker.map(|w| IncidentOutcome { worker: w, attempt: 1, plan: Plan::default() });
        let status = if outcome.is_some() { IncidentStatus::Planned } else { IncidentStatus::Open };
        IncidentChange { incident: Incident { id: RequestId { client: reporter, seq }, spec, status }, changed_at: version, outcome }
    }

    fn run(w: &mut PeerWorld<SimLinks>, from: u64, to: u64) {
        let mut t = from;
        while t <= to {
            w.poll(t);
            t += 10;
        }
    }

    #[test]
    fn a_report_reaches_every_listener_of_its_zone_and_is_acknowledged() {
        let mut w = world(12, 3, SimFaults::default(), 1);
        let c = change(3, 1, 0, 0, Some(2));
        assert_eq!(w.cloud(3, &c, 0), Applied::New);
        run(&mut w, 0, 1_000);
        for id in w.peer_ids() {
            let has = w.view(id).unwrap().get(c.incident.id).is_some();
            assert_eq!(has, w.zone_of(id) == Some(0) || id == 3, "peer {id}");
        }
        let acks = w.view(3).unwrap().get(c.incident.id).unwrap().acks;
        assert_eq!(acks.len(), 3, "the three other listeners of zone 0 (6, 9, 12) acknowledged: {acks:?}");
        assert_eq!(w.agreement().0, w.agreement().1);
    }

    #[test]
    fn an_offline_listener_gets_the_held_summary_when_it_returns() {
        let mut w = world(6, 1, SimFaults::default(), 2);
        w.link_mut().set_online(5, false);
        w.set_online(5, false);
        let c = change(1, 1, 0, 7, None);
        w.cloud(1, &c, 0);
        run(&mut w, 0, 8_000);
        assert!(w.view(5).unwrap().get(c.incident.id).is_none(), "offline: nothing arrives");
        assert!(w.stats().gave_up >= 1 && w.held_now() >= 1, "the link gave up and the store holds it");
        w.link_mut().set_online(5, true);
        w.set_online(5, true);
        run(&mut w, 8_000, 9_000);
        assert_eq!(w.view(5).unwrap().get(c.incident.id).map(|s| s.version), Some(7));
        assert!(w.view(5).unwrap().sources(c.incident.id).contains(&Source::Held));
        assert_eq!(w.stats().held_received, 1);
    }

    #[test]
    fn a_newer_version_held_for_a_receiver_makes_the_older_obsolete() {
        let mut w = world(3, 1, SimFaults::default(), 3);
        w.link_mut().set_online(2, false);
        w.set_online(2, false);
        w.cloud(1, &change(1, 1, 0, 3, None), 0);
        run(&mut w, 0, 7_000);
        w.cloud(1, &change(1, 1, 0, 9, Some(1)), 7_000);
        run(&mut w, 7_000, 14_000);
        assert!(w.stats().held_obsolete >= 1);
        w.link_mut().set_online(2, true);
        w.set_online(2, true);
        run(&mut w, 14_000, 15_000);
        assert_eq!(w.view(2).unwrap().get(RequestId { client: 1, seq: 1 }).map(|s| s.version), Some(9));
    }

    /// The store keeps the newest envelope per incident whatever the order the link gives them up in.
    #[test]
    fn the_store_keeps_the_newest_held_envelope_in_either_order() {
        for newer_first in [true, false] {
            let mut w = world(3, 1, SimFaults::default(), 5);
            let env = |seq: u64, version: u64| Envelope {
                id: MsgId { origin: 1, incarnation: 1, seq },
                from: 1,
                to: 2,
                hops: 0,
                created_ms: seq,
                body: Body::Summary(change(1, 1, 0, version, None)),
            };
            let (new, old) = (env(2, 9), env(1, 3));
            if newer_first {
                w.hold(new);
                w.hold(old);
            } else {
                w.hold(old);
                w.hold(new);
            }
            let held: Vec<u64> = w.held[&2].values().filter_map(|e| if let Body::Summary(c) = &e.body { Some(c.changed_at) } else { None }).collect();
            assert_eq!(held, vec![9], "newer first: {newer_first}");
            assert_eq!(w.stats().held_obsolete, 1);
        }
    }

    #[test]
    fn a_peer_that_moves_hears_its_new_zone_and_no_longer_the_old() {
        let mut w = world(8, 2, SimFaults::default(), 4);
        w.set_zone(2, 1);
        refresh(&mut w);
        w.cloud(3, &change(3, 1, 1, 5, None), 0);
        w.cloud(4, &change(4, 1, 0, 6, None), 0);
        run(&mut w, 0, 1_000);
        let v = w.view(2).unwrap();
        assert!(v.get(RequestId { client: 3, seq: 1 }).is_some(), "the new zone's report");
        assert!(v.get(RequestId { client: 4, seq: 1 }).is_none(), "not the old zone's");
    }

    /// Under loss, duplication, delay, and peers going offline and coming back, every peer of a zone ends
    /// up showing the same version and plan of every incident of its zone, once everyone is back and the
    /// network is quiet for a while. 30 seeds. (Moves are in the next test: with one hop and no
    /// forwarding, a peer that moves into a zone hears only what is reported after it arrived.)
    #[test]
    fn every_zone_converges_under_loss_and_offline_periods() {
        for seed in 0..30 {
            let mut rng = SplitMix64::new(seed);
            let faults = SimFaults { loss_permille: 100, dup_permille: 50, delay_ms: (1, 40) };
            let mut w = world(40, 4, faults, seed);
            let mut t = 0;
            let mut seq = 0;
            for _ in 0..60 {
                let p = 1 + rng.below(40);
                match rng.below(10) {
                    0 => {
                        let on = !w.is_online(p);
                        w.link_mut().set_online(p, on);
                        w.set_online(p, on);
                    }
                    _ => {
                        seq += 1;
                        let zone = w.zone_of(p).unwrap();
                        let worker = (rng.below(2) == 0).then(|| 1 + rng.below(3) as NodeId);
                        w.cloud(p, &change(p, seq, zone, rng.below(3) * 10 + seq, worker), t);
                    }
                }
                let until = t + rng.below(400);
                run(&mut w, t, until);
                t = until + 10;
            }
            // Everyone back, then a quiet period long enough for give-ups and held retries.
            for p in w.peer_ids() {
                w.link_mut().set_online(p, true);
                w.set_online(p, true);
            }
            w.link_mut().set_faults(SimFaults::default());
            run(&mut w, t, t + 20_000);
            let (agree, pairs) = w.agreement();
            assert!(pairs > 0);
            assert_eq!(agree, pairs, "seed {seed}: {agree} of {pairs} agree; stats {:?}", w.stats());
            let (got, sent) = w.delivery(t);
            assert!(sent > 0);
            assert_eq!(got, sent, "seed {seed}: every peer a summary was sent to holds it");
        }
    }

    /// A peer that stops (over TCP: no longer served) loses its link's pending sends with no event. The
    /// world keeps them and sends them again once it is back, so every target still gets its summary.
    #[test]
    fn a_peer_that_stops_keeps_its_unfinished_sends_for_later() {
        let mut w = world(4, 1, SimFaults::default(), 6);
        // Peer 2 is unreachable, so peer 1's summary to it stays pending.
        w.link_mut().set_online(2, false);
        w.cloud(1, &change(1, 1, 0, 4, None), 0);
        run(&mut w, 0, 500);
        // Peer 1 stops: its process is forgotten by the link (its pending sends end with no event).
        w.stop_peer(1);
        w.link_mut().restart(1);
        w.set_online(1, false);
        assert!(w.stats().stopped_sends >= 1 && w.held_now() >= 1, "{:?}", w.stats());
        run(&mut w, 500, 3_000);
        // Both come back: the kept summary reaches peer 2.
        w.link_mut().set_online(2, true);
        w.set_online(2, true);
        w.set_online(1, true);
        run(&mut w, 3_000, 9_000);
        assert_eq!(w.view(2).unwrap().get(RequestId { client: 1, seq: 1 }).map(|s| s.version), Some(4));
        let (got, sent) = w.delivery(9_000);
        assert_eq!(got, sent);
    }
}
