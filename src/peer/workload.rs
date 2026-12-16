//! The peers of the Phase 2 workload (design log D152): many peers in one process, each with its own
//! incident view (`state::IncidentView`), over any `PeerLink` (`sim::SimLinks`, or student 1's TCP link
//! in `host::PeerHost`), with no I/O and no clock. `rm-load --peers` drives it with the real cloud and directory; the
//! tests drive it on virtual time.
//!
//! What a peer does here:
//! - **News from the cloud** (`cloud`): the plan answered to its own request, or a `changes_since`
//!   answer after it was offline. Its view takes it in, and if it is news the peer tells its zone.
//! - **A report of its own** (`report`): taken in as `Source::Local` (speculative), and told.
//! - **Telling the zone** (student 2, `peer::gossip`, D110-D119): when the incident's reporter has
//!   news of its own incident (its report, or the cloud's plan for its request), it disseminates that
//!   change to every listener of the incident's zone (`set_listeners`, from the directory's
//!   `Query::Listening`): split list by default, random push for the comparison (`WorldConfig::mode`).
//!   Each receiver takes the summary in as `Source::Peer`, forwards its part and acknowledges to the
//!   reporter with a `Body::IncidentAck`.
//! - **Offline and back** (`set_online`): what the link gave up on is held by its sender for its
//!   receiver, and handed over when both are online, then taken in as `Source::Held`.
//!
//! **The held updates** are student 3's store (`peer::pending`, D121; here since 2026-12-01, D159).
//! Each sending peer has a `PendingStore` of its own, as a peer that could not reach another keeps
//! the update itself, under the store's limits (`WorldConfig::retention`). A hand-over is the store's
//! two steps: `collect` gives what is held for the receiver, and it is sent again; `ack` removes it
//! only once the link delivered every envelope of that hand-over. If one gives up, all stay held for
//! the next try. A hand-over is tried when the receiver or the holder comes back, and every
//! `retry_held_ms` while both are online.

use std::collections::{BTreeMap, BTreeSet};

use super::gossip::{GossipConfig, GossipCore, GossipStats, Mode};
use super::link::deliver_len;
use super::msg::{Body, Envelope, IncidentAck, Member, MsgId, MsgIds, PeerId};
use super::pending::{Held, PendingStore, Retention};
use super::state::{Applied, IncidentView, Source};
use super::{LinkEvent, Outgoing, PeerLink};
use crate::directory::msg::{ResourceRef, Row};
use crate::types::{IncidentChange, NodeId, RequestId, ZoneId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorldConfig {
    /// Dissemination: parts per split (split list), or receivers per forward (random push).
    pub fanout: usize,
    /// Dissemination: no envelope goes further than this many hops from the reporter.
    pub hop_limit: u8,
    /// Dissemination: how long the reporter waits for acknowledgements before its repair. Longer than
    /// the link's give-up.
    pub ack_timeout_ms: u64,
    /// Dissemination: split list (the design) or random push (the comparison).
    pub mode: Mode,
    /// What one peer holds for the others it could not reach: student 3's limits (D121).
    pub retention: Retention,
    /// How often held envelopes for an online receiver are tried again.
    pub retry_held_ms: u64,
}

impl WorldConfig {
    /// The dissemination settings of one peer.
    pub fn gossip(&self) -> GossipConfig {
        GossipConfig {
            fanout: self.fanout,
            hop_limit: self.hop_limit,
            ack_timeout_ms: self.ack_timeout_ms,
            unreached_after_ms: self.ack_timeout_ms,
            mode: self.mode,
            ..GossipConfig::default()
        }
    }
}

impl Default for WorldConfig {
    fn default() -> Self {
        let g = GossipConfig::default();
        WorldConfig { fanout: 8, hop_limit: g.hop_limit, ack_timeout_ms: g.ack_timeout_ms, mode: g.mode, retention: Retention::default(), retry_held_ms: 2_000 }
    }
}

/// What the peers did, for the workload's measurements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorldStats {
    pub summaries_sent: u64,
    pub resource_offers_sent: u64,
    pub resource_offers_received: u64,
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
    /// Envelopes a holder kept; refused or replaced because the same or a newer version was held
    /// (obsolete); dropped by the store's limits, age or TTL; sent again; received from the store;
    /// and removed from the store after a hand-over the link delivered in full (`held_acked`).
    pub held: u64,
    pub held_obsolete: u64,
    pub held_dropped: u64,
    pub held_resent: u64,
    pub held_received: u64,
    pub held_acked: u64,
    /// Sends a stopped peer had not seen end, moved to the store (`stop_peer`).
    pub stopped_sends: u64,
}

struct Peer {
    zone: ZoneId,
    online: bool,
    addr: String,
    ids: MsgIds,
    view: IncidentView,
    gossip: GossipCore,
    offers: BTreeMap<PeerId, (Row, u64)>,
}

/// Maximum age of a directly advertised catalogue, including time in a pending store.
pub const OFFER_TTL_MS: u64 = 30_000;

/// The summary an envelope carries, plain or on its way through the zone.
fn summary_of(body: &Body) -> Option<&IncidentChange> {
    match body {
        Body::Summary(c) => Some(c),
        Body::Disseminate(d) => Some(&d.summary),
        Body::IncidentAck(_) | Body::ResourceOffer(_) => None,
    }
}

/// What may be held for a receiver: a dissemination loses its part and becomes a plain summary
/// (dissemination's rule 7), so the receiver does not forward to the part long after the fact.
fn as_held(env: Envelope) -> Envelope {
    match env.body {
        Body::Disseminate(d) => Envelope { body: Body::Summary(d.summary), ..env },
        _ => env,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum HeldKey {
    Summary(RequestId),
    Ack(RequestId),
    Offer(PeerId, u64),
}

/// An envelope held for its receiver in student 3's store (`peer::pending::Held`).
#[derive(Clone, Debug)]
struct HeldEnv(Envelope);

impl Held for HeldEnv {
    type Key = HeldKey;
    fn key(&self) -> HeldKey {
        match &self.0.body {
            Body::Summary(c) => HeldKey::Summary(c.incident.id),
            Body::Disseminate(d) => HeldKey::Summary(d.summary.incident.id),
            Body::IncidentAck(a) => HeldKey::Ack(a.incident),
            Body::ResourceOffer(row) => HeldKey::Offer(row.id, row.incarnation),
        }
    }
    /// A summary's `changed_at`, an acknowledgement's version. Of two summaries with the same
    /// `changed_at`, the one with a plan is the newer.
    fn version(&self) -> u64 {
        match &self.0.body {
            Body::ResourceOffer(_) => self.0.id.seq,
            Body::IncidentAck(a) => a.version << 1,
            b => summary_of(b).map_or(0, |c| (c.changed_at << 1) | c.outcome.is_some() as u64),
        }
    }
    /// A summary is obsolete once its incident expires. An acknowledgement has no expiry of its own:
    /// the store's age limit drops it.
    fn expires_ms(&self) -> u64 {
        if matches!(self.0.body, Body::ResourceOffer(_)) {
            return self.0.created_ms.saturating_add(OFFER_TTL_MS);
        }
        summary_of(&self.0.body).map_or(u64::MAX, |c| c.incident.spec.created_ms.saturating_add(c.incident.spec.ttl_ms))
    }
    fn size(&self) -> usize {
        deliver_len(&self.0)
    }
    /// A summary keeps its incident's severity; an acknowledgement matters less than any summary, as
    /// in student 3's `PeerUpdate`.
    fn priority(&self) -> u8 {
        summary_of(&self.0.body).map_or(0, |c| c.incident.spec.severity)
    }
}

/// Each holder's store has one epoch: a holder that stops keeps its store (`stop_peer`).
const HELD_EPOCH: u64 = 1;

/// A hand-over under way from a holder to a receiver.
struct Handover {
    /// The highest sequence number it collected: what `ack` removes.
    upto: u64,
    /// Its envelopes not yet ended.
    waiting: BTreeSet<MsgId>,
    /// One of them gave up.
    failed: bool,
}

pub struct PeerWorld<L: PeerLink> {
    link: L,
    cfg: WorldConfig,
    peers: BTreeMap<PeerId, Peer>,
    listeners: BTreeMap<ZoneId, Vec<(PeerId, String)>>,
    /// What each peer holds for the others, by holder (student 3's store).
    held: BTreeMap<PeerId, PendingStore<HeldEnv>>,
    /// Hand-overs under way, by `(holder, receiver)`.
    handing: BTreeMap<(PeerId, PeerId), Handover>,
    /// Held envelopes sent again and not yet received, by `(receiver, id)`.
    held_out: BTreeSet<(PeerId, MsgId)>,
    /// The latest time the world was given (`poll`, `cloud`, `report`): the stores' clock.
    now: u64,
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
            handing: BTreeMap::new(),
            held_out: BTreeSet::new(),
            now: 0,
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

    /// The link back, when the world is done (`PeerHost::shutdown` takes it by value).
    pub fn into_link(self) -> L {
        self.link
    }

    /// A peer of this world, at `addr` (its directory row's), in `zone`. `incarnation` is its row's
    /// (message IDs start again with each one).
    pub fn add_peer(&mut self, id: PeerId, incarnation: u64, zone: ZoneId, addr: &str) {
        let gossip = GossipCore::new(id, addr, self.cfg.gossip());
        let peer = Peer {
            zone, online: true, addr: addr.to_string(), ids: MsgIds::new(id, incarnation.max(1)),
            view: IncidentView::new(), gossip, offers: BTreeMap::new(),
        };
        self.peers.insert(id, peer);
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
        who.dedup_by_key(|m| m.0);
        self.listeners.insert(zone, who);
    }

    /// The peer's process stops (`TcpLinks::remove_peer`), rather than leaving coverage while it keeps
    /// running (`set_online` on the link, which both links have since D103). Its link drops its sends
    /// with no event (promise 6), so the sends it had not seen end are kept in the store, as an offline
    /// client's local log keeps what it had not delivered, and sent again once it is back. Call it
    /// before the link forgets the peer; then `set_online(id, false)`.
    pub fn stop_peer(&mut self, id: PeerId) {
        // Its hand-overs end with no event: what they sent is still in its store.
        self.handing.retain(|(holder, _), _| *holder != id);
        let mine: Vec<(PeerId, PeerId, MsgId)> =
            self.outstanding.range((id, 0, MsgId { origin: 0, incarnation: 0, seq: 0 })..).take_while(|(k, _)| k.0 == id).map(|(k, _)| *k).collect();
        for k in mine {
            if let Some(env) = self.outstanding.remove(&k) {
                self.stats.stopped_sends += 1;
                self.held_out.remove(&(env.to, env.id));
                self.hold(as_held(env));
            }
        }
    }

    /// The peer went offline or came back. The link's own state (`set_online` on the link, a cut) is
    /// the caller's. On its return, what was held for it is sent again.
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
        self.now = self.now.max(now);
        let Some(p) = self.peers.get_mut(&peer) else { return Applied::Duplicate };
        let applied = p.view.apply(change, source, now);
        // Only the reporter starts a dissemination, and only for news of its own incident from its own
        // report or the cloud's answer to its request: one tree per change (design, decision 1).
        let own = change.incident.spec.reporter == peer && matches!(source, Source::Local | Source::Cloud);
        if applied.is_news() && own {
            self.tell_zone(peer, change, now);
        }
        applied
    }

    /// Disseminate `change` to every listener of its zone (student 2, `peer::gossip`). Every listener is
    /// a target of the delivery ratio, whichever mode spreads it.
    fn tell_zone(&mut self, from: PeerId, change: &IncidentChange, now: u64) {
        let zone = change.incident.spec.zone;
        let listeners: Vec<Member> = self.listeners.get(&zone).cloned().unwrap_or_default();
        let Some(p) = self.peers.get_mut(&from) else { return };
        let out = p.gossip.publish(change, &listeners, &mut p.ids, now);
        let incident = change.incident.id;
        let expires = change.incident.spec.created_ms.saturating_add(change.incident.spec.ttl_ms);
        let sent = self.targets.entry(incident).or_insert_with(|| (expires, BTreeMap::new()));
        for (target, _) in listeners.iter().filter(|(id, _)| *id != from) {
            let v = sent.1.entry(*target).or_insert(change.changed_at);
            *v = (*v).max(change.changed_at);
        }
        self.stats.summaries_sent += out.len() as u64;
        for o in out {
            self.send_out(o);
        }
    }

    /// Publish an owner's catalogue once to each subscriber discovered in its zone. Recipients do
    /// not forward resource advertisements. A successful claim still requires the owner's grant.
    pub fn publish_resources(&mut self, row: &Row, now: u64) -> usize {
        let Some(owner) = self.peers.get_mut(&row.id) else { return 0 };
        if !owner.online || row.check().is_err() || row.addr != owner.addr || row.zone != owner.zone {
            return 0;
        }
        // Refused by every receiver (`Envelope::check`) if the row is of another incarnation.
        let id = owner.ids.fresh();
        if id.incarnation != row.incarnation {
            return 0;
        }
        let audience = self.listeners.get(&row.zone).cloned().unwrap_or_default();
        let mut sent = 0;
        for (to, addr) in audience {
            if to != row.id {
                let env = Envelope { id, from: row.id, to, hops: 0, created_ms: now, body: Body::ResourceOffer(row.clone()) };
                self.send_out(Outgoing { addr, env });
                sent += 1;
            }
        }
        self.stats.resource_offers_sent += sent as u64;
        sent
    }

    /// Available candidates this peer learned over its P2P link.
    pub fn offered_resources(&self, peer: PeerId, now: u64) -> Vec<(ResourceRef, String)> {
        let Some(p) = self.peers.get(&peer) else { return Vec::new() };
        let mut free = Vec::new();
        for (row, until) in p.offers.values() {
            if row.zone == p.zone && *until > now {
                free.extend(row.resources.iter().filter(|it| it.available).map(|it| (ResourceRef { owner: row.id, item: it.item }, row.addr.clone())));
            }
        }
        free
    }

    /// The owner refused a claim on an item `peer` knew from an offer: the item is not a candidate any
    /// more, until the owner advertises it again.
    pub fn offer_refused(&mut self, peer: PeerId, item: ResourceRef) {
        let Some((row, _)) = self.peers.get_mut(&peer).and_then(|p| p.offers.get_mut(&item.owner)) else { return };
        for it in row.resources.iter_mut().filter(|it| it.item == item.item) {
            it.available = false;
        }
    }

    /// Send an envelope a core built, and remember it until it ends.
    fn send_out(&mut self, o: Outgoing) {
        self.outstanding.insert((o.env.from, o.env.to, o.env.id), o.env.clone());
        self.link.send(o);
    }

    /// Dissemination's numbers, summed over every peer.
    pub fn gossip_stats(&self) -> GossipStats {
        let mut g = GossipStats::default();
        for p in self.peers.values() {
            g.add(&p.gossip.stats());
        }
        g
    }

    /// Dissemination's delivery times (ms) and hop counts of first copies since the last call.
    pub fn take_gossip_samples(&mut self) -> (Vec<u64>, Vec<u8>) {
        let (mut ms, mut hops) = (Vec::new(), Vec::new());
        for p in self.peers.values_mut() {
            let (a, b) = p.gossip.take_samples();
            ms.extend(a);
            hops.extend(b);
        }
        (ms, hops)
    }

    fn send(&mut self, from: PeerId, to: PeerId, addr: &str, body: Body, now: u64) {
        let Some(p) = self.peers.get_mut(&from) else { return };
        let env = Envelope { id: p.ids.fresh(), from, to, hops: 0, created_ms: now, body };
        self.outstanding.insert((env.from, env.to, env.id), env.clone());
        self.link.send(Outgoing { addr: addr.to_string(), env });
    }

    /// Hold an envelope the link gave up on: its sender keeps it for its receiver.
    fn hold(&mut self, env: Envelope) {
        if !self.peers.contains_key(&env.from) {
            return;
        }
        let (holder, to, now, retention) = (env.from, env.to, self.now, self.cfg.retention);
        self.held.entry(holder).or_insert_with(|| PendingStore::new(retention, HELD_EPOCH)).offer(to, HeldEnv(env), now);
    }

    /// Hand over what is held: for a peer that came back, as holder or as receiver, or (`None`) between
    /// every two online peers. A pair with a hand-over under way waits for it to end.
    fn resend_held(&mut self, only: Option<PeerId>) {
        let now = self.now;
        if self.held.is_empty() {
            return;
        }
        // The addresses the directory gives for peers of other hosts, read only if one is needed.
        let mut discovered: Option<BTreeMap<PeerId, &String>> = None;
        let holders: Vec<PeerId> = self.held.keys().copied().filter(|h| self.is_online(*h)).collect();
        for holder in holders {
            let receivers: Vec<PeerId> = self.held[&holder]
                .peers()
                .into_iter()
                .filter(|to| only.map_or(true, |o| o == holder || o == *to) && !self.handing.contains_key(&(holder, *to)))
                .collect();
            for to in receivers {
                let addr = match self.peers.get(&to) {
                    Some(p) if p.online => &p.addr,
                    Some(_) => continue,
                    // On another host: the address it is listed with now, while it is listed.
                    None => {
                        let book = discovered.get_or_insert_with(|| self.listeners.values().flatten().map(|(id, addr)| (*id, addr)).collect());
                        match book.get(&to) {
                            Some(addr) => *addr,
                            None => continue,
                        }
                    }
                };
                let batch = self.held.get_mut(&holder).expect("a holder").collect(to, now);
                let Some(upto) = batch.last().map(|(seq, _)| *seq) else { continue };
                let mut waiting = BTreeSet::new();
                for (_, HeldEnv(env)) in batch {
                    self.stats.held_resent += 1;
                    waiting.insert(env.id);
                    if self.peers.contains_key(&to) {
                        self.held_out.insert((to, env.id));
                    }
                    self.outstanding.insert((env.from, env.to, env.id), env.clone());
                    self.link.send(Outgoing { addr: addr.clone(), env });
                }
                self.handing.insert((holder, to), Handover { upto, waiting, failed: false });
            }
        }
    }

    /// One envelope of a hand-over ended. Once all have, the store removes them if every one was
    /// delivered; otherwise they stay held for the next try.
    fn handed(&mut self, holder: PeerId, to: PeerId, id: MsgId, delivered: bool) {
        let Some(h) = self.handing.get_mut(&(holder, to)) else { return };
        if !h.waiting.remove(&id) {
            return;
        }
        h.failed |= !delivered;
        if h.waiting.is_empty() {
            let h = self.handing.remove(&(holder, to)).expect("under way");
            if !h.failed {
                if let Some(store) = self.held.get_mut(&holder) {
                    self.stats.held_acked += store.ack(to, HELD_EPOCH, h.upto) as u64;
                }
            }
        }
    }

    /// Advance to `now`: take in what arrived, hold what the link gave up on, and try held envelopes
    /// again now and then.
    pub fn poll(&mut self, now: u64) {
        self.now = self.now.max(now);
        for ev in self.link.poll(now) {
            match ev {
                LinkEvent::Received(env) => self.on_received(env, now),
                LinkEvent::Delivered { from, to, id } => {
                    self.stats.delivered += 1;
                    self.outstanding.remove(&(from, to, id));
                    self.handed(from, to, id, true);
                }
                LinkEvent::GaveUp(env) => {
                    self.outstanding.remove(&(env.from, env.to, env.id));
                    self.stats.gave_up += 1;
                    if self.handing.get(&(env.from, env.to)).is_some_and(|h| h.waiting.contains(&env.id)) {
                        self.held_out.remove(&(env.to, env.id));
                        // Sent from the store, and still held there.
                        self.handed(env.from, env.to, env.id, false);
                        continue;
                    }
                    // Dissemination first: the failed member's job goes to the next member of its
                    // part, and its own copy comes back as a plain summary to hold.
                    let (out, hold) = match self.peers.get_mut(&env.from) {
                        Some(p) => {
                            let g = p.gossip.on_gave_up(env);
                            (g.out, g.hold)
                        }
                        None => (Vec::new(), Some(as_held(env))),
                    };
                    for o in out {
                        self.send_out(o);
                    }
                    if let Some(h) = hold {
                        self.hold(h);
                    }
                }
            }
        }
        // Dissemination's repairs that are due.
        let mut repairs = Vec::new();
        for p in self.peers.values_mut().filter(|p| p.online) {
            repairs.extend(p.gossip.tick(&mut p.ids, now));
        }
        for o in repairs {
            self.send_out(o);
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
            Body::ResourceOffer(row) => {
                // At most the lifetime from now: an owner whose clock is ahead must not make an offer
                // that outlives it.
                let until = env.created_ms.min(now).saturating_add(OFFER_TTL_MS);
                if until <= now || row.zone != p.zone || env.check().is_err() {
                    return;
                }
                if p.offers.get(&row.id).is_some_and(|(old, expiry)| (old.key(), *expiry) >= (row.key(), until)) {
                    return;
                }
                p.offers.insert(row.id, (row.clone(), until));
                self.stats.resource_offers_received += 1;
            }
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
                    // Acknowledge to the incident's reporter: one of this world's peers, or one on another
                    // host that still listens to the zone (the directory has its address then).
                    let id = change.incident.id;
                    let version = p.view.version(id);
                    let reporter = change.incident.spec.reporter;
                    let to = env.to;
                    if reporter != to {
                        let elsewhere = || {
                            let zone = self.listeners.get(&change.incident.spec.zone)?;
                            zone.iter().find(|(p, _)| *p == reporter).map(|(_, addr)| addr.clone())
                        };
                        if let Some(addr) = self.peers.get(&reporter).map(|r| r.addr.clone()).or_else(elsewhere) {
                            self.send(to, reporter, &addr, Body::IncidentAck(IncidentAck { incident: id, by: to, version }), now);
                            self.stats.acks_sent += 1;
                        }
                    }
                } else {
                    self.stats.duplicates += 1;
                }
            }
            Body::Disseminate(d) => {
                // Random push forwards from this peer's own list of the zone's listeners.
                let listeners: Vec<Member> = match p.gossip.config().mode {
                    Mode::RandomPush => self.listeners.get(&d.summary.incident.spec.zone).cloned().unwrap_or_default(),
                    Mode::SplitList => Vec::new(),
                };
                let h = p.gossip.on_received(&env, &listeners, &mut p.ids, now);
                if h.duplicate {
                    self.stats.duplicates += 1;
                }
                if let Some(change) = h.summary {
                    self.latencies.push(now.saturating_sub(env.created_ms));
                    if p.view.apply(&change, source, now).is_news() {
                        self.stats.news += 1;
                    } else {
                        self.stats.duplicates += 1;
                    }
                }
                self.stats.acks_sent += h.out.iter().filter(|o| matches!(o.env.body, Body::IncidentAck(_))).count() as u64;
                for o in h.out {
                    self.send_out(o);
                }
            }
            Body::IncidentAck(ack) => {
                self.stats.acks_received += 1;
                p.view.ack(ack);
                // The reporter's dissemination stops waiting for this listener.
                p.gossip.on_received(&env, &[], &mut p.ids, now);
            }
        }
    }

    /// Drop expired incidents from every view.
    pub fn expire(&mut self, now: u64) {
        for p in self.peers.values_mut() {
            p.view.expire(now);
            p.offers.retain(|_, (_, until)| *until > now);
        }
        for store in self.held.values_mut() {
            store.expire(now);
        }
        self.targets.retain(|_, (expires, _)| *expires > now);
    }

    /// The delivery ratio: of every (incident, peer it was sent to) pair whose incident has not expired,
    /// how many peers hold the incident at the version sent to them or a later one. Returns
    /// `(delivered, sent)`.
    pub fn delivery(&self, now: u64) -> (u64, u64) {
        WorldSnapshot::delivery(std::slice::from_ref(&self.snapshot()), now)
    }

    /// What `delivery` and `agreement` are computed from, to compute them over several worlds (one per
    /// thread of a load generator, `rm-load --peer-threads`) as if they were one.
    pub fn snapshot(&self) -> WorldSnapshot {
        let peers = self.peers.iter().map(|(id, p)| {
            let states = p.view.states().into_iter().map(|(id, s)| (id, (s.incident.spec.zone, s.version, s.outcome.as_ref().map(|o| (o.attempt, o.worker))))).collect();
            (*id, PeerSnapshot { zone: p.zone, online: p.online, states })
        });
        WorldSnapshot { targets: self.targets.clone(), peers: peers.collect() }
    }

    /// The world's counters, with the stores' (summed over the holders).
    pub fn stats(&self) -> WorldStats {
        let mut s = self.stats;
        for st in self.held.values().map(|h| h.stats()) {
            s.held += st.held;
            s.held_obsolete += st.superseded + st.duplicates + st.stale;
            s.held_dropped += st.evicted + st.aged + st.ttl_ended + st.refused_obsolete + st.refused_too_big;
        }
        s
    }

    /// Summary delivery times since the last call, in ms: straight from the sender, and from the store.
    pub fn take_latencies(&mut self) -> (Vec<u64>, Vec<u64>) {
        (std::mem::take(&mut self.latencies), std::mem::take(&mut self.held_latencies))
    }

    /// Envelopes held now.
    pub fn held_now(&self) -> usize {
        self.held.values().map(|s| s.stats().items_now as usize).sum()
    }

    /// How far the zones agree: over every incident and every online peer of the incident's zone that
    /// listens to it, whether the peer shows what the zone's most advanced peer shows (the same
    /// version and plan). Returns `(agreeing, pairs)`.
    pub fn agreement(&self) -> (u64, u64) {
        WorldSnapshot::agreement(std::slice::from_ref(&self.snapshot()))
    }
}

/// What a peer shows of an incident: its zone, the version, and the plan (attempt and worker).
type Shown = (ZoneId, u64, Option<(u32, NodeId)>);

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct PeerSnapshot {
    zone: ZoneId,
    online: bool,
    states: BTreeMap<RequestId, Shown>,
}

/// The end of a world (`PeerWorld::snapshot`).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct WorldSnapshot {
    targets: BTreeMap<RequestId, (u64, BTreeMap<PeerId, u64>)>,
    peers: BTreeMap<PeerId, PeerSnapshot>,
}

impl WorldSnapshot {
    pub fn peers(&self) -> usize {
        self.peers.len()
    }

    /// `PeerWorld::delivery` over several worlds: a peer told by one of them may live in another.
    pub fn delivery(worlds: &[WorldSnapshot], now: u64) -> (u64, u64) {
        let peer = |id: &PeerId| worlds.iter().find_map(|w| w.peers.get(id));
        // An incident told from two worlds counts once for each peer, at the higher version.
        let mut to: BTreeMap<(RequestId, PeerId), u64> = BTreeMap::new();
        for (id, (expires, peers)) in worlds.iter().flat_map(|w| &w.targets) {
            if *expires <= now {
                continue;
            }
            for (p, version) in peers {
                let v = to.entry((*id, *p)).or_default();
                *v = (*v).max(*version);
            }
        }
        let got = to.iter().filter(|((id, p), version)| peer(p).and_then(|p| p.states.get(id)).is_some_and(|s| s.1 >= **version)).count();
        (got as u64, to.len() as u64)
    }

    /// `PeerWorld::agreement` over several worlds.
    pub fn agreement(worlds: &[WorldSnapshot]) -> (u64, u64) {
        let mut by_zone: BTreeMap<ZoneId, Vec<&PeerSnapshot>> = BTreeMap::new();
        for p in worlds.iter().flat_map(|w| w.peers.values()).filter(|p| p.online) {
            by_zone.entry(p.zone).or_default().push(p);
        }
        let (mut agree, mut pairs) = (0, 0);
        for (zone, peers) in by_zone {
            let mut best: BTreeMap<RequestId, Shown> = BTreeMap::new();
            for (id, s) in peers.iter().flat_map(|p| &p.states).filter(|(_, s)| s.0 == zone) {
                let e = best.entry(*id).or_insert(*s);
                *e = (*e).max(*s);
            }
            for (id, want) in &best {
                for p in &peers {
                    pairs += 1;
                    agree += (p.states.get(id) == Some(want)) as u64;
                }
            }
        }
        (agree, pairs)
    }
}

impl WorldStats {
    pub fn add(&mut self, o: &WorldStats) {
        self.summaries_sent += o.summaries_sent;
        self.resource_offers_sent += o.resource_offers_sent;
        self.resource_offers_received += o.resource_offers_received;
        self.acks_sent += o.acks_sent;
        self.received += o.received;
        self.news += o.news;
        self.duplicates += o.duplicates;
        self.acks_received += o.acks_received;
        self.delivered += o.delivered;
        self.gave_up += o.gave_up;
        self.held += o.held;
        self.held_obsolete += o.held_obsolete;
        self.held_dropped += o.held_dropped;
        self.held_resent += o.held_resent;
        self.held_received += o.held_received;
        self.held_acked += o.held_acked;
        self.stopped_sends += o.stopped_sends;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::{Caps, ResourceItem, Role};
    use crate::peer::link::LinkTimers;
    use crate::peer::sim::{SimFaults, SimLinks};
    use crate::types::{Category, Incident, IncidentOutcome, IncidentSpec, IncidentStatus, Plan, ResourceKind};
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

    /// Dissemination's decision 1 (D113): one tree per change, started by the incident's reporter only.
    /// A peer that hears of someone else's incident from the cloud (a `changes_since` answer after it
    /// was offline) takes it in and stays quiet.
    #[test]
    fn only_the_reporter_starts_a_dissemination() {
        let mut w = world(12, 3, SimFaults::default(), 1);
        let c = change(3, 1, 0, 4, Some(2));
        assert_eq!(w.cloud(6, &c, 0), Applied::New);
        run(&mut w, 0, 1_000);
        assert_eq!(w.gossip_stats().published, 0, "peer 6 is not the reporter");
        assert_eq!(w.stats().summaries_sent, 0);
        assert_eq!(w.cloud(3, &c, 1_000), Applied::New);
        run(&mut w, 1_000, 2_000);
        let g = w.gossip_stats();
        assert_eq!((g.published, g.targets), (1, 3), "the reporter tells the other three listeners of zone 0");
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
            // Peer 1 holds them for peer 2.
            let held: Vec<u64> = w
                .held
                .get_mut(&1)
                .unwrap()
                .collect(2, 0)
                .into_iter()
                .filter_map(|(_, HeldEnv(e))| if let Body::Summary(c) = &e.body { Some(c.changed_at) } else { None })
                .collect();
            assert_eq!(held, vec![9], "newer first: {newer_first}");
            assert_eq!(w.stats().held_obsolete, 1);
        }
    }

    /// A hand-over is removed from the store only once the link delivered every envelope of it: one
    /// that gives up leaves the update held, and a later try delivers it (student 3's collect and ack).
    #[test]
    fn a_hand_over_that_fails_keeps_its_updates_held() {
        let mut w = world(3, 1, SimFaults::default(), 7);
        // Peer 2 is unreachable: peer 1's summary to it ends in peer 1's store.
        w.link_mut().set_online(2, false);
        w.set_online(2, false);
        w.cloud(1, &change(1, 1, 0, 5, None), 0);
        run(&mut w, 0, 7_000);
        assert!(w.held_now() >= 1, "{:?}", w.stats());
        // The world takes peer 2 back, but its link still drops everything: the hand-over fails.
        w.set_online(2, true);
        run(&mut w, 7_000, 14_000);
        assert!(w.stats().held_resent >= 1 && w.stats().held_acked == 0, "{:?}", w.stats());
        assert!(w.held_now() >= 1, "a failed hand-over keeps the update: {:?}", w.stats());
        // Really back: a later try delivers it, and the store forgets it.
        w.link_mut().set_online(2, true);
        run(&mut w, 14_000, 18_000);
        assert_eq!(w.view(2).unwrap().get(RequestId { client: 1, seq: 1 }).map(|s| s.version), Some(5));
        assert!(w.stats().held_acked >= 1);
        assert_eq!(w.held_now(), 0, "{:?}", w.stats());
    }

    /// The catalogue of `owner`: item 0, one pump, at `version`.
    fn catalogue(owner: PeerId, zone: ZoneId, version: u64, available: bool) -> Row {
        let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available };
        Row { id: owner, incarnation: 1, version, role: Role::Resource, zone, caps: Caps::NONE, addr: ADDR.to_string(), resources: vec![item], subscribed: Vec::new() }
    }

    fn offer(row: Row, to: PeerId, seq: u64, created_ms: u64) -> Envelope {
        Envelope { id: MsgId { origin: row.id, incarnation: row.incarnation, seq }, from: row.id, to, hops: 0, created_ms, body: Body::ResourceOffer(row) }
    }

    fn item_of(owner: PeerId) -> Vec<(ResourceRef, String)> {
        vec![(ResourceRef { owner, item: 0 }, ADDR.to_string())]
    }

    /// An owner's offer goes once to each subscriber of its zone, straight from the owner, and nobody
    /// forwards it (design log D160).
    #[test]
    fn an_offer_goes_once_to_each_subscriber_of_its_zone_and_is_not_forwarded() {
        let mut w = world(12, 3, SimFaults::default(), 21);
        // Zone 0 is peers 3, 6, 9 and 12.
        assert_eq!(w.publish_resources(&catalogue(3, 0, 1, true), 0), 3);
        run(&mut w, 0, 1_000);
        for id in w.peer_ids() {
            let want = if [6, 9, 12].contains(&id) { item_of(3) } else { Vec::new() };
            assert_eq!(w.offered_resources(id, 1_000), want, "peer {id}");
        }
        let s = w.stats();
        assert_eq!((s.resource_offers_sent, s.resource_offers_received, s.received), (3, 3, 3), "no forwarding: {s:?}");
        // A row that is not the owner's own, or not where it is now, is not published.
        assert_eq!(w.publish_resources(&Row { addr: "elsewhere:1".into(), ..catalogue(3, 0, 2, true) }, 1_000), 0);
        assert_eq!(w.publish_resources(&catalogue(3, 1, 2, true), 1_000), 0);
        w.set_online(3, false);
        assert_eq!(w.publish_resources(&catalogue(3, 0, 2, true), 1_000), 0);
    }

    /// An offer is a candidate for its lifetime and no longer, whatever the owner's clock says.
    #[test]
    fn an_offer_ends_with_its_lifetime_also_when_the_owners_clock_is_ahead() {
        let mut w = world(2, 1, SimFaults::default(), 22);
        w.on_received(offer(catalogue(1, 0, 1, true), 2, 1, 50_000), 10_000);
        assert_eq!(w.offered_resources(2, 10_000 + OFFER_TTL_MS - 1), item_of(1));
        assert!(w.offered_resources(2, 10_000 + OFFER_TTL_MS).is_empty(), "40 s of clock offset do not lengthen it");
        w.expire(10_000 + OFFER_TTL_MS);
        assert!(w.peers[&2].offers.is_empty(), "and it is forgotten");
        // One that spent its lifetime on the way, or in a store, is not taken in.
        w.on_received(offer(catalogue(1, 0, 2, true), 2, 2, 100_000), 100_000 + OFFER_TTL_MS);
        assert!(w.peers[&2].offers.is_empty());
    }

    /// Of two offers of an owner the newer row wins, in either order; the same row again only lives longer.
    #[test]
    fn an_older_offer_never_replaces_a_newer_one() {
        for newer_first in [true, false] {
            let mut w = world(2, 1, SimFaults::default(), 23);
            let (new, old) = (offer(catalogue(1, 0, 5, false), 2, 1, 0), offer(catalogue(1, 0, 4, true), 2, 2, 1_000));
            let (first, second) = if newer_first { (new, old) } else { (old, new) };
            w.on_received(first, 1_000);
            w.on_received(second, 1_000);
            assert!(w.offered_resources(2, 1_000).is_empty(), "version 5 says the pump is taken; newer first: {newer_first}");
        }
        let mut w = world(2, 1, SimFaults::default(), 23);
        w.on_received(offer(catalogue(1, 0, 4, true), 2, 1, 0), 0);
        w.on_received(offer(catalogue(1, 0, 4, true), 2, 2, 20_000), 20_000);
        assert_eq!(w.offered_resources(2, OFFER_TTL_MS + 10_000), item_of(1), "advertised again at 20 s");
    }

    /// A claim the owner refused is not tried again from the same offer.
    #[test]
    fn a_refused_offer_is_no_candidate_until_it_is_advertised_again() {
        let mut w = world(3, 1, SimFaults::default(), 24);
        w.publish_resources(&catalogue(1, 0, 1, true), 0);
        run(&mut w, 0, 500);
        w.offer_refused(2, ResourceRef { owner: 1, item: 0 });
        assert!(w.offered_resources(2, 500).is_empty());
        assert_eq!(w.offered_resources(3, 500), item_of(1), "another peer's copy is its own");
        w.publish_resources(&catalogue(1, 0, 1, true), 1_000);
        run(&mut w, 1_000, 1_500);
        assert_eq!(w.offered_resources(2, 1_500), item_of(1), "the owner offers it again");
    }

    /// Offers are of the peer's own zone: one that moves drops what it knew of the old one.
    #[test]
    fn a_peer_that_moves_does_not_use_its_old_zones_offers() {
        let mut w = world(4, 2, SimFaults::default(), 25);
        w.publish_resources(&catalogue(2, 0, 1, true), 0);
        run(&mut w, 0, 500);
        assert_eq!(w.offered_resources(4, 500), item_of(2));
        w.set_zone(4, 1);
        assert!(w.offered_resources(4, 500).is_empty());
        w.on_received(offer(catalogue(2, 0, 2, true), 4, 9, 500), 500);
        assert_eq!(w.stats().resource_offers_received, 1, "a late one of the old zone is not taken in");
    }

    /// An offer for a subscriber that is away is held like a summary, and is worthless after its lifetime:
    /// a subscriber back in time gets it, one back later does not.
    #[test]
    fn a_held_offer_is_handed_over_only_within_its_lifetime() {
        for (back, got) in [(12_000, true), (OFFER_TTL_MS + 5_000, false)] {
            let mut w = world(2, 1, SimFaults::default(), 26);
            w.link_mut().set_online(2, false);
            w.set_online(2, false);
            w.publish_resources(&catalogue(1, 0, 1, true), 0);
            w.publish_resources(&catalogue(1, 0, 2, true), 100);
            run(&mut w, 0, back);
            assert_eq!(w.stats().held_obsolete, 1, "the newer offer replaced the older: {:?}", w.stats());
            w.expire(back);
            w.link_mut().set_online(2, true);
            w.set_online(2, true);
            run(&mut w, back, back + 1_000);
            assert_eq!(!w.offered_resources(2, back + 1_000).is_empty(), got, "back at {back} ms: {:?}", w.stats());
            assert_eq!(w.stats().held_resent > 0, got, "one past its lifetime is not even sent: {:?}", w.stats());
            assert_eq!(w.peers[&2].offers.get(&1).map(|(row, _)| row.version), got.then_some(2), "the newer one");
            assert_eq!(w.held_now(), 0, "{:?}", w.stats());
        }
    }

    /// A receiver of another host (on the link, not in this world): its update is held too, and goes to
    /// the address the directory lists it with, once it is listed.
    #[test]
    fn an_update_for_a_peer_of_another_host_is_held_until_it_is_listed_again() {
        let mut w = world(2, 1, SimFaults::default(), 27);
        w.link_mut().add_peer(9, ADDR);
        w.link_mut().set_online(9, false);
        w.set_listeners(0, vec![(1, ADDR.into()), (2, ADDR.into()), (9, ADDR.into())]);
        w.cloud(1, &change(1, 1, 0, 5, None), 0);
        // Its row expires before the link gives up: nobody knows where it is, so nothing is tried.
        run(&mut w, 0, 3_000);
        w.set_listeners(0, vec![(1, ADDR.into()), (2, ADDR.into())]);
        run(&mut w, 3_000, 10_000);
        w.link_mut().set_online(9, true);
        run(&mut w, 10_000, 20_000);
        assert_eq!((w.held_now(), w.stats().held_resent), (1, 0), "held, and not sent blindly: {:?}", w.stats());
        // Listed again: the next try reaches it.
        w.set_listeners(0, vec![(1, ADDR.into()), (2, ADDR.into()), (9, ADDR.into())]);
        run(&mut w, 20_000, 25_000);
        assert_eq!((w.held_now(), w.stats().held_resent, w.stats().held_acked), (0, 1, 1), "{:?}", w.stats());
    }

    /// A held summary that reaches a peer of another host is acknowledged to its reporter there.
    #[test]
    fn a_held_summary_from_another_host_is_acknowledged_to_its_reporter() {
        for listed in [true, false] {
            let mut w = world(2, 1, SimFaults::default(), 28);
            w.link_mut().add_peer(9, ADDR);
            let mut who = vec![(1, ADDR.to_string()), (2, ADDR.to_string())];
            if listed {
                who.push((9, ADDR.to_string()));
            }
            w.set_listeners(0, who);
            let body = Body::Summary(change(9, 1, 0, 5, None));
            w.on_received(Envelope { id: MsgId { origin: 9, incarnation: 1, seq: 1 }, from: 9, to: 2, hops: 0, created_ms: 0, body }, 10);
            assert_eq!(w.stats().acks_sent, listed as u64, "listed: {listed}");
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

    /// The measurements at the end of a run are the same however many worlds hold the peers (`rm-load
    /// --peer-threads`): one world's end, cut into three that each know a third of the peers and of the
    /// sends, and some sends twice. Lossy on purpose, so that neither number is trivially perfect.
    #[test]
    fn delivery_and_agreement_over_several_worlds_are_those_of_one() {
        for seed in 0..20 {
            let mut rng = SplitMix64::new(seed ^ 0xD164);
            let mut w = world(30, 3, SimFaults { loss_permille: 700, dup_permille: 0, delay_ms: (1, 900) }, seed);
            for seq in 1..=40 {
                let p = 1 + rng.below(30);
                let zone = w.zone_of(p).unwrap();
                w.cloud(p, &change(p, seq, zone, seq, (seq % 2 == 0).then_some(1)), seq * 20);
                run(&mut w, seq * 20, seq * 20 + 10);
                if seq % 3 == 0 {
                    // Told again at a higher version: whoever misses it holds the older one.
                    w.cloud(p, &change(p, seq, zone, 100 + seq, Some(2)), seq * 20 + 10);
                    run(&mut w, seq * 20 + 10, seq * 20 + 20);
                }
            }
            w.set_online(7, false);
            let now = 1_000;
            let all = w.snapshot();
            let mut parts = vec![WorldSnapshot { targets: BTreeMap::new(), peers: BTreeMap::new() }; 3];
            for (id, p) in all.peers.clone() {
                parts[id as usize % 3].peers.insert(id, p);
            }
            for (id, (expires, to)) in all.targets.clone() {
                for (p, version) in to {
                    let first = rng.below(3) as usize;
                    parts[first].targets.entry(id).or_insert_with(|| (expires, BTreeMap::new())).1.insert(p, version);
                    // Told again from another world, of an older version.
                    let again = rng.below(3) as usize;
                    if again != first {
                        parts[again].targets.entry(id).or_insert_with(|| (expires, BTreeMap::new())).1.insert(p, version % 100);
                    }
                }
            }
            let (got, sent) = w.delivery(now);
            assert!(got > 0 && got < sent, "seed {seed}: {got} of {sent}");
            assert_eq!(WorldSnapshot::delivery(&parts, now), (got, sent), "seed {seed}");
            assert_eq!(WorldSnapshot::delivery(&parts, u64::MAX), (0, 0), "every incident has expired");
            let (agree, pairs) = w.agreement();
            assert!(agree > 0 && agree < pairs, "seed {seed}: {agree} of {pairs}");
            assert_eq!(WorldSnapshot::agreement(&parts), (agree, pairs), "seed {seed}");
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
