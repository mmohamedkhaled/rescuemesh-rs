//! Zone dissemination (Phase 2, student 2, design log D110-D119): how a summary reaches every peer that
//! listens to its zone, peer to peer, with a fixed number of messages per listener and no broadcast
//! storm. The design is in `docs/superpowers/specs/2026-11-30-zone-dissemination-design.md`.
//!
//! **Split list (the default, `Mode::SplitList`).** The origin, the incident's reporter, takes the
//! zone's listener list from the directory, splits it into `fanout` parts and sends each part's first
//! member the summary together with the rest of that part (`Body::Disseminate`). Each receiver keeps
//! the summary, acknowledges it to the origin (`Body::IncidentAck`) and splits its own part again. So:
//!
//! 1. **Split.** A part never holds more than `max_part` members, so a message always fits in a frame.
//! 2. **Seen set.** A receiver handles each message ID once; a second copy (from another sender, or a
//!    pass after a `GaveUp` that was not a real failure) is counted as a duplicate and dropped.
//! 3. **Forwarding is a duty.** On the first copy of an ID a receiver always forwards its part and
//!    always acknowledges, whatever its incident view says, so its part never depends on its news.
//! 4. **Hop limit.** A receiver whose forward would reach the hop limit sends every member of its part
//!    directly instead of splitting again: the limit bounds the depth and never leaves anyone out.
//! 5. **Pass on `GaveUp`.** If the link gives up on a member, that member's job goes to the next
//!    member of its part, under the same ID (the next member was never sent it by this peer).
//! 6. **Repair.** The origin waits `ack_timeout_ms` (longer than the link's give-up), then sends every
//!    listener that has not acknowledged the summary directly, once, under a new ID.
//! 7. **Held, not forwarded.** What goes to the pending store (student 3) is a plain `Body::Summary`
//!    with the part removed, so a peer that comes back does not forward to a part long after the fact.
//!
//! **Random push (`Mode::RandomPush`)**, for the measured comparison only: the origin sends `fanout`
//! random listeners the summary, and each receiver of a new ID sends it on to `fanout` random listeners
//! from its own list, until the hop limit. No parts, no acknowledgements, no repair: classic push
//! gossip, which pays for reach with duplicates and still misses listeners now and then.
//!
//! Like every core (`peer` module doc) this does no I/O: it takes what arrived and the time, and returns
//! what to send. Message IDs come from the peer's one `MsgIds`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use super::msg::{Body, Dissem, Envelope, IncidentAck, Member, MsgId, MsgIds, PeerId, MAX_HOPS};
use super::Outgoing;
use crate::types::{IncidentChange, Index, RequestId};
use crate::util::{mix, SplitMix64};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Split the listener list, acknowledge, repair (the design's approach B, the default).
    SplitList,
    /// Push to random listeners until the hop limit (approach A, for the comparison only).
    RandomPush,
}

impl Mode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Mode::SplitList => "split",
            Mode::RandomPush => "random",
        }
    }
}

impl std::str::FromStr for Mode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "split" | "split-list" => Ok(Mode::SplitList),
            "random" | "random-push" => Ok(Mode::RandomPush),
            _ => Err(format!("unknown dissemination mode {s} (split or random)")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GossipConfig {
    /// Parts per split (split list), or receivers per forward (random push).
    pub fanout: usize,
    /// No envelope of a dissemination goes further than this many hops from its origin.
    pub hop_limit: u8,
    /// How long the origin waits for acknowledgements before its one repair. Longer than the link's
    /// give-up (`LinkTimers::give_up_ms`, 6,000 ms by default), so that passes after `GaveUp` come
    /// first and the repair only catches what they could not.
    pub ack_timeout_ms: u64,
    /// After the repair, how long the origin still waits before it counts a listener as unreached.
    pub unreached_after_ms: u64,
    /// How long a message ID is remembered, and how many at most (the oldest go first).
    pub seen_ttl_ms: u64,
    pub seen_max: usize,
    /// Most members in one part (with its head), so that a `Disseminate` fits in `MAX_P2P_FRAME`.
    pub max_part: usize,
    pub mode: Mode,
}

impl Default for GossipConfig {
    fn default() -> Self {
        GossipConfig {
            fanout: 3,
            hop_limit: 4,
            ack_timeout_ms: 7_000,
            unreached_after_ms: 7_000,
            seen_ttl_ms: 60_000,
            seen_max: 100_000,
            max_part: 1_000,
            mode: Mode::SplitList,
        }
    }
}

impl GossipConfig {
    /// The settings in their allowed ranges.
    pub fn clamped(mut self) -> Self {
        self.fanout = self.fanout.max(1);
        self.hop_limit = self.hop_limit.clamp(1, MAX_HOPS);
        self.max_part = self.max_part.max(1);
        self.seen_max = self.seen_max.max(1);
        self
    }
}

/// What one peer's core did. Sums over peers give the world's numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GossipStats {
    /// Disseminations this peer started, and the listeners they were for.
    pub published: u64,
    pub targets: u64,
    /// Envelopes this core handed to the link, by kind. Their sum is the cost the bound counts.
    pub first_sends: u64,
    pub forwards: u64,
    pub passes: u64,
    pub repairs: u64,
    pub acks_sent: u64,
    /// First copies of a `Disseminate` received, and further copies of an ID already seen.
    pub delivered: u64,
    pub duplicates: u64,
    /// Acknowledgements the origin received that cleared a listener from its wait.
    pub acks_cleared: u64,
    /// Listeners that never acknowledged, even after the repair.
    pub unreached: u64,
    /// Envelopes given back for the pending store.
    pub held: u64,
    /// Message IDs forgotten for age or for room.
    pub seen_dropped: u64,
}

impl GossipStats {
    /// Every envelope this core asked the link to send (the link's own resends not included).
    pub fn envelopes(&self) -> u64 {
        self.first_sends + self.forwards + self.passes + self.repairs + self.acks_sent
    }

    pub fn add(&mut self, o: &GossipStats) {
        self.published += o.published;
        self.targets += o.targets;
        self.first_sends += o.first_sends;
        self.forwards += o.forwards;
        self.passes += o.passes;
        self.repairs += o.repairs;
        self.acks_sent += o.acks_sent;
        self.delivered += o.delivered;
        self.duplicates += o.duplicates;
        self.acks_cleared += o.acks_cleared;
        self.unreached += o.unreached;
        self.held += o.held;
        self.seen_dropped += o.seen_dropped;
    }
}

/// What `on_received` found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Handled {
    /// The summary to hand to the incident view: set for the first copy of a `Disseminate`.
    pub summary: Option<IncidentChange>,
    /// An acknowledgement addressed to this peer (for the view's own tracking).
    pub ack: Option<IncidentAck>,
    /// A copy of a message ID this peer had already handled.
    pub duplicate: bool,
    /// What to send now: acknowledgement and forwards.
    pub out: Vec<Outgoing>,
}

/// What `on_gave_up` decided.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GaveUp {
    /// The failed member's job, passed to the next member of its part.
    pub out: Vec<Outgoing>,
    /// The envelope to keep for its receiver (student 3's pending store), as a plain summary.
    pub hold: Option<Envelope>,
}

/// One dissemination the origin is waiting on.
struct Waiting {
    summary: IncidentChange,
    /// Listeners that have not acknowledged yet, with their addresses.
    missing: BTreeMap<PeerId, String>,
    /// When the repair is due, then (after it) when the rest count as unreached.
    due_ms: u64,
    repaired: bool,
}

/// One peer's dissemination core.
pub struct GossipCore {
    me: PeerId,
    addr: String,
    cfg: GossipConfig,
    rng: SplitMix64,
    /// Message IDs handled, with the time each was first seen; `order` gives the oldest first.
    seen: HashMap<MsgId, u64>,
    order: VecDeque<(u64, MsgId)>,
    /// The origin's waits, by `(incident, version)`.
    waiting: BTreeMap<(RequestId, Index), Waiting>,
    stats: GossipStats,
    /// Delivery times of first copies, ms from `created_ms` (the origin's clock; measurement only).
    latencies: Vec<u64>,
    /// Hops of first copies, for the depth the tree reached.
    hops: Vec<u8>,
}

impl GossipCore {
    pub fn new(me: PeerId, addr: &str, cfg: GossipConfig) -> Self {
        GossipCore {
            me,
            addr: addr.to_string(),
            cfg: cfg.clamped(),
            rng: SplitMix64::new(mix(me ^ 0x5EED_0F_6055_1D)),
            seen: HashMap::new(),
            order: VecDeque::new(),
            waiting: BTreeMap::new(),
            stats: GossipStats::default(),
            latencies: Vec::new(),
            hops: Vec::new(),
        }
    }

    pub fn config(&self) -> GossipConfig {
        self.cfg
    }

    /// The peer moved to another address (its directory row changed).
    pub fn set_addr(&mut self, addr: &str) {
        self.addr = addr.to_string();
    }

    pub fn stats(&self) -> GossipStats {
        self.stats
    }

    /// Delivery times and hop counts of first copies since the last call.
    pub fn take_samples(&mut self) -> (Vec<u64>, Vec<u8>) {
        (std::mem::take(&mut self.latencies), std::mem::take(&mut self.hops))
    }

    /// Disseminations still waiting for acknowledgements.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// Whether this peer has handled `id`.
    pub fn has_seen(&self, id: &MsgId) -> bool {
        self.seen.contains_key(id)
    }

    // ------------------------------------------------------------------------------------------------
    // The origin
    // ------------------------------------------------------------------------------------------------

    /// Start disseminating `summary` to `listeners` (the zone's listener list from the directory, with
    /// their addresses). This peer should be the incident's reporter: one origin per change keeps one
    /// tree per change.
    pub fn publish(&mut self, summary: &IncidentChange, listeners: &[Member], ids: &mut MsgIds, now_ms: u64) -> Vec<Outgoing> {
        let mut members = self.order_for(summary.incident.id, listeners);
        if members.is_empty() {
            return Vec::new();
        }
        self.stats.published += 1;
        self.stats.targets += members.len() as u64;
        let id = ids.fresh();
        self.remember(id, now_ms);
        let mut out = Vec::new();
        match self.cfg.mode {
            Mode::SplitList => {
                let key = (summary.incident.id, summary.changed_at);
                let missing: BTreeMap<PeerId, String> = members.iter().cloned().collect();
                self.waiting.insert(key, Waiting { summary: summary.clone(), missing, due_ms: now_ms + self.cfg.ack_timeout_ms, repaired: false });
                for part in split(&members, self.cfg.fanout, self.cfg.max_part) {
                    out.push(self.dissem(id, &part[0], 0, now_ms, summary, part[1..].to_vec()));
                    self.stats.first_sends += 1;
                }
            }
            Mode::RandomPush => {
                self.shuffle(&mut members);
                for m in members.iter().take(self.cfg.fanout) {
                    out.push(self.dissem(id, m, 0, now_ms, summary, Vec::new()));
                    self.stats.first_sends += 1;
                }
            }
        }
        out
    }

    /// Repairs that are due, and listeners that are now counted as unreached.
    pub fn tick(&mut self, ids: &mut MsgIds, now_ms: u64) -> Vec<Outgoing> {
        self.forget_old(now_ms);
        let due: Vec<(RequestId, Index)> = self.waiting.iter().filter(|(_, w)| w.due_ms <= now_ms).map(|(k, _)| *k).collect();
        let mut out = Vec::new();
        for key in due {
            let w = self.waiting.get_mut(&key).expect("due key");
            if w.missing.is_empty() {
                self.waiting.remove(&key);
                continue;
            }
            if w.repaired {
                self.stats.unreached += w.missing.len() as u64;
                self.waiting.remove(&key);
                continue;
            }
            // Rule 6: a new ID, because the members may have been sent the first one already.
            w.repaired = true;
            w.due_ms = now_ms + self.cfg.unreached_after_ms;
            let id = ids.fresh();
            let (summary, missing) = (w.summary.clone(), w.missing.clone());
            self.remember(id, now_ms);
            for m in missing {
                out.push(self.dissem(id, &m, 0, now_ms, &summary, Vec::new()));
                self.stats.repairs += 1;
            }
        }
        out
    }

    // ------------------------------------------------------------------------------------------------
    // Every peer
    // ------------------------------------------------------------------------------------------------

    /// An envelope the link delivered to this peer. `listeners` is this peer's own listener list for
    /// the envelope's zone, used only by random push. Bodies that are not dissemination's (a plain
    /// `Summary` from the pending store, other roles' variants) come back untouched: `Handled::default`.
    pub fn on_received(&mut self, env: &Envelope, listeners: &[Member], ids: &mut MsgIds, now_ms: u64) -> Handled {
        match &env.body {
            Body::Disseminate(d) => self.on_dissem(env, d, listeners, ids, now_ms),
            Body::IncidentAck(ack) => {
                self.on_ack(ack);
                Handled { ack: Some(*ack), ..Handled::default() }
            }
            _ => Handled::default(),
        }
    }

    fn on_dissem(&mut self, env: &Envelope, d: &Dissem, listeners: &[Member], ids: &mut MsgIds, now_ms: u64) -> Handled {
        // Rule 2: each ID once.
        if self.seen.contains_key(&env.id) {
            self.stats.duplicates += 1;
            return Handled { duplicate: true, ..Handled::default() };
        }
        self.remember(env.id, now_ms);
        self.stats.delivered += 1;
        self.latencies.push(now_ms.saturating_sub(env.created_ms));
        self.hops.push(env.hops);
        let mut out = Vec::new();
        let next = env.hops.saturating_add(1);
        match self.cfg.mode {
            Mode::SplitList => {
                // Rule 3: acknowledge and forward on every first copy, whatever the view says.
                if d.origin != self.me {
                    let ack = IncidentAck { incident: d.summary.incident.id, by: self.me, version: d.summary.changed_at };
                    let e = Envelope { id: ids.fresh(), from: self.me, to: d.origin, hops: 0, created_ms: now_ms, body: Body::IncidentAck(ack) };
                    out.push(Outgoing { addr: d.origin_addr.clone(), env: e });
                    self.stats.acks_sent += 1;
                }
                let part: Vec<Member> = d.part.iter().filter(|(p, _)| *p != self.me).cloned().collect();
                if !part.is_empty() {
                    if next < self.cfg.hop_limit {
                        for sub in split(&part, self.cfg.fanout, self.cfg.max_part) {
                            out.push(self.forward(env, d, &sub[0], next, sub[1..].to_vec()));
                        }
                    } else {
                        // Rule 4: at the hop limit, the rest of the part directly.
                        for m in &part {
                            out.push(self.forward(env, d, m, next, Vec::new()));
                        }
                    }
                }
            }
            Mode::RandomPush => {
                if next <= self.cfg.hop_limit {
                    let mut pool: Vec<Member> = listeners.iter().filter(|(p, _)| *p != self.me && *p != env.from && *p != d.origin).cloned().collect();
                    pool.sort();
                    pool.dedup_by(|a, b| a.0 == b.0);
                    self.shuffle(&mut pool);
                    for m in pool.iter().take(self.cfg.fanout) {
                        out.push(self.forward(env, d, m, next, Vec::new()));
                    }
                }
            }
        }
        Handled { summary: Some(d.summary.clone()), out, ..Handled::default() }
    }

    /// An acknowledgement to this peer: the listener is no longer waited for, for this version and
    /// every older one.
    fn on_ack(&mut self, ack: &IncidentAck) {
        let keys: Vec<(RequestId, Index)> =
            self.waiting.range((ack.incident, 0)..=(ack.incident, ack.version)).filter(|(_, w)| w.missing.contains_key(&ack.by)).map(|(k, _)| *k).collect();
        for k in keys {
            if let Some(w) = self.waiting.get_mut(&k) {
                if w.missing.remove(&ack.by).is_some() {
                    self.stats.acks_cleared += 1;
                }
            }
        }
    }

    /// The link gave up on an envelope this peer sent.
    pub fn on_gave_up(&mut self, env: Envelope) -> GaveUp {
        let Body::Disseminate(d) = &env.body else {
            // An acknowledgement or another body: kept for its receiver as it is.
            self.stats.held += 1;
            return GaveUp { out: Vec::new(), hold: Some(env) };
        };
        let mut out = Vec::new();
        // Rule 5: the failed member's job to the next member of its part. The origin skips members
        // that have acknowledged meanwhile (they have it, and their own parts are under way).
        let mut rest: Vec<Member> = d.part.iter().filter(|(p, _)| *p != self.me && *p != env.to).cloned().collect();
        if d.origin == self.me {
            let acked = |p: &PeerId| self.waiting.get(&(d.summary.incident.id, d.summary.changed_at)).is_some_and(|w| !w.missing.contains_key(p));
            rest.retain(|(p, _)| !acked(p));
        }
        if !rest.is_empty() {
            let head = rest.remove(0);
            let e = Envelope { id: env.id, from: self.me, to: head.0, hops: env.hops, created_ms: env.created_ms, body: Body::Disseminate(Dissem { part: rest, ..d.clone() }) };
            out.push(Outgoing { addr: head.1, env: e });
            self.stats.passes += 1;
        }
        // Rule 7: the failed member's own copy goes to the store as a plain summary.
        self.stats.held += 1;
        let summary = d.summary.clone();
        let hold = Envelope { body: Body::Summary(summary), ..env };
        GaveUp { out, hold: Some(hold) }
    }

    // ------------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------------

    fn dissem(&self, id: MsgId, to: &Member, hops: u8, now_ms: u64, summary: &IncidentChange, part: Vec<Member>) -> Outgoing {
        let body = Body::Disseminate(Dissem { summary: summary.clone(), origin: self.me, origin_addr: self.addr.clone(), part });
        Outgoing { addr: to.1.clone(), env: Envelope { id, from: self.me, to: to.0, hops, created_ms: now_ms, body } }
    }

    fn forward(&mut self, env: &Envelope, d: &Dissem, to: &Member, hops: u8, part: Vec<Member>) -> Outgoing {
        self.stats.forwards += 1;
        let body = Body::Disseminate(Dissem { part, ..d.clone() });
        Outgoing { addr: to.1.clone(), env: Envelope { id: env.id, from: self.me, to: to.0, hops, created_ms: env.created_ms, body } }
    }

    /// The listeners without this peer and without repeats, in an order that depends on the incident,
    /// so that different incidents use different trees and the forwarding work spreads.
    fn order_for(&self, incident: RequestId, listeners: &[Member]) -> Vec<Member> {
        let salt = mix(incident.client.rotate_left(17) ^ incident.seq);
        let mut seen = BTreeSet::new();
        let mut v: Vec<(u64, Member)> =
            listeners.iter().filter(|(p, _)| *p != self.me && seen.insert(*p)).map(|m| (mix(salt ^ m.0), m.clone())).collect();
        v.sort();
        v.into_iter().map(|(_, m)| m).collect()
    }

    fn shuffle(&mut self, v: &mut [Member]) {
        for i in (1..v.len()).rev() {
            let j = self.rng.below(i as u64 + 1) as usize;
            v.swap(i, j);
        }
    }

    fn remember(&mut self, id: MsgId, now_ms: u64) {
        if self.seen.insert(id, now_ms).is_none() {
            self.order.push_back((now_ms, id));
        }
        while self.seen.len() > self.cfg.seen_max {
            let Some((_, old)) = self.order.pop_front() else { break };
            if self.seen.remove(&old).is_some() {
                self.stats.seen_dropped += 1;
            }
        }
    }

    fn forget_old(&mut self, now_ms: u64) {
        while let Some((t, id)) = self.order.front().copied() {
            if now_ms.saturating_sub(t) < self.cfg.seen_ttl_ms {
                break;
            }
            self.order.pop_front();
            if self.seen.remove(&id).is_some() {
                self.stats.seen_dropped += 1;
            }
        }
    }
}

/// Cut `members` into at least `fanout` parts (fewer if there are fewer members), more if a part would
/// exceed `max_part`, of near-equal sizes, in order. Every member is in exactly one part.
pub fn split(members: &[Member], fanout: usize, max_part: usize) -> Vec<Vec<Member>> {
    if members.is_empty() {
        return Vec::new();
    }
    let n = members.len();
    let parts = fanout.max(n.div_ceil(max_part.max(1))).min(n).max(1);
    let (base, extra) = (n / parts, n % parts);
    let mut out = Vec::with_capacity(parts);
    let mut at = 0;
    for i in 0..parts {
        let len = base + usize::from(i < extra);
        out.push(members[at..at + len].to_vec());
        at += len;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::link::LinkTimers;
    use crate::peer::sim::{SimFaults, SimLinks};
    use crate::peer::{LinkEvent, PeerLink};
    use crate::types::{Category, Incident, IncidentSpec, IncidentStatus};

    const ORIGIN: PeerId = 1_000;

    fn change(seq: u64, changed_at: Index) -> IncidentChange {
        let id = RequestId { client: ORIGIN, seq };
        let spec = IncidentSpec { reporter: ORIGIN, category: Category::Flooding, zone: 5, severity: 3, created_ms: 0, ttl_ms: 600_000 };
        IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Open }, changed_at, outcome: None }
    }

    fn addr(p: PeerId) -> String {
        format!("10.0.0.{}:7400", p % 250)
    }

    /// Peers on the fake network, each with its own core: what the workload does, reduced to
    /// dissemination. A muted peer is a process that crashed right after its link acknowledged a frame:
    /// it takes nothing in and sends nothing.
    struct Net {
        link: SimLinks,
        cfg: GossipConfig,
        cores: BTreeMap<PeerId, (GossipCore, MsgIds)>,
        listeners: Vec<Member>,
        muted: BTreeSet<PeerId>,
        /// Every summary version each peer took in, from first copies.
        got: BTreeMap<PeerId, BTreeSet<Index>>,
        held: u64,
        incarnation: u64,
    }

    impl Net {
        fn new(seed: u64, n: u64, cfg: GossipConfig, faults: SimFaults) -> Net {
            let mut link = SimLinks::with(seed, faults, LinkTimers::default());
            let mut cores = BTreeMap::new();
            let mut listeners = Vec::new();
            for p in (1..=n).chain([ORIGIN]) {
                link.add_peer(p, &addr(p));
                cores.insert(p, (GossipCore::new(p, &addr(p), cfg), MsgIds::new(p, 1)));
                if p != ORIGIN {
                    listeners.push((p, addr(p)));
                }
            }
            link.poll(0);
            Net { link, cfg, cores, listeners, muted: BTreeSet::new(), got: BTreeMap::new(), held: 0, incarnation: 1 }
        }

        fn publish(&mut self, c: &IncidentChange, now: u64) {
            let listeners = self.listeners.clone();
            let (core, ids) = self.cores.get_mut(&ORIGIN).unwrap();
            for o in core.publish(c, &listeners, ids, now) {
                self.link.send(o);
            }
        }

        /// The peer's process stops and starts again: a new core and new IDs, nothing remembered.
        fn restart(&mut self, p: PeerId) {
            self.incarnation += 1;
            self.link.restart(p);
            self.cores.insert(p, (GossipCore::new(p, &addr(p), self.cfg), MsgIds::new(p, self.incarnation)));
        }

        fn step(&mut self, now: u64) {
            let mut out = Vec::new();
            for ev in self.link.poll(now) {
                match ev {
                    LinkEvent::Received(env) => {
                        if self.muted.contains(&env.to) {
                            continue;
                        }
                        let listeners = self.listeners.clone();
                        let (core, ids) = self.cores.get_mut(&env.to).unwrap();
                        let h = core.on_received(&env, &listeners, ids, now);
                        if let Some(c) = h.summary {
                            self.got.entry(env.to).or_default().insert(c.changed_at);
                        }
                        out.extend(h.out);
                    }
                    LinkEvent::GaveUp(env) => {
                        if self.muted.contains(&env.from) {
                            continue;
                        }
                        let g = self.cores.get_mut(&env.from).unwrap().0.on_gave_up(env);
                        self.held += g.hold.is_some() as u64;
                        out.extend(g.out);
                    }
                    LinkEvent::Delivered { .. } => {}
                }
            }
            for (p, (core, ids)) in self.cores.iter_mut() {
                if !self.muted.contains(p) {
                    out.extend(core.tick(ids, now));
                }
            }
            for o in out {
                self.link.send(o);
            }
        }

        fn run(&mut self, from: u64, to: u64) {
            let mut t = from;
            while t <= to {
                self.step(t);
                t += 10;
            }
        }

        fn stats(&self) -> GossipStats {
            let mut s = GossipStats::default();
            for (c, _) in self.cores.values() {
                s.add(&c.stats());
            }
            s
        }

        fn missing(&self, version: Index) -> Vec<PeerId> {
            self.listeners.iter().map(|(p, _)| *p).filter(|p| !self.muted.contains(p) && !self.got.get(p).is_some_and(|v| v.contains(&version))).collect()
        }
    }

    fn members(n: u64) -> Vec<Member> {
        (1..=n).map(|p| (p, addr(p))).collect()
    }

    #[test]
    fn split_puts_every_member_in_exactly_one_part_of_near_equal_size() {
        for n in [1u64, 2, 3, 9, 10, 1_000] {
            for f in [1usize, 2, 3, 8] {
                let parts = split(&members(n), f, 1_000);
                let all: Vec<PeerId> = parts.iter().flatten().map(|m| m.0).collect();
                assert_eq!(all, (1..=n).collect::<Vec<_>>(), "n {n} f {f}");
                assert_eq!(parts.len(), f.min(n as usize));
                let (lo, hi) = (parts.iter().map(Vec::len).min().unwrap(), parts.iter().map(Vec::len).max().unwrap());
                assert!(hi - lo <= 1);
            }
        }
        // A part never holds more than max_part: more parts instead.
        let parts = split(&members(1_000), 3, 100);
        assert_eq!(parts.len(), 10);
        assert!(parts.iter().all(|p| p.len() <= 100));
        assert!(split(&[], 3, 10).is_empty());
    }

    #[test]
    fn the_worked_example_nine_listeners_two_messages_each() {
        let cfg = GossipConfig { fanout: 3, hop_limit: 3, ..GossipConfig::default() };
        let mut net = Net::new(1, 9, cfg, SimFaults::default());
        net.publish(&change(1, 7), 0);
        net.run(0, 20_000);
        assert!(net.missing(7).is_empty(), "missing {:?}", net.missing(7));
        let s = net.stats();
        // 3 first sends and 6 forwards reach the 9 listeners; each acknowledges once.
        assert_eq!((s.first_sends, s.forwards, s.acks_sent, s.repairs, s.passes), (3, 6, 9, 0, 0));
        assert_eq!((s.delivered, s.duplicates, s.acks_cleared, s.unreached), (9, 0, 9, 0));
        assert_eq!(s.envelopes(), 18);
        assert_eq!(net.cores[&ORIGIN].0.waiting(), 0, "every acknowledgement cleared the wait");
    }

    #[test]
    fn a_forwarder_that_crashes_after_receiving_is_repaired_from_the_origin() {
        let cfg = GossipConfig { fanout: 3, hop_limit: 3, ..GossipConfig::default() };
        let mut net = Net::new(1, 9, cfg, SimFaults::default());
        let c = change(1, 7);
        // Find the head of one part, and mute it: its link acknowledges, but it never forwards.
        let order = net.cores[&ORIGIN].0.order_for(c.incident.id, &net.listeners);
        let head = split(&order, 3, 1_000)[1][0].0;
        let part: Vec<PeerId> = split(&order, 3, 1_000)[1][1..].iter().map(|m| m.0).collect();
        net.muted.insert(head);
        net.publish(&c, 0);
        net.run(0, 5_000);
        for p in &part {
            assert!(!net.got.contains_key(p), "before the repair, {p} has nothing");
        }
        net.run(5_010, 30_000);
        assert!(net.missing(7).is_empty(), "missing {:?}", net.missing(7));
        let s = net.stats();
        // 2 repairs for the crashed head's part; the head itself stays unreached.
        assert_eq!((s.repairs, s.unreached), (part.len() as u64 + 1, 1));
        assert!(s.envelopes() <= 4 * 9 + 3);
    }

    #[test]
    fn when_the_link_gives_up_on_a_head_its_part_goes_to_the_next_member() {
        let cfg = GossipConfig { fanout: 2, hop_limit: 4, ..GossipConfig::default() };
        let mut net = Net::new(3, 10, cfg, SimFaults::default());
        let c = change(1, 4);
        let order = net.cores[&ORIGIN].0.order_for(c.incident.id, &net.listeners);
        let head = split(&order, 2, 1_000)[0][0].0;
        // The head is out of coverage: every frame to it is lost and the origin's send gives up.
        net.link.set_online(head, false);
        net.publish(&c, 0);
        net.run(0, 6_900);
        net.muted.insert(head);
        let s = net.stats();
        assert_eq!(s.passes, 1, "one pass after the give-up");
        assert_eq!(s.repairs, 0, "the pass came before the repair was due");
        assert!(net.missing(4).is_empty(), "everyone but the head has it: missing {:?}", net.missing(4));
        assert!(net.held >= 1, "the head's own copy is kept for it");
    }

    #[test]
    fn a_second_copy_of_an_id_is_counted_and_not_forwarded() {
        let cfg = GossipConfig::default();
        let mut core = GossipCore::new(7, &addr(7), cfg);
        let mut ids = MsgIds::new(7, 1);
        let d = Dissem { summary: change(1, 3), origin: ORIGIN, origin_addr: addr(ORIGIN), part: members(6) };
        let id = MsgId { origin: ORIGIN, incarnation: 1, seq: 1 };
        let first = Envelope { id, from: ORIGIN, to: 7, hops: 0, created_ms: 0, body: Body::Disseminate(d.clone()) };
        let h = core.on_received(&first, &[], &mut ids, 10);
        assert!(h.summary.is_some() && !h.duplicate);
        assert_eq!(h.out.len(), 1 + 3, "an acknowledgement and three parts");
        // The same message from another sender (a pass after a give-up that was not a real failure).
        let again = Envelope { from: 3, ..first.clone() };
        let h = core.on_received(&again, &[], &mut ids, 20);
        assert!(h.duplicate && h.summary.is_none() && h.out.is_empty());
        assert_eq!(core.stats().duplicates, 1);
    }

    #[test]
    fn at_the_hop_limit_the_rest_of_the_part_is_sent_directly() {
        let cfg = GossipConfig { fanout: 2, hop_limit: 1, ..GossipConfig::default() };
        let mut core = GossipCore::new(7, &addr(7), cfg);
        let mut ids = MsgIds::new(7, 1);
        let d = Dissem { summary: change(1, 3), origin: ORIGIN, origin_addr: addr(ORIGIN), part: members(5) };
        let env = Envelope { id: MsgId { origin: ORIGIN, incarnation: 1, seq: 1 }, from: ORIGIN, to: 7, hops: 0, created_ms: 0, body: Body::Disseminate(d) };
        let h = core.on_received(&env, &[], &mut ids, 10);
        let fwd: Vec<&Outgoing> = h.out.iter().filter(|o| matches!(o.env.body, Body::Disseminate(_))).collect();
        assert_eq!(fwd.len(), 5, "every member directly, none left out");
        for o in fwd {
            assert_eq!(o.env.hops, 1);
            let Body::Disseminate(d) = &o.env.body else { unreachable!() };
            assert!(d.part.is_empty());
        }
    }

    #[test]
    fn a_held_dissemination_is_a_plain_summary_without_its_part() {
        let mut core = GossipCore::new(ORIGIN, &addr(ORIGIN), GossipConfig::default());
        let d = Dissem { summary: change(1, 3), origin: ORIGIN, origin_addr: addr(ORIGIN), part: members(4) };
        let env = Envelope { id: MsgId { origin: ORIGIN, incarnation: 1, seq: 1 }, from: ORIGIN, to: 9, hops: 0, created_ms: 0, body: Body::Disseminate(d) };
        let g = core.on_gave_up(env);
        assert_eq!(g.out.len(), 1, "the part goes to its next member");
        assert_eq!(g.out[0].env.to, 1);
        let Body::Disseminate(passed) = &g.out[0].env.body else { panic!("a pass is a dissemination") };
        assert_eq!(passed.part.iter().map(|m| m.0).collect::<Vec<_>>(), vec![2, 3, 4]);
        let hold = g.hold.expect("held for the member that failed");
        assert!(matches!(hold.body, Body::Summary(_)));
        assert_eq!(hold.to, 9);
    }

    #[test]
    fn an_acknowledgement_for_a_newer_version_clears_the_older_wait() {
        let mut core = GossipCore::new(ORIGIN, &addr(ORIGIN), GossipConfig::default());
        let mut ids = MsgIds::new(ORIGIN, 1);
        core.publish(&change(1, 3), &members(2), &mut ids, 0);
        let ack = |by, version| Envelope {
            id: MsgId { origin: by, incarnation: 1, seq: version },
            from: by,
            to: ORIGIN,
            hops: 0,
            created_ms: 0,
            body: Body::IncidentAck(IncidentAck { incident: change(1, 0).incident.id, by, version }),
        };
        core.on_received(&ack(1, 3), &[], &mut ids, 10);
        core.on_received(&ack(2, 9), &[], &mut ids, 10);
        assert_eq!(core.stats().acks_cleared, 2);
        assert!(core.tick(&mut ids, 100_000).is_empty(), "nothing to repair");
        assert_eq!(core.waiting(), 0);
    }

    #[test]
    fn the_seen_set_is_bounded_in_size_and_in_age() {
        let cfg = GossipConfig { seen_max: 3, seen_ttl_ms: 1_000, ..GossipConfig::default() };
        let mut core = GossipCore::new(7, &addr(7), cfg);
        for seq in 1..=5 {
            core.remember(MsgId { origin: 1, incarnation: 1, seq }, 0);
        }
        assert_eq!(core.seen.len(), 3);
        assert!(!core.has_seen(&MsgId { origin: 1, incarnation: 1, seq: 1 }), "the oldest went first");
        let mut ids = MsgIds::new(7, 1);
        core.tick(&mut ids, 1_000);
        assert!(core.seen.is_empty(), "every ID older than seen_ttl_ms forgotten");
        assert_eq!(core.stats().seen_dropped, 5);
    }

    /// The role's rule (docs/phase2-work-distribution.md, student 2): with a storm of 1,000 peers in one
    /// zone, under loss, duplication, delay, crashed forwarders and restarts, every reachable listener
    /// gets the summary, and the envelopes the cores send stay within 4n + F.
    #[test]
    fn storm_of_1000_peers_every_reachable_listener_gets_it_within_the_bound() {
        let n = 1_000u64;
        for seed in 1..=12u64 {
            let faults = SimFaults { loss_permille: 50, dup_permille: 20, delay_ms: (1, 40) };
            let cfg = GossipConfig { fanout: 3 + (seed % 3) as usize, hop_limit: 3 + (seed % 4) as u8, ..GossipConfig::default() };
            let mut net = Net::new(seed, n, cfg, faults);
            let mut rng = SplitMix64::new(seed);
            // A few forwarders crash after their link acknowledged; a few others restart mid-way.
            for _ in 0..5 {
                net.muted.insert(1 + rng.below(n));
            }
            let c = change(seed, 11);
            net.publish(&c, 0);
            net.run(0, 300);
            for _ in 0..5 {
                let p = 1 + rng.below(n);
                if !net.muted.contains(&p) {
                    net.restart(p);
                }
            }
            net.run(310, 40_000);
            let missing = net.missing(11);
            assert!(missing.is_empty(), "seed {seed}: reachable listeners missing the summary: {missing:?}");
            let s = net.stats();
            let bound = 4 * n + cfg.fanout as u64;
            assert!(s.envelopes() <= bound, "seed {seed}: {} envelopes for {n} listeners, bound {bound}: {s:?}", s.envelopes());
        }
    }

    /// The comparison (approach A): random push spends more envelopes and still misses listeners at a
    /// low fanout, which is why the split list is the design.
    #[test]
    fn random_push_costs_more_and_can_miss_listeners() {
        let n = 1_000u64;
        let mut split_cost = 0;
        let mut random_cost = 0;
        let mut random_missed = 0;
        for seed in 1..=5u64 {
            for mode in [Mode::SplitList, Mode::RandomPush] {
                let cfg = GossipConfig { fanout: 3, hop_limit: 6, mode, ..GossipConfig::default() };
                let mut net = Net::new(seed, n, cfg, SimFaults::default());
                net.publish(&change(seed, 2), 0);
                net.run(0, 30_000);
                let s = net.stats();
                match mode {
                    Mode::SplitList => {
                        assert!(net.missing(2).is_empty());
                        split_cost += s.envelopes();
                    }
                    Mode::RandomPush => {
                        assert!(s.duplicates > 0, "random push makes duplicates");
                        random_cost += s.envelopes() - s.acks_sent;
                        random_missed += net.missing(2).len();
                    }
                }
            }
        }
        // Split list: about 2 envelopes per listener, acknowledgements included.
        assert!(split_cost <= 5 * (2 * n + 10), "split cost {split_cost}");
        assert!(random_missed > 0 || random_cost > split_cost, "random push either misses or costs more");
    }
}
