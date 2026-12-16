//! The randomized test of design log D131-D135: claims made online and offline, contests, and the
//! shared log's record of them, on a network that loses, duplicates, delays and reorders, with peers that
//! go offline, act on claims or not, undo late or never, and owners that go down and restart.
//!
//! Checked after every simulated millisecond, for every item: everyone who acts on the item and whose
//! claim the owner has seen is the owner's holder or a party of its open contest; and two or more such
//! parties are only allowed while the contest is open. In other words, an item is held by one party or
//! is `Reconciling`, never silently by two. At the end, with every fault healed: every contest is closed
//! at its owner and in the log, every report was recorded, and the log's replicas hold the same state.
//!
//! A claim the owner has not seen yet (still offline, or on its way) is not checked: the double use it
//! may hide is found when the claim arrives. That is the limit recorded in D130.

use std::collections::{BTreeMap, BTreeSet};

use super::reconcile::{Effect, OfflineClaim, ReconcileConfig, Reconciler};
use crate::directory::claim::{ClaimRound, ClaimTable, RoundConfig, RoundState};
use crate::directory::msg::{Caps, ClaimMsg, Claimer, ClientId, Key, ResourceItem, ResourceRef, Role, Row};
use crate::directory::owner::Owner;
use crate::sm::StateMachine;
use crate::types::{CmdKind, Command, ContestReport, Contested, Outcome, Party, RequestId, ResourceKind};
use crate::util::SplitMix64;

const PEERS: usize = 6;
const OWNERS: [ClientId; 3] = [40, 41, 42];
const LEASE_MS: u64 = 300;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    Owner(ClientId),
    Peer(usize),
}

struct SimOwner {
    owner: Owner,
    table: ClaimTable,
    /// The owner's clock is `now - origin`; a restart starts a new one at zero.
    origin: u64,
    /// Down until then: it answers nothing and its reports wait (a crash, or a partition).
    up_at: u64,
    /// Reports on their way to the log, by number.
    sending: BTreeSet<u64>,
}

struct SimPeer {
    rec: Reconciler,
    online: bool,
    toggle_at: u64,
    seq: u64,
    /// What the peer last saw of each owner's row: its key, and which items were free.
    view: BTreeMap<ClientId, (Key, BTreeSet<u32>)>,
    /// Online claims: the round and when it may be forgotten.
    rounds: Vec<(ClaimRound, u64)>,
    /// Undo the claim on this item at this time (the application takes a while, or never does).
    undo_at: BTreeMap<ResourceRef, u64>,
}

struct Sim {
    now: u64,
    rng: SplitMix64,
    owners: BTreeMap<ClientId, SimOwner>,
    items: Vec<ResourceRef>,
    peers: Vec<SimPeer>,
    wire: BTreeMap<(u64, u64), (End, End, ClaimMsg)>,
    /// Reports on their way to the log: `(arrives, n) -> (owner, report number, report)`.
    to_log: BTreeMap<(u64, u64), (ClientId, u64, ContestReport)>,
    log: Vec<Command>,
    replicas: Vec<StateMachine>,
    seq: u64,
    drop_permille: u64,
    dup_permille: u64,
    max_delay: u64,
    faults: bool,
    starting: bool,
    /// `(peer, item, request)` whose speculative claim reached its owner.
    seen_by_owner: BTreeSet<(usize, ResourceRef, RequestId)>,
    /// Contests seen open in the log, contests opened by owners, and the outcomes the log gave reports.
    visible: BTreeSet<(Contested, (u64, u64))>,
    opened: BTreeSet<(Contested, (u64, u64))>,
    outcomes: BTreeMap<&'static str, u64>,
    checks: u64,
    double_checks: u64,
    /// Offline claims last `lease_lo` plus up to `lease_span` ms; one lost claim in `never_undo` is never
    /// undone (its peer gives up), the rest within 200 ms.
    lease_lo: u64,
    lease_span: u64,
    never_undo: u64,
}

fn owner_row(id: ClientId) -> Row {
    let resources = (0..2).map(|item| ResourceItem { item, kind: ResourceKind::Pump, quantity: 1, available: true }).collect();
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: 3, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources, subscribed: vec![] }
}

impl Sim {
    fn new(seed: u64) -> Sim {
        let mut owners = BTreeMap::new();
        let mut items = Vec::new();
        for id in OWNERS {
            let row = owner_row(id);
            items.extend(row.resources.iter().map(|it| ResourceRef { owner: id, item: it.item }));
            owners.insert(id, SimOwner { owner: Owner::new(row, 1, 2_000), table: ClaimTable::new(LEASE_MS, 60_000), origin: 0, up_at: 0, sending: BTreeSet::new() });
        }
        let mut rng = SplitMix64::new(seed);
        let peers = (0..PEERS)
            .map(|i| SimPeer {
                rec: Reconciler::new(Claimer::Client(i as u64), ReconcileConfig { retry_ms: 40, tries: 4 }),
                online: true,
                toggle_at: rng.below(800),
                seq: 0,
                view: BTreeMap::new(),
                rounds: Vec::new(),
                undo_at: BTreeMap::new(),
            })
            .collect();
        let replicas = (0..3).map(|_| StateMachine::new(&[1, 2, 3])).collect();
        Sim {
            now: 0,
            rng,
            owners,
            items,
            peers,
            wire: BTreeMap::new(),
            to_log: BTreeMap::new(),
            log: Vec::new(),
            replicas,
            seq: 0,
            drop_permille: 80,
            dup_permille: 60,
            max_delay: 25,
            faults: true,
            starting: true,
            seen_by_owner: BTreeSet::new(),
            visible: BTreeSet::new(),
            opened: BTreeSet::new(),
            outcomes: BTreeMap::new(),
            checks: 0,
            double_checks: 0,
            lease_lo: 150,
            lease_span: 900,
            never_undo: 5,
        }
    }

    fn owner_up(&self, id: ClientId) -> bool {
        self.now >= self.owners[&id].up_at
    }

    fn post(&mut self, to: End, from: End, msg: ClaimMsg) {
        if self.rng.below(1_000) < self.drop_permille {
            return;
        }
        let copies = if self.rng.below(1_000) < self.dup_permille { 2 } else { 1 };
        for _ in 0..copies {
            let at = self.now + 1 + self.rng.below(self.max_delay);
            self.seq += 1;
            self.wire.insert((at, self.seq), (to, from, msg.clone()));
        }
    }

    fn send_from(&mut self, i: usize, msgs: Vec<ClaimMsg>) {
        // An offline peer reaches nobody.
        if !self.peers[i].online {
            return;
        }
        for m in msgs {
            self.post(End::Owner(m.item().owner), End::Peer(i), m);
        }
    }

    fn next_request(&mut self, i: usize) -> RequestId {
        self.peers[i].seq += 1;
        RequestId { client: 100 + i as u64, seq: self.peers[i].seq }
    }

    /// An item the peer neither holds online nor claims offline.
    fn free_item(&mut self, i: usize) -> Option<ResourceRef> {
        let now = self.now;
        let it = self.items[self.rng.below(self.items.len() as u64) as usize];
        let p = &self.peers[i];
        let busy = p.rec.state(it).is_some() || p.rounds.iter().any(|(r, _)| r.items().any(|x| *x == it) && (r.state() == RoundState::Claiming || r.holds(it, now)));
        (!busy).then_some(it)
    }

    fn peer_step(&mut self, i: usize) {
        let now = self.now;
        // Going offline and coming back.
        if self.faults && now >= self.peers[i].toggle_at {
            let online = !self.peers[i].online;
            self.peers[i].online = online;
            self.peers[i].toggle_at = now + if online { 200 + self.rng.below(800) } else { 50 + self.rng.below(600) };
            if online {
                let out = self.peers[i].rec.on_reconnect(Vec::new(), now);
                self.send_from(i, out);
            }
        }
        let online = self.peers[i].online;
        // While online the peer sees the owners' rows (its copy of the directory), now and then.
        if online && self.rng.below(4) == 0 {
            for (id, o) in &self.owners {
                let free = o.owner.row().resources.iter().filter(|it| it.available).map(|it| it.item).collect();
                self.peers[i].view.insert(*id, (o.owner.row().key(), free));
            }
        }
        if self.starting && self.rng.below(60) == 0 {
            if let Some(item) = self.free_item(i) {
                let request = self.next_request(i);
                if online {
                    let (round, sends) = ClaimRound::start(request, 1, 1, Claimer::Client(i as u64), &[item], RoundConfig { retry_ms: 40, tries: 4 }, now);
                    self.peers[i].rounds.push((round, now));
                    self.send_from(i, sends);
                } else if let Some((seen, free)) = self.peers[i].view.get(&item.owner).cloned() {
                    // Offline, a peer only claims what its copy showed free; some act on it at once.
                    if free.contains(&item.item) {
                        let acted = self.rng.below(2) == 0;
                        let claim = OfflineClaim { item, request, seen, made_ms: now, lease_ms: self.lease_lo + self.rng.below(self.lease_span), acted };
                        self.peers[i].rec.claim_offline(claim, now);
                    }
                }
            }
        }
        // A claim made offline and not acted on yet may be acted on later, still offline.
        if !online && self.rng.below(200) == 0 {
            let items: Vec<ResourceRef> = self.peers[i].rec.items().copied().collect();
            if let Some(it) = items.first() {
                self.peers[i].rec.act(*it);
            }
        }
        // Undo what a lost claim did, after a while; some never get to it before their lease ends.
        let due: Vec<ResourceRef> = self.peers[i].undo_at.iter().filter(|(_, at)| **at <= now).map(|(it, _)| *it).collect();
        for it in due {
            self.peers[i].undo_at.remove(&it);
            if let Some(w) = self.peers[i].rec.undone(it, now) {
                self.send_from(i, vec![w]);
            }
        }
        for e in self.peers[i].rec.take_effects() {
            if let Effect::Undo(it) = e {
                let wait = if self.rng.below(self.never_undo) == 0 { 1_000_000 } else { self.rng.below(200) };
                self.peers[i].undo_at.insert(it, now + wait);
            }
        }
        let out = self.peers[i].rec.tick(now);
        self.send_from(i, out);
        // Online rounds: re-send, and release now and then (otherwise the lease runs out).
        let mut out = Vec::new();
        for (r, _) in self.peers[i].rounds.iter_mut() {
            out.extend(r.tick(now));
        }
        if self.rng.below(100) == 0 {
            for (r, _) in self.peers[i].rounds.iter_mut() {
                if r.state() == RoundState::Held {
                    out.extend(r.release_all());
                }
            }
        }
        self.send_from(i, out);
        for (r, open) in self.peers[i].rounds.iter_mut() {
            if r.state() == RoundState::Claiming || r.held_until().is_some_and(|u| u > now) {
                *open = now;
            }
        }
        self.peers[i].rounds.retain(|(_, open)| now - *open < 300);
    }

    fn deliver(&mut self, to: End, from: End, msg: ClaimMsg) {
        let now = self.now;
        match to {
            End::Owner(id) => {
                if !self.owner_up(id) {
                    return;
                }
                if let (End::Peer(i), ClaimMsg::Speculative { item, request, .. }) = (from, &msg) {
                    self.seen_by_owner.insert((i, *item, *request));
                }
                let o = self.owners.get_mut(&id).unwrap();
                let reply = o.table.handle(&mut o.owner, &msg, now - o.origin);
                if let Some(r) = reply {
                    self.post(from, to, r);
                }
            }
            End::Peer(i) => {
                if !self.peers[i].online {
                    return;
                }
                self.peers[i].rec.on_answer(&msg, now);
                let mut releases = Vec::new();
                for (r, _) in self.peers[i].rounds.iter_mut() {
                    releases.extend(r.on_answer(&msg));
                }
                self.send_from(i, releases);
            }
        }
    }

    fn owners_step(&mut self) {
        let now = self.now;
        let ids: Vec<ClientId> = self.owners.keys().copied().collect();
        for id in ids {
            // Down now and then; half the time it restarts, with its saved table (a persistent owner).
            if self.faults && self.owner_up(id) && self.rng.below(3_000) == 0 {
                let restart = self.rng.below(2) == 0;
                let down = 50 + self.rng.below(400);
                let o = self.owners.get_mut(&id).unwrap();
                o.up_at = now + down;
                if restart {
                    let mut row = o.owner.row().clone();
                    row.incarnation += 1;
                    let incarnation = row.incarnation;
                    let mut table = std::mem::replace(&mut o.table, ClaimTable::new(LEASE_MS, 60_000));
                    o.owner = Owner::new(row, incarnation, 2_000);
                    o.origin = now;
                    table.recover(&mut o.owner, 0);
                    o.table = table;
                    o.sending.clear();
                }
            }
            if !self.owner_up(id) {
                continue;
            }
            let o = self.owners.get_mut(&id).unwrap();
            if now % 10 == 0 {
                o.table.expire(&mut o.owner, now - o.origin);
            }
            // Reports to the log: sent, possibly lost or late, and sent again until recorded.
            let new: Vec<(u64, ContestReport)> = o.table.contests.reports.iter().filter(|(n, _)| !o.sending.contains(n)).map(|(n, r)| (*n, r.clone())).collect();
            for (n, r) in new {
                if self.rng.below(1_000) >= self.drop_permille {
                    self.owners.get_mut(&id).unwrap().sending.insert(n);
                    let at = now + 1 + self.rng.below(self.max_delay * 4);
                    self.seq += 1;
                    self.to_log.insert((at, self.seq), (id, n, r));
                }
            }
        }
    }

    /// A report reaches the log: appended (possibly twice, as two servers may both propose it), and
    /// acknowledged to its owner (the acknowledgement may be lost, so the owner sends it again).
    fn record(&mut self, owner: ClientId, n: u64, report: ContestReport) {
        let by = RequestId { client: 1 << 62 | owner, seq: n };
        let kind = match report {
            ContestReport::Open { item, id, holder, losers } => {
                self.opened.insert((item, (id.epoch, id.n)));
                CmdKind::MarkReconciling { item, id, holder, losers, by }
            }
            ContestReport::Close { item, id, how } => CmdKind::ResolveReconciling { item, id, how, by },
        };
        let copies = if self.rng.below(1_000) < self.dup_permille * 2 { 2 } else { 1 };
        for _ in 0..copies {
            let cmd = Command { origin: 1, seq: self.log.len() as u64, ts_ms: self.now, kind: kind.clone() };
            self.log.push(cmd.clone());
            let index = self.log.len() as u64;
            let outcomes: Vec<Outcome> = self.replicas.iter_mut().map(|r| r.apply(index, &cmd)).collect();
            assert!(outcomes.iter().all(|o| *o == outcomes[0]), "replicas answered differently: {outcomes:?}");
            let name = match outcomes[0] {
                Outcome::Ok => "ok",
                Outcome::Duplicate => "duplicate",
                Outcome::Stale => "stale",
                Outcome::Conflict => "conflict",
                Outcome::Rejected => "rejected",
            };
            *self.outcomes.entry(name).or_default() += 1;
            for (item, r) in &self.replicas[0].reconciling {
                self.visible.insert((*item, (r.id.epoch, r.id.n)));
            }
        }
        // Now and then a replica is replaced by a snapshot of another, as after a restart.
        if self.rng.below(50) == 0 {
            self.replicas[2] = StateMachine::restore(&self.replicas[0].snapshot());
        }
        let lost_ack = self.rng.below(1_000) < self.drop_permille;
        let o = self.owners.get_mut(&owner).unwrap();
        if !lost_ack {
            o.table.reported(n);
        }
        o.sending.remove(&n);
    }

    /// The rule of design log D131, for every item, now.
    fn check(&mut self) {
        let now = self.now;
        for &item in &self.items.clone() {
            let o = &self.owners[&item.owner];
            let holder = o.table.holder_of(item.item).map(|(request, _, claimer)| Party { request, claimer });
            let contest = o.table.contest(item.item);
            let mut known: BTreeSet<Party> = holder.into_iter().collect();
            if let Some(c) = contest {
                known.insert(c.holder);
                known.extend(c.losers.keys().copied());
            }
            let mut acting = BTreeSet::new();
            for (i, p) in self.peers.iter().enumerate() {
                let claimer = Claimer::Client(i as u64);
                for (r, _) in &p.rounds {
                    if r.holds(item, now) {
                        acting.insert(Party { request: r.request, claimer });
                    }
                }
                if p.rec.acting(item, now) {
                    let request = p.rec.claim(item).unwrap().request;
                    if self.seen_by_owner.contains(&(i, item, request)) {
                        acting.insert(Party { request, claimer });
                    }
                }
            }
            self.checks += 1;
            for a in &acting {
                assert!(known.contains(a), "t={now} {item:?}: {a:?} acts on the item, but the owner knows only {known:?}");
            }
            if acting.len() > 1 {
                self.double_checks += 1;
                assert!(contest.is_some(), "t={now} {item:?}: {acting:?} all act on it, and it is not Reconciling");
            }
        }
    }

    fn step(&mut self) {
        self.now += 1;
        let now = self.now;
        while let Some(entry) = self.wire.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (to, from, msg) = entry.remove();
            self.deliver(to, from, msg);
        }
        while let Some(entry) = self.to_log.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (owner, n, report) = entry.remove();
            self.record(owner, n, report);
        }
        for i in 0..PEERS {
            self.peer_step(i);
        }
        self.owners_step();
        self.check();
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.step();
        }
    }

    /// Heal every fault and let everything settle: peers online, owners up, nothing lost.
    fn settle(&mut self) {
        self.starting = false;
        self.faults = false;
        self.drop_permille = 0;
        self.dup_permille = 0;
        let now = self.now;
        for id in OWNERS {
            self.owners.get_mut(&id).unwrap().up_at = now;
        }
        for i in 0..PEERS {
            if !self.peers[i].online {
                self.peers[i].online = true;
                let out = self.peers[i].rec.on_reconnect(Vec::new(), now);
                self.send_from(i, out);
            }
        }
        // Long enough for leases to end and every report to be recorded.
        self.run(self.lease_lo + self.lease_span + 2_000);
    }
}

#[test]
fn an_item_is_held_by_one_party_or_is_reconciling_never_silently_by_two() {
    let mut totals = crate::directory::claim::ConflictStats::default();
    let (mut checks, mut doubles, mut visible, mut opened) = (0, 0, 0, 0);
    let mut outcomes: BTreeMap<&'static str, u64> = BTreeMap::new();
    // Short offline leases, then long ones: the long ones found the bug of design log D136.
    for seed in (0..35).chain(1_000..1_030) {
        let long = seed >= 1_000;
        let mut sim = Sim::new(seed);
        if long {
            sim.lease_lo = 1_000;
            sim.lease_span = 1_000;
        }
        sim.run(if long { 20_000 } else { 8_000 });
        sim.settle();
        for (id, o) in &sim.owners {
            for item in 0..2 {
                assert!(o.table.contest(item).is_none(), "seed {seed}: owner {id} item {item} still Reconciling after everything settled");
            }
            assert!(o.table.contests.reports.is_empty(), "seed {seed}: owner {id} has reports the log never recorded");
        }
        let r0 = &sim.replicas[0];
        assert!(r0.reconciling.is_empty(), "seed {seed}: the log still shows {:?}", r0.reconciling);
        assert!(sim.replicas.iter().all(|r| r.hash() == r0.hash()), "seed {seed}: the log's replicas diverged");
        // Every contest an owner opened is closed in the log by one of the same or a later id.
        for (item, id) in &sim.opened {
            let closed = r0.reconciled.get(item).map(|c| (c.epoch, c.n));
            assert!(closed.is_some_and(|c| c >= *id), "seed {seed}: {item:?} contest {id:?} never closed in the log");
        }
        for o in sim.owners.values() {
            let s = &o.table.contests.stats;
            totals.spec_granted += s.spec_granted;
            totals.spec_past_overlap += s.spec_past_overlap;
            totals.spec_granted_changed += s.spec_granted_changed;
            totals.spec_stale += s.spec_stale;
            totals.spec_repeated += s.spec_repeated;
            totals.reconciling_ms += s.reconciling_ms;
            totals.contests_opened += s.contests_opened;
            totals.contest_losers += s.contest_losers;
            totals.withdrawn += s.withdrawn;
            totals.closed_withdrawn += s.closed_withdrawn;
            totals.closed_lease += s.closed_lease;
            totals.refused_contested += s.refused_contested;
            totals.ignored_withdrawals += s.ignored_withdrawals;
        }
        checks += sim.checks;
        doubles += sim.double_checks;
        visible += sim.visible.len();
        opened += sim.opened.len();
        for (k, v) in &sim.outcomes {
            *outcomes.entry(k).or_default() += v;
        }
    }
    eprintln!("checks {checks}, with two or more acting {doubles}; contests opened {opened}, seen open in the log {visible}; log outcomes {outcomes:?}; {totals:?}");
    // The run must have gone through every case, or it proves nothing.
    let t = &totals;
    assert!(
        t.spec_granted > 0
            && t.spec_past_overlap > 0
            && t.spec_stale > 0
            && t.contests_opened > 50
            && t.closed_withdrawn > 0
            && t.closed_lease > 0
            && t.refused_contested > 0
            && t.ignored_withdrawals > 0
            && t.contest_losers > t.contests_opened,
        "{t:?}"
    );
    assert!(doubles > 0, "no moment with two parties acting on one item: the contest path was never checked");
    assert!(outcomes.get("stale").copied().unwrap_or(0) > 0 && outcomes.get("duplicate").copied().unwrap_or(0) > 0, "{outcomes:?}");
    assert!(visible * 2 > opened, "most contests must show in the log: {visible} of {opened}");
}

/// The same rule over many more seeds than the suite runs, with short, long and very long offline
/// leases (design log D139's review). `RM_SOAK_SEEDS=2000 cargo test --release --lib reconcile_sim::soak
/// -- --ignored --nocapture`. The rule is checked after every simulated millisecond, inside `run`.
#[test]
#[ignore]
fn soak() {
    let n: u64 = std::env::var("RM_SOAK_SEEDS").ok().and_then(|v| v.parse().ok()).unwrap_or(500);
    let (mut checks, mut doubles, mut opened) = (0u64, 0u64, 0usize);
    for seed in 10_000..10_000 + n {
        let mut sim = Sim::new(seed);
        let (lo, span, ms) = match seed % 3 {
            0 => (250, 250, 8_000),
            1 => (1_000, 1_000, 20_000),
            _ => (4_000, 4_000, 30_000),
        };
        sim.lease_lo = lo;
        sim.lease_span = span;
        sim.run(ms);
        sim.settle();
        for (id, o) in &sim.owners {
            for item in 0..2 {
                assert!(o.table.contest(item).is_none(), "seed {seed}: owner {id} item {item} still Reconciling after everything settled");
            }
            assert!(o.table.contests.reports.is_empty(), "seed {seed}: owner {id} has reports the log never recorded");
        }
        let r0 = &sim.replicas[0];
        assert!(r0.reconciling.is_empty(), "seed {seed}: the log still shows {:?}", r0.reconciling);
        assert!(sim.replicas.iter().all(|r| r.hash() == r0.hash()), "seed {seed}: the log's replicas diverged");
        for (item, id) in &sim.opened {
            let closed = r0.reconciled.get(item).map(|c| (c.epoch, c.n));
            assert!(closed.is_some_and(|c| c >= *id), "seed {seed}: {item:?} contest {id:?} never closed in the log");
        }
        checks += sim.checks;
        doubles += sim.double_checks;
        opened += sim.opened.len();
    }
    eprintln!("soak: {n} seeds, {checks} checks, {doubles} with two or more acting, {opened} contests: no item ever held silently by two");
}

/// The measurements of design log D135: conflicts by type, and how long items stay `Reconciling`, for
/// offline leases of different lengths. `cargo test --release --lib reconcile_sim::measure -- --ignored --nocapture`
#[test]
#[ignore]
fn measure() {
    println!("| offline lease (ms) | claims answered | granted | past overlap | stale | contested (losers) | contests | closed by withdrawal | closed by lease | mean Reconciling (ms) | per contest, withdrawn / lease end (ms) |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|");
    for lease in [250u64, 500, 1_000, 2_000, 4_000] {
        let mut t = crate::directory::claim::ConflictStats::default();
        let (mut ms_w, mut ms_l) = (0u64, 0u64);
        for seed in 0..30 {
            let mut sim = Sim::new(1_000 + seed);
            sim.lease_lo = lease;
            sim.lease_span = lease;
            sim.run(20_000);
            sim.settle();
            for o in sim.owners.values() {
                let s = &o.table.contests.stats;
                t.spec_granted += s.spec_granted + s.spec_granted_changed;
                t.spec_past_overlap += s.spec_past_overlap;
                t.spec_stale += s.spec_stale;
                t.contest_losers += s.contest_losers;
                t.contests_opened += s.contests_opened;
                t.closed_withdrawn += s.closed_withdrawn;
                t.closed_lease += s.closed_lease;
                t.reconciling_ms += s.reconciling_ms;
                ms_w += s.reconciling_ms_withdrawn;
                ms_l += s.reconciling_ms - s.reconciling_ms_withdrawn;
            }
        }
        let answered = t.spec_granted + t.spec_past_overlap + t.spec_stale + t.contest_losers;
        let closed = (t.closed_withdrawn + t.closed_lease).max(1);
        println!(
            "| {lease}-{} | {answered} | {} | {} | {} | {} | {} | {} | {} | {:.0} | {:.0} / {:.0} |",
            lease * 2,
            t.spec_granted,
            t.spec_past_overlap,
            t.spec_stale,
            t.contest_losers,
            t.contests_opened,
            t.closed_withdrawn,
            t.closed_lease,
            t.reconciling_ms as f64 / closed as f64,
            ms_w as f64 / t.closed_withdrawn.max(1) as f64,
            ms_l as f64 / t.closed_lease.max(1) as f64,
        );
    }
}

