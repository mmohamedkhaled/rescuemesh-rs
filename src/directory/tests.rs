//! The directory and claims under a simulated network: virtual time in ms, random delay (which also
//! reorders messages), loss, duplication, silent servers, and clients that restart, stop or leave.
//! Every run is reproducible from its seed. The harness follows `raft::tests`.

use std::collections::{BTreeMap, BTreeSet};

use super::claim::{ClaimRound, ClaimTable, RoundConfig, RoundState};
use super::owner::Owner;
use super::*;
use crate::types::{RequestId, ResourceKind};
use crate::util::SplitMix64;

/// Seeds for each randomized test.
const SEEDS: u64 = 200;

fn user_row(id: ClientId, zone: ZoneId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: format!("10.0.0.9:{}", 8_000 + id), resources: Vec::new(), subscribed: vec![] }
}

fn resource_row(id: ClientId, zone: ZoneId, kinds: &[ResourceKind]) -> Row {
    let resources = kinds.iter().enumerate().map(|(i, k)| ResourceItem { item: i as u32 + 1, kind: *k, quantity: 1, available: true }).collect();
    let caps = kinds.iter().fold(Caps::NONE, |c, k| c.with(Caps::kind(*k)));
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps, addr: "10.0.0.8:9000".into(), resources, subscribed: vec![] }
}

fn keyed(row: &Row, incarnation: u64, version: u64) -> Update {
    Update::Publish(Row { incarnation, version, ..row.clone() })
}

// ---------------------------------------------------------------------------
// The directory on three copies
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Wire {
    Update(Update),
    /// "Send me your table", from the copy named.
    SnapshotReq(usize),
    Snapshot(DirSnapshot),
}

struct SimClient {
    owner: Owner,
    /// Sends changes and heartbeats. False before it starts and after it stops or leaves.
    running: bool,
}

struct DirSim {
    now: u64,
    rng: SplitMix64,
    cfg: DirConfig,
    copies: Vec<Directory>,
    silent: Option<(usize, u64)>,
    clients: Vec<SimClient>,
    /// Messages in flight: `(deliver at, sequence) -> (to copy, message)`.
    wire: BTreeMap<(u64, u64), (usize, Wire)>,
    seq: u64,
    drop_permille: u64,
    dup_permille: u64,
    max_delay: u64,
    /// The highest key each copy has held for each client. Rule 4: it never goes down.
    high: Vec<BTreeMap<ClientId, Key>>,
    /// `(client, incarnation, when)` for every client process that stopped or left.
    gone: Vec<(ClientId, u64, u64)>,
    /// How many times a stopped client was checked to be gone from all three copies.
    gone_checked: u64,
}

impl DirSim {
    fn new(seed: u64, clients: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let cfg = DirConfig::default();
        let copies = (0..3).map(|_| Directory::new(cfg.clone(), 0)).collect();
        let clients = (1..=clients)
            .map(|id| {
                let zone = rng.below(8) as ZoneId;
                let row = if rng.below(2) == 0 { user_row(id, zone) } else { resource_row(id, zone, &[ResourceKind::ALL[rng.below(10) as usize]]) };
                SimClient { owner: Owner::new(row, 1, cfg.heartbeat_ms), running: false }
            })
            .collect();
        DirSim {
            now: 0,
            rng,
            cfg,
            copies,
            silent: None,
            clients,
            wire: BTreeMap::new(),
            seq: 0,
            drop_permille: 100,
            dup_permille: 50,
            // Long enough that updates often overtake each other.
            max_delay: 200,
            high: vec![BTreeMap::new(); 3],
            gone: Vec::new(),
            gone_checked: 0,
        }
    }

    fn post(&mut self, to: usize, msg: Wire) {
        if self.rng.below(1_000) < self.drop_permille {
            return;
        }
        let copies = if self.rng.below(1_000) < self.dup_permille { 2 } else { 1 };
        for _ in 0..copies {
            let at = self.now + 1 + self.rng.below(self.max_delay);
            self.seq += 1;
            self.wire.insert((at, self.seq), (to, msg.clone()));
        }
    }

    fn is_silent(&self, copy: usize) -> bool {
        self.silent.is_some_and(|(c, _)| c == copy)
    }

    fn step(&mut self) {
        self.now += 1;
        let now = self.now;
        while let Some(entry) = self.wire.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (to, msg) = entry.remove();
            // A silent server reads and discards (design log D22).
            if self.is_silent(to) {
                continue;
            }
            match msg {
                Wire::Update(u) => {
                    self.copies[to].apply(&u, now);
                    self.check_keys(to, Some(u.id()));
                }
                Wire::SnapshotReq(from) => {
                    let snap = self.copies[to].snapshot(now);
                    self.post(from, Wire::Snapshot(snap));
                }
                Wire::Snapshot(snap) => {
                    self.copies[to].restore(&snap, now);
                    self.check_keys(to, None);
                }
            }
        }
        for i in 0..self.clients.len() {
            if self.clients[i].running {
                if let Some(u) = self.clients[i].owner.poll(now) {
                    for c in 0..3 {
                        self.post(c, Wire::Update(u.clone()));
                    }
                }
            }
        }
        if now % 50 == 0 {
            // The node's expiry timer. It keeps running while the node is silent.
            for c in 0..3 {
                self.copies[c].expire(now);
                self.check_keys(c, None);
            }
            self.check_gone();
        }
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.step();
        }
    }

    /// Rule 4 on every copy: the key held for a client never goes down.
    fn check_keys(&mut self, c: usize, only: Option<ClientId>) {
        let ids: Vec<ClientId> = match only {
            Some(id) => vec![id],
            None => (1..=self.clients.len() as u64).collect(),
        };
        for id in ids {
            let Some(key) = self.copies[c].key_of(id) else { continue };
            let high = self.high[c].entry(id).or_insert(key);
            assert!(key >= *high, "copy {c}: the key of client {id} went down from {high:?} to {key:?} at {} ms", self.now);
            *high = key;
        }
    }

    /// Rule 6: a client process that stopped is gone from every copy within expiry plus one heartbeat.
    fn check_gone(&mut self) {
        let bound = self.cfg.expiry_ms + self.cfg.heartbeat_ms;
        for (id, inc, when) in &self.gone {
            if self.now < when + bound {
                continue;
            }
            for (c, copy) in self.copies.iter().enumerate() {
                assert!(!copy.get(*id).is_some_and(|r| r.incarnation == *inc), "copy {c} still holds client {id} (incarnation {inc}) {} ms after it stopped", self.now - when);
            }
            self.gone_checked += 1;
        }
    }

    /// One millisecond of random activity: changes, restarts, stops, leaves, and a silent server.
    fn churn(&mut self) {
        let now = self.now;
        for i in 0..self.clients.len() {
            let r = self.rng.below(1_000_000);
            if !self.clients[i].running {
                // A client that has not started yet, or stopped, starts: a new incarnation, version 1.
                if r < 500 {
                    let row = self.clients[i].owner.row().clone();
                    self.clients[i] = SimClient { owner: Owner::new(row, now + 1, self.cfg.heartbeat_ms), running: true };
                }
                continue;
            }
            let (id, inc) = (self.clients[i].owner.id(), self.clients[i].owner.row().incarnation);
            let zone = self.rng.below(8) as ZoneId;
            let bit = self.rng.below(64) as u8;
            let owner = &mut self.clients[i].owner;
            match r {
                0..=299 => {
                    owner.move_to(zone);
                }
                300..=499 => {
                    if let Some(it) = owner.row().resources.first().map(|it| (it.item, it.available)) {
                        owner.set_available(it.0, !it.1);
                    }
                }
                500..=699 => {
                    owner.change(|row| row.caps = row.caps.with(Caps::bit(bit)));
                }
                // A crash followed at once by a new process.
                700..=719 => {
                    let row = owner.row().clone();
                    *owner = Owner::new(row, now + 1, self.cfg.heartbeat_ms);
                    self.gone.push((id, inc, now));
                }
                // A crash: the client stops without a word.
                720..=739 => {
                    self.clients[i].running = false;
                    self.gone.push((id, inc, now));
                }
                740..=754 => {
                    let leave = owner.leave();
                    self.clients[i].running = false;
                    self.gone.push((id, inc, now));
                    for c in 0..3 {
                        self.post(c, Wire::Update(leave.clone()));
                    }
                }
                _ => {}
            }
        }
        match self.silent {
            None if self.rng.below(4_000) == 0 => self.silent = Some((self.rng.below(3) as usize, now + 1_000 + self.rng.below(9_000))),
            Some((_, until)) if now >= until => self.wake(),
            _ => {}
        }
    }

    /// The silent copy returns and asks another for its table.
    fn wake(&mut self) {
        if let Some((c, _)) = self.silent.take() {
            let peer = (c + 1 + self.rng.below(2) as usize) % 3;
            self.post(peer, Wire::SnapshotReq(c));
        }
    }
}

#[test]
fn copies_never_go_back_lose_stopped_clients_and_match_after_a_heartbeat() {
    let (mut restores, mut expired, mut old, mut changed, mut gone_checked) = (0, 0, 0, 0, 0);
    for seed in 0..SEEDS {
        let mut sim = DirSim::new(seed, 16);
        while sim.now < 15_000 {
            sim.churn();
            sim.step();
        }
        // Clients stop changing; the network stops losing and duplicating; the silent server returns.
        sim.drop_permille = 0;
        sim.dup_permille = 0;
        sim.wake();
        let (hb, expiry, max_delay) = (sim.cfg.heartbeat_ms, sim.cfg.expiry_ms, sim.max_delay);
        sim.run(hb + max_delay + 1);
        // One heartbeat round later every copy holds every running client's current row.
        for c in sim.clients.iter().filter(|c| c.running) {
            for (i, copy) in sim.copies.iter().enumerate() {
                assert_eq!(copy.get(c.owner.id()), Some(c.owner.row()), "seed {seed}: copy {i}, client {}", c.owner.id());
            }
        }
        // Once the rows of stopped clients have expired everywhere, the three tables are identical.
        sim.run(expiry + hb);
        let hash = sim.copies[0].hash();
        for (i, copy) in sim.copies.iter().enumerate() {
            assert_eq!(copy.hash(), hash, "seed {seed}: copy {i}");
            assert_eq!(copy.len(), sim.clients.iter().filter(|c| c.running).count(), "seed {seed}: copy {i}");
        }
        for q in [Query::Online, Query::InZone(3), Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: None }] {
            let first = sim.copies[0].query(&q);
            assert!(sim.copies.iter().all(|c| c.query(&q) == first), "seed {seed}: {q:?}");
        }
        for copy in &sim.copies {
            restores += copy.stats.restores;
            expired += copy.stats.expired;
            old += copy.stats.old;
            changed += copy.stats.changed;
        }
        gone_checked += sim.gone_checked;
    }
    // The runs must have exercised what they claim to test.
    assert!(restores > 100 && expired > 1_000 && old > 1_000 && changed > 10_000 && gone_checked > 1_000, "{restores} {expired} {old} {changed} {gone_checked}");
}

/// The example from the design: R7 moves from zone 3 to zone 4 and S2 misses the update.
#[test]
fn the_worked_example_a_missed_update_is_repaired_by_the_next_heartbeat() {
    let cfg = DirConfig::default();
    let mut servers: Vec<Directory> = (0..3).map(|_| Directory::new(cfg.clone(), 0)).collect();
    let mut r7 = Owner::new(resource_row(7, 3, &[ResourceKind::Pump]), 1, cfg.heartbeat_ms);
    for _ in 0..4 {
        r7.change(|_| {});
    }
    let v5 = r7.poll(1_000).unwrap();
    servers.iter_mut().for_each(|s| assert_eq!(s.apply(&v5, 1_000), Applied::Added));
    assert_eq!(r7.move_to(4), 6);
    let v6 = r7.poll(1_500).unwrap();
    assert_eq!(servers[0].apply(&v6, 1_500), Applied::Changed);
    assert_eq!(servers[2].apply(&v6, 1_500), Applied::Changed);
    // S2 did not receive it: it still shows version 5, zone 3.
    assert_eq!(servers[1].get(7).map(|r| (r.version, r.zone)), Some((5, 3)));
    assert_ne!(servers[1].hash(), servers[0].hash());
    assert!(r7.poll(3_499).is_none(), "nothing to send until the heartbeat is due");
    let heartbeat = r7.poll(3_500).unwrap();
    assert_eq!(heartbeat, v6, "a heartbeat is the full current row");
    assert_eq!(servers[0].apply(&heartbeat, 3_500), Applied::Refreshed);
    assert_eq!(servers[1].apply(&heartbeat, 3_500), Applied::Changed);
    assert_eq!(servers[2].apply(&heartbeat, 3_500), Applied::Refreshed);
    assert!(servers.iter().all(|s| s.hash() == servers[0].hash() && s.get(7).map(|r| r.zone) == Some(4)), "all three tables match again");
}

#[test]
fn a_restarted_client_replaces_its_old_row() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let row = user_row(5, 2);
    assert_eq!(d.apply(&keyed(&row, 1_000, 7), 10), Applied::Added);
    // The new process starts at version 1, but its incarnation (start time) is higher.
    assert_eq!(d.apply(&keyed(&row, 9_000, 1), 20), Applied::Changed);
    assert_eq!(d.get(5).map(|r| r.key()), Some((9_000, 1)));
    // A message from the old process that was still on its way changes nothing.
    assert_eq!(d.apply(&keyed(&row, 1_000, 8), 30), Applied::OtherIncarnation);
    assert_eq!(d.get(5).map(|r| r.key()), Some((9_000, 1)));
}

#[test]
fn a_duplicate_registration_is_counted_and_the_higher_incarnation_kept() {
    let cfg = DirConfig::default();
    let mut d = Directory::new(cfg.clone(), 0);
    let (mut first, mut second) = (Owner::new(user_row(5, 2), 1_000, cfg.heartbeat_ms), Owner::new(user_row(5, 6), 2_000, cfg.heartbeat_ms));
    for t in (0..10_000).step_by(1_000) {
        for o in [&mut first, &mut second] {
            if let Some(u) = o.poll(t) {
                d.apply(&u, t);
            }
        }
    }
    assert_eq!(d.get(5).map(|r| (r.incarnation, r.zone)), Some((2_000, 6)));
    assert_eq!(d.stats.duplicates, 4, "one per heartbeat of the lower incarnation after the higher one arrived");
    let notices = d.take_notices();
    assert_eq!(notices.len(), 4);
    assert!(notices.iter().all(|n| *n == Notice::DuplicateRegistration { id: 5, kept: 2_000, other: 1_000 }));
}

#[test]
fn an_update_older_than_a_leave_does_not_bring_the_row_back() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let row = user_row(5, 2);
    d.apply(&keyed(&row, 1, 3), 10);
    assert_eq!(d.apply(&Update::Leave { id: 5, incarnation: 1, version: 4 }, 20), Applied::Left);
    assert!(d.get(5).is_none());
    // A delayed heartbeat of version 3, and an even older update, arrive after the leave.
    assert_eq!(d.apply(&keyed(&row, 1, 3), 30), Applied::Old);
    assert_eq!(d.apply(&keyed(&row, 1, 2), 40), Applied::Old);
    assert!(d.get(5).is_none());
    // The same holds on a copy where the leave overtook the update.
    let mut other = Directory::new(DirConfig::default(), 0);
    other.apply(&Update::Leave { id: 5, incarnation: 1, version: 4 }, 20);
    assert_eq!(other.apply(&keyed(&row, 1, 3), 30), Applied::Old);
    // The client coming back as a new process is a new row.
    assert_eq!(d.apply(&keyed(&row, 2, 1), 50), Applied::Added);
}

#[test]
fn a_zone_move_shows_in_queries_and_to_subscribers() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let (zone3, zone4) = (d.subscribe(Filter { zone: Some(3), caps: Caps::NONE, listening: None }), d.subscribe(Filter { zone: Some(4), caps: Caps::NONE, listening: None }));
    let pumps = d.subscribe(Filter { zone: None, caps: Caps::kind(ResourceKind::Pump), listening: None });
    let row = resource_row(7, 3, &[ResourceKind::Pump]);
    d.apply(&keyed(&row, 1, 5), 10);
    d.apply(&keyed(&Row { zone: 4, ..row.clone() }, 1, 6), 20);
    assert!(d.query(&Query::InZone(3)).is_empty());
    assert_eq!(d.query(&Query::InZone(4)).len(), 1);
    assert_eq!(d.query(&Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: Some(4) }).len(), 1);
    assert!(d.query(&Query::WithCaps { caps: Caps::kind(ResourceKind::Medic), zone: None }).is_empty());
    let (seen3, _) = d.take(zone3);
    assert!(matches!(seen3.as_slice(), [Change::Added(_), Change::Changed { old, new }] if old.zone == 3 && new.zone == 4), "zone 3 sees the row arrive and leave: {seen3:?}");
    let (seen4, _) = d.take(zone4);
    assert!(matches!(seen4.as_slice(), [Change::Changed { .. }]), "zone 4 sees only the move: {seen4:?}");
    assert_eq!(d.take(pumps).0.len(), 2);
    assert!(d.take(zone3).0.is_empty(), "each change is delivered once");
}

/// Subscribers are indexed by the zone their filter names, or the zone they listen to (design log
/// D145): a change reaches every subscriber that matches the row before or after it, through moves and
/// changes of the subscribed zones, and an ended subscription gets nothing.
#[test]
fn a_change_reaches_exactly_the_subscribers_it_matches() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let zone3 = d.subscribe(Filter { zone: Some(3), ..Filter::default() });
    let zone4 = d.subscribe(Filter { zone: Some(4), ..Filter::default() });
    let listen5 = d.subscribe(Filter { listening: Some(5), ..Filter::default() });
    let listen5_in_4 = d.subscribe(Filter { zone: Some(4), listening: Some(5), ..Filter::default() });
    let everyone = d.subscribe(Filter::default());
    let gone = d.subscribe(Filter { zone: Some(3), ..Filter::default() });
    d.unsubscribe(gone);
    let mut row = user_row(7, 3);
    row.subscribed = vec![5];
    d.apply(&keyed(&row, 1, 1), 10);
    // Moves to zone 4 and stops listening to 5, in one change.
    d.apply(&keyed(&Row { zone: 4, subscribed: vec![9], ..row.clone() }, 1, 2), 20);
    let mut ready = d.take_ready();
    ready.sort_unstable();
    assert_eq!(ready, vec![zone3, zone4, listen5, everyone]);
    let counts: Vec<usize> = [zone3, zone4, listen5, listen5_in_4, everyone, gone].iter().map(|s| d.take(*s).0.len()).collect();
    // zone 3: the join and the move out; zone 4: the move in; listening to 5: the join and the change
    // that ends it; zone 4 and listening to 5: neither version matches; everyone: both.
    assert_eq!(counts, vec![2, 1, 2, 0, 2, 0]);
}

#[test]
fn a_copy_that_missed_everything_restores_from_a_peer() {
    let cfg = DirConfig::default();
    let (mut a, mut b) = (Directory::new(cfg.clone(), 0), Directory::new(cfg.clone(), 0));
    for id in 1..=10 {
        a.apply(&keyed(&user_row(id, id as ZoneId % 4), 1, id), 1_000);
    }
    a.apply(&Update::Leave { id: 11, incarnation: 1, version: 2 }, 1_000);
    // Client 1 was last heard 5 s ago, the others just now.
    for id in 2..=10 {
        a.apply(&keyed(&user_row(id, id as ZoneId % 4), 1, id), 6_000);
    }
    assert_eq!(b.restore(&a.snapshot(6_000), 6_000), 10);
    assert_eq!(b.hash(), a.hash());
    assert!(!b.is_settled(6_000 + cfg.heartbeat_ms - 1), "it waits one heartbeat period");
    assert!(b.is_settled(6_000 + cfg.heartbeat_ms));
    // The time since a client was last heard comes along, so client 1 expires on schedule here too.
    b.expire(6_999);
    assert!(b.get(1).is_some());
    b.expire(7_000);
    assert!(b.get(1).is_none());
    // The leave came along as well.
    assert_eq!(b.apply(&keyed(&user_row(11, 0), 1, 1), 7_000), Applied::Old);
    // A row that only the returning copy holds, newer than the peer's, is kept.
    let mut c = Directory::new(cfg.clone(), 0);
    c.apply(&keyed(&user_row(2, 2), 1, 99), 6_000);
    c.restore(&a.snapshot(6_000), 6_000);
    assert_eq!(c.get(2).map(|r| r.version), Some(99));
    // A copy whose server was silent is behind from the moment it returns, before any table arrives.
    let mut d = Directory::new(cfg.clone(), 0);
    assert!(d.is_settled(30_000));
    d.mark_behind(30_000);
    assert!(!d.is_settled(30_000 + cfg.heartbeat_ms - 1));
    assert!(d.is_settled(30_000 + cfg.heartbeat_ms));
}

#[test]
fn rows_expire_after_three_missed_heartbeats_and_return_with_the_same_version() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let row = user_row(5, 2);
    d.apply(&keyed(&row, 1, 3), 1_000);
    d.apply(&keyed(&row, 1, 3), 3_000);
    assert_eq!(d.expire(8_999), 0);
    assert_eq!(d.expire(9_000), 1);
    assert!(d.get(5).is_none());
    // The client was only cut off; it still sends version 3, and that brings it back.
    assert_eq!(d.apply(&keyed(&row, 1, 3), 9_500), Applied::Added);
    assert_eq!(d.apply(&keyed(&row, 1, 2), 9_600), Applied::Old);
}

#[test]
fn rows_from_clients_are_checked_before_they_are_stored() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let good = resource_row(5, 2, &[ResourceKind::Pump, ResourceKind::Medic]);
    let broken: [fn(&mut Row); 6] = [
        |r| r.zone = crate::planner::ZONES,
        |r| r.addr = "x".repeat(MAX_ADDR + 1),
        |r| r.resources = vec![r.resources[0].clone(); MAX_ITEMS + 1],
        |r| r.resources[0].quantity = 0,
        |r| r.resources[1].item = r.resources[0].item,
        |r| r.version = 0,
    ];
    for change in broken {
        let mut row = good.clone();
        change(&mut row);
        assert!(matches!(d.apply(&Update::Publish(row), 10), Applied::Invalid(_)));
    }
    assert_eq!(d.stats.invalid, 6);
    assert!(d.is_empty());
    assert_eq!(d.apply(&Update::Publish(good), 10), Applied::Added);
}

#[test]
fn a_subscriber_that_does_not_read_loses_the_oldest_changes_and_is_told() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let sub = d.subscribe(Filter::default());
    let row = user_row(5, 2);
    for v in 1..=(SUB_QUEUE as u64 + 7) {
        d.apply(&keyed(&row, 1, v), v);
    }
    let (changes, missed) = d.take(sub);
    assert_eq!((changes.len(), missed), (SUB_QUEUE, 7));
    assert!(matches!(changes.last(), Some(Change::Changed { new, .. }) if new.version == SUB_QUEUE as u64 + 7));
    d.unsubscribe(sub);
    d.apply(&keyed(&row, 1, 999_999), 10);
    assert_eq!(d.take(sub), (Vec::new(), 0));
}

#[test]
fn the_hash_covers_only_the_live_rows() {
    let (mut a, mut b) = (Directory::new(DirConfig::default(), 0), Directory::new(DirConfig::default(), 0));
    a.apply(&keyed(&user_row(5, 2), 1, 3), 10);
    b.apply(&keyed(&user_row(5, 2), 1, 3), 10);
    b.apply(&Update::Leave { id: 6, incarnation: 1, version: 2 }, 10);
    assert_eq!(a.hash(), b.hash(), "a remembered leave is not a row");
    b.apply(&keyed(&user_row(5, 2), 1, 4), 20);
    assert_ne!(a.hash(), b.hash());
}

#[test]
fn free_resources_list_only_available_items_with_the_row_version() {
    let mut d = Directory::new(DirConfig::default(), 0);
    let mut row = resource_row(7, 3, &[ResourceKind::Pump, ResourceKind::Medic]);
    row.resources[1].available = false;
    d.apply(&keyed(&row, 1, 4), 10);
    d.apply(&keyed(&user_row(8, 3), 1, 1), 10);
    let free = d.free_resources();
    assert_eq!(free, vec![FreeResource { item: ResourceRef { owner: 7, item: 1 }, kind: ResourceKind::Pump, zone: 3, quantity: 1, version: 4 }]);
}

// ---------------------------------------------------------------------------
// Claims
// ---------------------------------------------------------------------------

const R1: RequestId = RequestId { client: 1, seq: 1 };
const R2: RequestId = RequestId { client: 2, seq: 1 };

fn pump_owner() -> (Owner, ClaimTable) {
    (Owner::new(resource_row(7, 3, &[ResourceKind::Pump, ResourceKind::Medic]), 1, 2_000), ClaimTable::new(1_000, 60_000))
}

fn claim(request: RequestId, attempt: u32, plan: u32, item: u32) -> ClaimMsg {
    ClaimMsg::Claim { item: ResourceRef { owner: 7, item }, request, attempt, plan, claimer: Claimer::Server(1) }
}

fn release(request: RequestId, attempt: u32, plan: u32, item: u32) -> ClaimMsg {
    ClaimMsg::Release { item: ResourceRef { owner: 7, item }, request, attempt, plan, claimer: Claimer::Server(1) }
}

#[test]
fn a_free_item_is_granted_and_a_second_request_refused() {
    let (mut owner, mut table) = pump_owner();
    let v = owner.row().version;
    let granted = table.handle(&mut owner, &claim(R1, 1, 1, 1), 100);
    assert!(matches!(granted, Some(ClaimMsg::Granted { lease_ms: 1_000, version, .. }) if version == v + 1));
    assert!(!owner.row().resources[0].available, "the row shows the item as taken");
    assert!(owner.row().resources[1].available);
    let refused = table.handle(&mut owner, &claim(R2, 1, 1, 1), 350);
    assert!(matches!(refused, Some(ClaimMsg::Refused { reason: RefuseReason::Held, held_for_ms: 250, .. })), "{refused:?}");
    assert!(matches!(table.handle(&mut owner, &claim(R2, 1, 1, 9), 350), Some(ClaimMsg::Refused { reason: RefuseReason::NoSuchItem, .. })));
    assert_eq!(table.holder(1), Some((R1, 1)));
}

#[test]
fn a_repeated_claim_gets_the_same_grant_with_what_is_left_of_it() {
    let (mut owner, mut table) = pump_owner();
    let first = table.handle(&mut owner, &claim(R1, 1, 1, 1), 100).unwrap();
    let version = owner.row().version;
    let again = table.handle(&mut owner, &claim(R1, 1, 1, 1), 400).unwrap();
    let ClaimMsg::Granted { version: v1, .. } = first else { panic!("{first:?}") };
    assert!(matches!(again, ClaimMsg::Granted { lease_ms: 700, version, .. } if version == v1), "{again:?}");
    assert_eq!(owner.row().version, version, "a repeat changes nothing");
    assert_eq!(table.stats.repeated, 1);
}

/// Design log D89: the client may already have taken the older attempt's plan, so its lease stands. The
/// newer attempt is refused (and plans without the item); the older one can claim nothing more.
#[test]
fn a_higher_attempt_does_not_take_over_and_a_lower_one_is_refused() {
    let (mut owner, mut table) = pump_owner();
    table.handle(&mut owner, &claim(R1, 1, 1, 1), 100);
    let newer = table.handle(&mut owner, &claim(R1, 2, 1, 1), 200);
    assert!(matches!(newer, Some(ClaimMsg::Refused { reason: RefuseReason::Held, held_for_ms: 100, .. })), "{newer:?}");
    assert_eq!(table.holder(1), Some((R1, 1)), "the older attempt keeps its lease");
    assert_eq!((table.stats.refused_same_request, table.stats.refused_held), (1, 0));
    // The newer attempt can claim a free item; from then on the older one can claim nothing more.
    assert!(matches!(table.handle(&mut owner, &claim(R1, 2, 1, 2), 250), Some(ClaimMsg::Granted { .. })));
    assert!(matches!(table.handle(&mut owner, &claim(R1, 1, 1, 2), 300), Some(ClaimMsg::Refused { reason: RefuseReason::Superseded, .. })));
    // Neither attempt's release touches the other's item, and the older lease runs to its end.
    table.handle(&mut owner, &release(R1, 2, 1, 1), 300);
    assert_eq!(table.holder(1), Some((R1, 1)));
    assert_eq!(table.expire(&mut owner, 1_099), 0);
    assert_eq!(table.expire(&mut owner, 1_100), 1);
    assert_eq!(table.holder(1), None);
}

/// Design log D93: without the log, two servers can plan the same attempt (a late bid after a plan was
/// sent). Their claims must not share a grant: the second is refused, and only the holder's release
/// ends the hold.
#[test]
fn two_servers_on_one_attempt_do_not_share_a_grant() {
    let (mut owner, mut table) = pump_owner();
    let by = |node, plan| ClaimMsg::Claim { item: ResourceRef { owner: 7, item: 1 }, request: R1, attempt: 1, plan, claimer: Claimer::Server(node) };
    assert!(matches!(table.handle(&mut owner, &by(2, 1), 100), Some(ClaimMsg::Granted { .. })));
    let second = table.handle(&mut owner, &by(3, 1), 110);
    assert!(matches!(second, Some(ClaimMsg::Refused { reason: RefuseReason::Held, held_for_ms: 10, .. })), "{second:?}");
    // Server 3's release (it lost) does not end server 2's hold; server 2's own retry is the same grant.
    let release = |node, plan| ClaimMsg::Release { item: ResourceRef { owner: 7, item: 1 }, request: R1, attempt: 1, plan, claimer: Claimer::Server(node) };
    table.handle(&mut owner, &release(3, 1), 120);
    assert_eq!(table.holder(1), Some((R1, 1)));
    assert!(matches!(table.handle(&mut owner, &by(2, 1), 130), Some(ClaimMsg::Granted { lease_ms: 970, .. })));
    table.handle(&mut owner, &release(2, 1), 140);
    assert_eq!(table.holder(1), None);
    assert_eq!((table.stats.refused_same_request, table.stats.ignored_releases), (1, 1));
}

#[test]
fn only_the_holder_releases_and_an_older_plan_cannot_undo_a_newer_one() {
    let (mut owner, mut table) = pump_owner();
    table.handle(&mut owner, &claim(R1, 1, 1, 1), 100);
    table.handle(&mut owner, &release(R2, 1, 1, 1), 110);
    assert_eq!(table.holder(1), Some((R1, 1)), "another request cannot release it");
    // Plan 1 failed elsewhere and released; plan 2 claimed the item again before that release arrived.
    table.handle(&mut owner, &claim(R1, 1, 2, 1), 120);
    table.handle(&mut owner, &release(R1, 1, 1, 1), 130);
    assert_eq!(table.holder(1), Some((R1, 1)), "plan 1's release must not end plan 2's claim");
    table.handle(&mut owner, &release(R1, 1, 2, 1), 140);
    assert_eq!(table.holder(1), None);
    assert!(owner.row().resources[0].available);
    assert_eq!((table.stats.released, table.stats.ignored_releases), (1, 2));
}

#[test]
fn a_lease_ends_on_the_owners_clock() {
    let (mut owner, mut table) = pump_owner();
    table.handle(&mut owner, &claim(R1, 1, 1, 1), 100);
    assert_eq!(table.next_expiry_ms(), Some(1_100));
    assert_eq!(table.expire(&mut owner, 1_099), 0);
    // No timer has to run first: a claim after the end finds the item free.
    assert!(matches!(table.handle(&mut owner, &claim(R2, 1, 1, 1), 1_100), Some(ClaimMsg::Granted { .. })));
    assert_eq!(table.holder(1), Some((R2, 1)));
    assert_eq!(table.stats.expired, 1);
}

#[test]
fn a_round_holds_everything_or_releases_what_it_got() {
    let items = [ResourceRef { owner: 7, item: 1 }, ResourceRef { owner: 7, item: 2 }, ResourceRef { owner: 8, item: 1 }];
    let (mut round, sends) = ClaimRound::start(R1, 1, 1, Claimer::Server(1), &items, RoundConfig::default(), 100);
    assert_eq!(sends.len(), 3);
    let granted = |it: ResourceRef| ClaimMsg::Granted { item: it, request: R1, attempt: 1, plan: 1, lease_ms: 1_000, version: 5 };
    assert!(round.on_answer(&granted(items[0])).is_empty());
    assert_eq!(round.state(), RoundState::Claiming);
    let refused = ClaimMsg::Refused { item: items[1], request: R1, attempt: 1, plan: 1, reason: RefuseReason::Held, version: 9, held_for_ms: 40 };
    let releases = round.on_answer(&refused);
    assert_eq!(round.state(), RoundState::Failed);
    // The granted item and the one still unanswered are released; the refused one is not held.
    assert_eq!(releases.iter().map(|m| m.item()).collect::<Vec<_>>(), vec![items[0], items[2]]);
    assert!(!round.holds(items[0], 150));
    assert_eq!(round.refusals().len(), 1);
    // A grant that arrives late is released at once.
    assert_eq!(round.on_answer(&granted(items[2])), vec![ClaimMsg::Release { item: items[2], request: R1, attempt: 1, plan: 1, claimer: Claimer::Server(1) }]);
    // An answer for another plan is not this round's.
    let (mut other, _) = ClaimRound::start(R1, 1, 2, Claimer::Server(1), &items[..1], RoundConfig::default(), 200);
    other.on_answer(&granted(items[0]));
    assert_eq!(other.state(), RoundState::Claiming);
    other.on_answer(&ClaimMsg::Granted { item: items[0], request: R1, attempt: 1, plan: 2, lease_ms: 1_000, version: 5 });
    assert_eq!(other.state(), RoundState::Held);
    // Its lease counts from its first send: 200 + 1000.
    assert_eq!(other.held_until(), Some(1_200));
}

#[test]
fn a_round_that_hears_nothing_gives_up_and_releases_everything() {
    let items = [ResourceRef { owner: 7, item: 1 }, ResourceRef { owner: 8, item: 1 }];
    let cfg = RoundConfig { retry_ms: 100, tries: 3 };
    let (mut round, _) = ClaimRound::start(R1, 1, 1, Claimer::Client(4), &items, cfg, 0);
    round.on_answer(&ClaimMsg::Granted { item: items[0], request: R1, attempt: 1, plan: 1, lease_ms: 1_000, version: 5 });
    assert!(round.tick(99).is_empty());
    assert_eq!(round.tick(100).len(), 1, "the unanswered claim is sent again");
    assert_eq!(round.tick(200).len(), 1);
    let releases = round.tick(300);
    assert_eq!(round.state(), RoundState::Failed);
    assert_eq!(releases.len(), 2, "both may be held: release both");
}

// ----- claims under a simulated network -----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Owner(ClientId),
    Claimer(usize),
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    Idle { until: u64 },
    Claiming,
    Using { until: u64 },
    Backoff { until: u64 },
}

/// A worker that is given one request after another: a new attempt each time, then up to three plans.
struct SimClaimer {
    request: RequestId,
    attempt: u32,
    plan: u32,
    /// Its rounds, each with the last time it was still claiming or held. A round that is over is
    /// kept for a while, so that a grant arriving late is released.
    rounds: Vec<(ClaimRound, u64)>,
    phase: Phase,
}

struct ClaimSim {
    now: u64,
    rng: SplitMix64,
    owners: BTreeMap<ClientId, (Owner, ClaimTable)>,
    owner_origin: BTreeMap<ClientId, u64>,
    items: Vec<ResourceRef>,
    claimers: Vec<SimClaimer>,
    /// The current attempt of each request, as the shared log would have it.
    attempt: BTreeMap<RequestId, u32>,
    wire: BTreeMap<(u64, u64), (End, End, ClaimMsg)>,
    seq: u64,
    drop_permille: u64,
    dup_permille: u64,
    max_delay: u64,
    starting: bool,
    held_rounds: u64,
    failed_rounds: u64,
}

const LEASE_MS: u64 = 400;

impl ClaimSim {
    fn new(seed: u64) -> Self {
        let mut owners = BTreeMap::new();
        let mut items = Vec::new();
        for id in 7..=9 {
            let row = resource_row(id, 3, &[ResourceKind::Pump, ResourceKind::Medic, ResourceKind::Vehicle]);
            items.extend(row.resources.iter().map(|it| ResourceRef { owner: id, item: it.item }));
            owners.insert(id, (Owner::new(row, 1, 2_000), ClaimTable::new(LEASE_MS, 60_000)));
        }
        // Six workers on four requests, so attempts of one request compete too.
        let claimers = (0..6)
            .map(|i| SimClaimer { request: RequestId { client: 1 + i % 4, seq: 1 }, attempt: 0, plan: 0, rounds: Vec::new(), phase: Phase::Idle { until: i * 37 } })
            .collect();
        ClaimSim {
            now: 0,
            rng: SplitMix64::new(seed),
            owners,
            owner_origin: (7..=9).map(|id| (id, 0)).collect(),
            items,
            claimers,
            attempt: BTreeMap::new(),
            wire: BTreeMap::new(),
            seq: 0,
            drop_permille: 100,
            dup_permille: 50,
            max_delay: 20,
            starting: true,
            held_rounds: 0,
            failed_rounds: 0,
        }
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
        for m in msgs {
            self.post(End::Owner(m.item().owner), End::Claimer(i), m);
        }
    }

    fn random_items(&mut self) -> Vec<ResourceRef> {
        let n = 1 + self.rng.below(3) as usize;
        let mut chosen: Vec<ResourceRef> = Vec::new();
        while chosen.len() < n {
            let it = self.items[self.rng.below(self.items.len() as u64) as usize];
            if !chosen.contains(&it) {
                chosen.push(it);
            }
        }
        chosen
    }

    /// The claimer's next plan of its current attempt.
    fn start_round(&mut self, i: usize) {
        let items = self.random_items();
        let c = &mut self.claimers[i];
        c.plan += 1;
        let cfg = RoundConfig { retry_ms: 50, tries: 4 };
        let (round, sends) = ClaimRound::start(c.request, c.attempt, c.plan, Claimer::Client(i as u64), &items, cfg, self.now);
        c.rounds.push((round, self.now));
        c.phase = Phase::Claiming;
        self.send_from(i, sends);
    }

    fn drive(&mut self, i: usize) {
        let now = self.now;
        let sends = self.claimers[i].rounds.last_mut().map(|(r, _)| r.tick(now)).unwrap_or_default();
        self.send_from(i, sends);
        let pause = self.rng.below(500);
        let state = self.claimers[i].rounds.last().map(|(r, _)| r.state());
        let phase = self.claimers[i].phase;
        match phase {
            Phase::Idle { until } if self.starting && now >= until => {
                // A new assignment: the log gives this request its next attempt.
                let request = self.claimers[i].request;
                let attempt = self.attempt.entry(request).or_insert(0);
                *attempt += 1;
                self.claimers[i].attempt = *attempt;
                self.claimers[i].plan = 0;
                self.start_round(i);
            }
            Phase::Claiming => match state {
                Some(RoundState::Held) => {
                    self.held_rounds += 1;
                    self.claimers[i].phase = Phase::Using { until: now + self.rng.below(LEASE_MS * 3 / 2) };
                }
                Some(RoundState::Failed) => {
                    self.failed_rounds += 1;
                    self.claimers[i].phase = if self.claimers[i].plan < 3 { Phase::Backoff { until: now + 10 + self.rng.below(50) } } else { Phase::Idle { until: now + pause } };
                }
                _ => {}
            },
            Phase::Using { until } if now >= until => {
                // Either the plan is done or the log did not accept it (release), or the lease is left to run out.
                let (attempt, plan) = (self.claimers[i].attempt, self.claimers[i].plan);
                if self.rng.below(2) == 0 {
                    if let Some((r, _)) = self.claimers[i].rounds.iter_mut().find(|(r, _)| (r.attempt, r.plan) == (attempt, plan)) {
                        let releases = r.release_all();
                        self.send_from(i, releases);
                    }
                }
                self.claimers[i].phase = Phase::Idle { until: now + pause };
            }
            Phase::Backoff { until } if now >= until => self.start_round(i),
            _ => {}
        }
        // A round is forgotten 200 ms after it is over, or once its leases have run out.
        for (r, open_ms) in self.claimers[i].rounds.iter_mut() {
            if r.state() == RoundState::Claiming || r.held_until().is_some_and(|u| u > now) {
                *open_ms = now;
            }
        }
        self.claimers[i].rounds.retain(|(_, open_ms)| now - *open_ms < 200);
    }

    fn deliver(&mut self, to: End, from: End, msg: ClaimMsg) {
        let now = self.now;
        match to {
            End::Owner(id) => {
                let item = msg.item().item;
                let origin = self.owner_origin[&id];
                let (owner, table) = self.owners.get_mut(&id).unwrap();
                let (before, until) = (table.holder(item), table.lease_until(item).map(|u| u + origin));
                let reply = table.handle(owner, &msg, now - origin);
                let after = table.holder(item);
                check_holder_change(before, until, after, &msg, now);
                if let Some(r) = reply {
                    self.post(from, to, r);
                }
            }
            End::Claimer(i) => {
                let mut releases = Vec::new();
                for (round, _) in self.claimers[i].rounds.iter_mut() {
                    if let ClaimMsg::Granted { item, request, attempt, plan, version, .. } = &msg {
                        if (round.request, round.attempt, round.plan) == (*request, *attempt, *plan) && round.holds(*item, now) {
                            let had = round.granted().into_iter().find(|(it, _)| it == item).map(|(_, v)| v);
                            assert_eq!(had, Some(*version), "a repeated claim must get the same grant");
                        }
                    }
                    releases.extend(round.on_answer(&msg));
                }
                self.send_from(i, releases);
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
        for i in 0..self.claimers.len() {
            self.drive(i);
        }
        if now % 25 == 0 {
            for (id, (owner, table)) in &mut self.owners {
                table.expire(owner, now - self.owner_origin[id]);
            }
        }
        self.check_beliefs();
        self.check_rounds();
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.step();
        }
    }

    /// No two claims count on one item at the same time: not two requests, and not two attempts of one
    /// request either (design log D89: the client may take an older attempt's plan, so a superseded
    /// attempt's grant must stay its own until it ends).
    fn check_beliefs(&self) {
        for item in &self.items {
            let holders: BTreeSet<(RequestId, u32, usize)> = self
                .claimers
                .iter()
                .enumerate()
                .flat_map(|(i, c)| c.rounds.iter().filter(|(r, _)| r.holds(*item, self.now)).map(move |(r, _)| (r.request, r.attempt, i)))
                .collect();
            assert!(holders.len() <= 1, "{item:?} is counted on by {holders:?} at {} ms", self.now);
        }
    }

    /// A round holds all of its items or none.
    fn check_rounds(&self) {
        for c in &self.claimers {
            for (r, _) in &c.rounds {
                let granted = r.granted().len();
                match r.state() {
                    RoundState::Held => assert_eq!(granted, r.items().count(), "a held round has every item"),
                    RoundState::Failed | RoundState::Released => assert_eq!(granted, 0, "a round that is over counts on nothing"),
                    RoundState::Claiming => {}
                }
            }
        }
    }
}

fn durable_owner_churn(seed: u64, forget_saved_grants: bool) {
    let mut sim = ClaimSim::new(seed);
    let mut restarts = 0;
    for step in 0..5_000 {
        sim.step();
        if step % 101 == 37 {
            let id = 7 + sim.rng.below(3);
            let (owner, table) = &sim.owners[&id];
            // Round-trip exactly the checkpoint payload, preserving delayed and
            // duplicated messages already in flight to the previous process.
            let saved = super::durable::SavedOwner::new(owner.row().clone(), &table);
            let bytes = bincode::serialize(&saved).unwrap();
            let saved: super::durable::SavedOwner = bincode::deserialize(&bytes).unwrap();
            let incarnation = saved.row.incarnation + 1;
            let (saved_row, saved_table) = saved.table();
            let mut owner = Owner::new(saved_row, incarnation, 2_000);
            let mut table = if forget_saved_grants { ClaimTable::new(LEASE_MS, 60_000) } else { saved_table };
            // Every restarted owner really uses a new monotonic clock at zero.
            table.recover(&mut owner, 0);
            sim.owner_origin.insert(id, sim.now);
            sim.owners.insert(id, (owner, table));
            sim.check_beliefs();
            restarts += 1;
        }
    }
    assert!(restarts >= 40);
}

#[test]
fn durable_owner_restarts_preserve_exclusivity_under_loss_duplication_and_clock_resets() {
    for seed in 0..200 {
        durable_owner_churn(seed, false);
    }
}

#[test]
fn forgetting_persisted_grants_is_caught_by_the_churn_model() {
    let caught = (0..10).any(|seed| std::panic::catch_unwind(|| durable_owner_churn(seed, true)).is_err());
    assert!(caught, "negative control must expose overlapping live consumers when saved grants are discarded");
}

/// What may happen to the holder of an item in one message: a free item is taken; a holder releases,
/// or its lease has run out. Nothing takes an item over while its lease is in force (design log D89).
fn check_holder_change(before: Option<(RequestId, u32)>, until: Option<u64>, after: Option<(RequestId, u32)>, msg: &ClaimMsg, now: u64) {
    let lapsed = until.is_some_and(|u| u <= now);
    match (before, after) {
        (Some((r1, a1)), Some((r2, a2))) if (r1, a1) != (r2, a2) => {
            assert!(lapsed, "the item went from ({r1}, {a1}) to ({r2}, {a2}) while the lease was in force");
        }
        (Some((r1, a1)), None) if !lapsed => match msg {
            ClaimMsg::Release { request, attempt, .. } => assert_eq!((*request, *attempt), (r1, a1), "a release that did not name the holder ended its lease"),
            _ => panic!("{msg:?} ended a lease that was in force"),
        },
        _ => {}
    }
}

#[test]
fn claims_never_give_one_item_to_two_requests_and_rounds_end_with_all_or_none() {
    let (mut held, mut failed) = (0, 0);
    let mut totals = super::claim::ClaimStats::default();
    for seed in 0..SEEDS {
        let mut sim = ClaimSim::new(seed);
        sim.run(10_000);
        // Every lease runs out and everything in flight arrives.
        sim.starting = false;
        sim.run(LEASE_MS * 2);
        sim.drop_permille = 0;
        sim.dup_permille = 0;
        // A final batch on a network that loses nothing (it still reorders): each claimer takes a new
        // assignment; held rounds release when they are done.
        sim.starting = true;
        for c in sim.claimers.iter_mut() {
            c.phase = Phase::Idle { until: 0 };
        }
        sim.step();
        sim.starting = false;
        for _ in 0..1_000 {
            if sim.claimers.iter().all(|c| matches!(c.phase, Phase::Idle { .. } | Phase::Using { .. })) {
                break;
            }
            sim.step();
        }
        for i in 0..sim.claimers.len() {
            let releases: Vec<ClaimMsg> = sim.claimers[i].rounds.iter_mut().flat_map(|(r, _)| r.release_all()).collect();
            sim.send_from(i, releases);
        }
        // Less than a lease: whatever is still held now was not released.
        sim.run(sim.max_delay * 6);
        for (id, (_, table)) in &sim.owners {
            for item in 1..=3 {
                assert_eq!(table.holder(item), None, "seed {seed}: owner {id} item {item} is still held after every round was released or failed");
            }
        }
        held += sim.held_rounds;
        failed += sim.failed_rounds;
        for (_, table) in sim.owners.values() {
            let s = &table.stats;
            totals.refused_same_request += s.refused_same_request;
            totals.refused_superseded += s.refused_superseded;
            totals.refused_held += s.refused_held;
            totals.repeated += s.repeated;
            totals.expired += s.expired;
            totals.ignored_releases += s.ignored_releases;
        }
    }
    assert!(held > 10_000 && failed > 10_000, "{held} held, {failed} failed");
    assert!(
        totals.refused_same_request > 0 && totals.refused_superseded > 0 && totals.refused_held > 0 && totals.repeated > 0 && totals.expired > 0 && totals.ignored_releases > 0,
        "{totals:?}"
    );
}

/// Absolute clock origins differ across machines; expiry depends on local
/// elapsed time, not on the publisher's or another replica's clock origin.
#[test]
fn expiry_and_claim_exclusivity_are_invariant_to_local_clock_offsets() {
    for offset in [0, 1, 100_000, 1_000_000_000_000] {
        let mut d = Directory::new(DirConfig::default(), offset);
        let row = user_row(5, 2);
        d.apply(&keyed(&row, 1, 3), offset + 100);
        assert_eq!(d.expire(offset + 6_099), 0);
        assert_eq!(d.expire(offset + 6_100), 1);
        let (mut owner, mut table) = pump_owner();
        assert!(matches!(table.handle(&mut owner, &claim(R1, 1, 1, 1), offset + 100), Some(ClaimMsg::Granted { .. })));
        assert!(matches!(table.handle(&mut owner, &claim(R2, 1, 1, 1), offset + 1_099), Some(ClaimMsg::Refused { .. })));
        assert!(matches!(table.handle(&mut owner, &claim(R2, 1, 1, 1), offset + 1_100), Some(ClaimMsg::Granted { .. })));
        // An old holder's delayed release after expiry must not free the new holder.
        table.handle(&mut owner, &release(R1, 1, 1, 1), offset + 1_101);
        assert_eq!(table.holder(1), Some((R2, 1)));
    }
}

/// Characterize an explicit boundary: claim tables are volatile owner state.
/// Restarting an owner does not provide durable fencing of an old external
/// consumer. This must not be counted as crash-safe cross-incarnation leases.
#[test]
fn owner_restart_changes_incarnation_but_does_not_persist_claim_holders() {
    let (mut owner, mut table) = pump_owner();
    let first = table.handle(&mut owner, &claim(R1, 1, 1, 1), 100);
    assert!(matches!(first, Some(ClaimMsg::Granted { lease_ms: 1_000, .. })));
    let mut restarted = Owner::new(resource_row(7, 3, &[ResourceKind::Pump, ResourceKind::Medic]), 2, 2_000);
    let mut fresh_table = ClaimTable::new(1_000, 60_000);
    assert!(restarted.row().incarnation > owner.row().incarnation);
    // At t=200 the old grant could still be in use elsewhere until t=1100.
    assert!(matches!(fresh_table.handle(&mut restarted, &claim(R2, 1, 1, 1), 200), Some(ClaimMsg::Granted { .. })));
    assert_eq!(table.holder(1), Some((R1, 1)));
    assert_eq!(fresh_table.holder(1), Some((R2, 1)));
}
