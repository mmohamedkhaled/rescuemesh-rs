//! Cross-test (student 4 of student 5's part, design log D139): subscriptions under client-link faults.
//! The tests of `tests/directory.rs` cut a client once. Here the links flap: the watcher's link and the
//! resource host's link are cut and healed many times, out of step, while users join, move between
//! zones, leave and expire, a server is silent for a while, and subscriptions are made and dropped while
//! cut. At the end, with every link healed, each subscription must show exactly what every copy holds,
//! its events replayed must give that same view with no key going backwards, and every server must hold
//! exactly the subscriptions still alive (none leaked by a drop made while cut).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{admin, dir_query_at, status, Client, ClientConfig, Subscription};
use rescuemesh::directory::msg::{Caps, ClientId, Key, Query, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::directory::watch::SubEvent;
use rescuemesh::directory::Filter;
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::types::*;
use rescuemesh::util::SplitMix64;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-cross-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let mut handles = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
            let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
            cfg.fsync = false;
            cfg.resources = ResourceSource::Directory;
            cfg.dir_heartbeat_ms = HEARTBEAT_MS;
            cfg.dir_expiry_ms = EXPIRY_MS;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready && s.dir_settled).count() == 3, "all nodes ready").await;
        c
    }

    async fn statuses(&self) -> Vec<NodeStatus> {
        let mut v = Vec::new();
        for a in &self.addrs {
            if let Some(s) = status(a).await {
                v.push(s);
            }
        }
        v
    }

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..300 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    /// Every copy's rows in `zone`, as `(id, key)`.
    async fn zone(&self, zone: ZoneId) -> Vec<BTreeSet<(ClientId, Key)>> {
        let mut out = Vec::new();
        for a in &self.addrs {
            let rows = dir_query_at(a, Query::InZone(zone)).await.expect("a settled copy answers");
            out.push(rows.iter().map(|r| (r.id, r.key())).collect());
        }
        out
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 20_000 })
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn user(id: ClientId, zone: ZoneId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::bit(12), addr: String::new(), resources: Vec::new(), subscribed: vec![] }
}

fn zone_filter(z: ZoneId) -> Filter {
    Filter { zone: Some(z), ..Filter::default() }
}

/// Replays a subscription's events: the view they describe, checking that no row's key goes backwards.
#[derive(Default)]
struct Replay {
    view: BTreeMap<ClientId, Key>,
    newest: BTreeMap<ClientId, Key>,
    events: u64,
}

impl Replay {
    fn drain(&mut self, sub: &mut Subscription) {
        while let Some(ev) = sub.try_recv() {
            self.events += 1;
            match ev {
                SubEvent::Up(r) => {
                    let k = r.key();
                    if let Some(old) = self.newest.get(&r.id) {
                        assert!(k >= *old, "row {} went back from {old:?} to {k:?}", r.id);
                    }
                    self.newest.insert(r.id, k);
                    self.view.insert(r.id, k);
                }
                SubEvent::Down { id, .. } => {
                    self.view.remove(&id);
                }
            }
        }
    }
}

/// Wait until `sub` shows exactly what every copy holds in `zone`, and its events say the same.
async fn converged(c: &Cluster, sub: &mut Subscription, replay: &mut Replay, zone: ZoneId, what: &str) {
    let mut last = (BTreeSet::new(), Vec::new());
    for _ in 0..200 {
        replay.drain(sub);
        let copies = c.zone(zone).await;
        let view: BTreeSet<(ClientId, Key)> = sub.rows().iter().map(|r| (r.id, r.key())).collect();
        let events: BTreeSet<(ClientId, Key)> = replay.view.iter().map(|(i, k)| (*i, *k)).collect();
        if copies.iter().all(|x| *x == copies[0]) && view == copies[0] && events == view {
            return;
        }
        last = (view, copies);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{what}: the subscription never matched the copies\nview {:?}\ncopies {:?}\nevents {:?}", last.0, last.1, replay.view);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscriptions_under_flapping_client_links_end_with_the_servers_view_and_no_leaked_subscription() {
    for seed in [4411, 7, 2026] {
        flap(seed).await;
    }
}

async fn flap(seed: u64) {
    let c = Cluster::start(&format!("flap{seed}")).await;
    let host = ClientHost::start("127.0.0.1:0", None, c.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap();
    for id in 0..8 {
        host.add(user(500 + id, if id % 2 == 0 { 3 } else { 4 }));
    }
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 8), "eight users on every copy").await;

    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(zone_filter(3));
    let mut replay = Replay::default();
    converged(&c, &mut sub, &mut replay, 3, "the first list").await;

    let mut rng = SplitMix64::new(seed);
    let mut next_id = 600;
    let mut extra: Vec<Subscription> = Vec::new();
    let mut silenced = false;
    for round in 0..30 {
        // The watcher's link and the host's link flap, out of step.
        if rng.below(3) == 0 {
            watcher.set_cut(rng.below(2) == 0);
        }
        if rng.below(4) == 0 {
            host.set_cut(rng.below(2) == 0);
        }
        // Users join, move between zones 3 and 4, and leave.
        let ids = host.ids();
        match rng.below(4) {
            0 => {
                host.add(user(next_id, 3 + rng.below(2) as ZoneId));
                next_id += 1;
            }
            1 if !ids.is_empty() => {
                let id = ids[rng.below(ids.len() as u64) as usize];
                host.change(id, |r| r.zone = if r.zone == 3 { 4 } else { 3 });
            }
            2 if ids.len() > 3 => host.leave(ids[rng.below(ids.len() as u64) as usize]),
            _ => {}
        }
        // Subscriptions made and dropped, some while cut.
        if rng.below(3) == 0 {
            extra.push(watcher.dir_subscribe(zone_filter(4)));
        } else if !extra.is_empty() && rng.below(2) == 0 {
            extra.remove(rng.below(extra.len() as u64) as usize);
        }
        // One server is silent for a while, once.
        if round == 10 && !silenced {
            admin(&c.addrs[2], AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
            silenced = true;
        }
        replay.drain(&mut sub);
        tokio::time::sleep(Duration::from_millis(40 + rng.below(160))).await;
    }

    // At least one subscription is dropped while cut, whatever the seed did: one every server holds.
    watcher.set_cut(false);
    let doomed = watcher.dir_subscribe(zone_filter(4));
    let held = 2 + extra.len() as u64;
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.dir_subscribers == held), "the doomed subscription on every server").await;
    watcher.set_cut(true);
    drop(doomed);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Everything heals: the host's users that were cut may have expired, and come back.
    watcher.set_cut(false);
    host.set_cut(false);
    let users = host.len() as u64;
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.dir_settled && s.dir_rows == users && s.dir_hash == st[0].dir_hash), "every user back on every copy").await;
    converged(&c, &mut sub, &mut replay, 3, "after the faults").await;
    assert!(watcher.cut_dropped() > 0, "the cuts really dropped pushes");
    assert!(replay.events > 0);

    // Every server holds exactly the subscriptions still alive: the zone-3 one and the extra ones.
    let alive = 1 + extra.len() as u64;
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == alive), "exactly the live subscriptions on every server").await;
    for (i, s) in extra.iter_mut().enumerate() {
        let mut r = Replay::default();
        converged(&c, s, &mut r, 4, &format!("extra subscription {i}")).await;
    }
    drop(extra);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 1), "the dropped ones gone everywhere").await;
    drop(sub);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 0), "no subscription left").await;
    host.shutdown();
    c.stop().await;
}

/// A subscriber cut off for longer than the expiry period is not a client the servers expire (it is the
/// watcher, not a registered row), but every row that expired or came back meanwhile must show up in
/// its view once healed; and a user whose heartbeats were cut for longer than the expiry is reported
/// `Down` then `Up` again with the same key, never as a row of an older version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_cut_on_both_sides_ends_with_the_same_view_and_the_same_keys() {
    let c = Cluster::start("long-cut").await;
    let host = ClientHost::start("127.0.0.1:0", None, c.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap();
    for id in 0..4 {
        host.add(user(700 + id, 3));
    }
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 4), "four users").await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(zone_filter(3));
    let mut replay = Replay::default();
    converged(&c, &mut sub, &mut replay, 3, "the first list").await;
    let keys: BTreeMap<ClientId, Key> = host.ids().into_iter().map(|id| (id, host.row(id).unwrap().key())).collect();

    // Both cut for three expiry periods: the users expire on every copy, and the watcher misses it.
    watcher.set_cut(true);
    host.set_cut(true);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 0), "the cut-off users expired everywhere").await;
    tokio::time::sleep(Duration::from_millis(2 * EXPIRY_MS)).await;
    assert_eq!(sub.rows().len(), 4, "the watcher, cut too, still shows the old view");

    // The watcher heals first: it sees them gone. Then the host heals: they come back with their keys.
    watcher.set_cut(false);
    converged(&c, &mut sub, &mut replay, 3, "the users gone").await;
    assert!(sub.rows().is_empty());
    host.set_cut(false);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 4), "the users back").await;
    converged(&c, &mut sub, &mut replay, 3, "the users back").await;
    let back: BTreeMap<ClientId, Key> = sub.rows().iter().map(|r| (r.id, r.key())).collect();
    for (id, k) in &keys {
        assert!(back[id] >= *k, "user {id} came back older: {:?} < {k:?}", back[id]);
    }
    host.shutdown();
    c.stop().await;
}
