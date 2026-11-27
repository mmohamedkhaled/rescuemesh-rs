//! Student 5's API used the way the other Phase 2 roles will use it (review of 2026-11-17, part 3).
//! These test student 5's code, not the other roles' logic, which does not exist yet: each test calls
//! `dir_subscribe`, `changes_since`, `set_cut`, `disconnect` and `reconnect` as that role's design in
//! `docs/phase2-work-distribution.md` says it will. Three real nodes in directory mode over loopback,
//! with the directory at a tenth of its default timers (heartbeat 200 ms, expiry 600 ms).

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, dir_query_at, status, ChangesAnswer, Client, ClientConfig, Subscription};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, ClientId, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::directory::watch::{DownWhy, SubEvent};
use rescuemesh::directory::Filter;
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::types::*;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;

struct Cluster {
    addrs: Vec<String>,
    cfgs: Vec<NodeConfig>,
    handles: Vec<Option<NodeHandle>>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str, snapshot_every: u64) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-roles-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
        let (mut cfgs, mut handles) = (Vec::new(), Vec::new());
        for (i, listener) in listeners.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
            let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
            cfg.fsync = false;
            cfg.resources = ResourceSource::Directory;
            cfg.dir_heartbeat_ms = HEARTBEAT_MS;
            cfg.dir_expiry_ms = EXPIRY_MS;
            cfg.snapshot_every = snapshot_every;
            if snapshot_every < 1_000 {
                // Few slots kept behind a snapshot, so that a silent node soon needs one.
                cfg.keep_tail = 20;
            }
            handles.push(Some(node::start(cfg.clone(), listener).unwrap()));
            cfgs.push(cfg);
        }
        let c = Cluster { addrs, cfgs, handles, dir };
        c.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.dir_settled), "all nodes ready").await;
        c
    }

    /// Stop node `n` (1-based) and start it again on the same address and data directory.
    async fn restart(&mut self, n: usize) {
        self.handles[n - 1].take().unwrap().shutdown().await;
        let addr: SocketAddr = self.addrs[n - 1].parse().unwrap();
        let mut listener = None;
        for _ in 0..100 {
            if let Ok(l) = tokio::net::TcpListener::bind(addr).await {
                listener = Some(l);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.handles[n - 1] = Some(node::start(self.cfgs[n - 1].clone(), listener.expect("the address is free again")).unwrap());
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

    async fn copies_agree(&self, rows: u64, what: &str) {
        self.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.dir_settled && s.dir_rows == rows && s.dir_hash == st[0].dir_hash), what).await;
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    /// A client of node `n` only: its answers come from that node's copy and log.
    fn client_of(&self, n: usize) -> Client {
        Client::connect(&self.addrs[n - 1..n], ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    async fn host(&self, lease_ms: u64) -> ClientHost {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms, retain_ms: 60_000, record_grants: false };
        ClientHost::start("127.0.0.1:0", None, self.client(), cfg).await.unwrap()
    }

    async fn set_config(&self, change: impl Fn(&mut SharedConfig)) {
        let st = self.statuses().await;
        let mut cfg = st.iter().filter_map(|s| s.config.clone()).max_by_key(|c| c.version).unwrap();
        change(&mut cfg);
        cfg.version += 1;
        let version = cfg.version;
        assert!(matches!(admin(&self.addrs[0], AdminReq::SetConfig(cfg)).await.unwrap(), AdminResp::Ok));
        self.wait(|st| st.len() == 3 && st.iter().all(|s| s.config.as_ref().is_some_and(|c| c.version == version)), "config to apply").await;
    }

    async fn stop(self) {
        for h in self.handles.into_iter().flatten() {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn user(id: ClientId, zone: ZoneId, subscribed: Vec<ZoneId>) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed }
}

fn resource(id: ClientId, kind: ResourceKind, zone: ZoneId) -> Row {
    let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

fn add_resources(host: &ClientHost, n: u64) {
    for i in 0..n {
        host.add(resource(1_000 + i, ResourceKind::ALL[(i % 10) as usize], (i * 7 % 256) as ZoneId));
    }
}

fn incident(seq: u64, ttl_ms: u64) -> ClientOp {
    ClientOp::SubmitIncident(IncidentSpec {
        reporter: 1,
        category: Category::ALL[(seq % 7) as usize],
        zone: (seq * 13 % 256) as ZoneId,
        severity: 1 + (seq % 5) as u8,
        created_ms: rescuemesh::util::now_ms(),
        ttl_ms,
    })
}

async fn report(client: &Client, client_id: u64, seq: u64, ttl_ms: u64) -> RequestId {
    let id = RequestId { client: client_id, seq };
    assert!(matches!(client.request(id, incident(seq, ttl_ms)).await.unwrap().result, OpResult::Plan { .. }));
    id
}

/// The view's rows as `(id, incarnation, version)`.
fn keys(rows: &[Row]) -> BTreeSet<(ClientId, u64, u64)> {
    rows.iter().map(|r| (r.id, r.incarnation, r.version)).collect()
}

/// Wait until the subscription's view equals every copy's answer to `query`, and return it.
async fn view_matches(sub: &Subscription, c: &Cluster, query: Query, what: &str) -> Vec<Row> {
    let mut last = (BTreeSet::new(), Vec::new());
    for _ in 0..150 {
        let mut copies = Vec::new();
        for a in &c.addrs {
            copies.push(dir_query_at(a, query.clone()).await.map(|r| keys(&r)).unwrap_or_default());
        }
        let got = keys(&sub.rows());
        if copies.iter().all(|x| *x == got) {
            return sub.rows();
        }
        last = (got, copies);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!("{what}: the view {:?} never matched the copies {:?}", last.0, last.1);
}

/// Student 1 (the peer runtime) keeps a subscription and reads `changes_since` over a client link that
/// drops everything for a while (`set_cut`) and over servers whose pushes arrive late (a silenced
/// server lists again afterwards, so its stream is out of step with the other two). After every fault
/// the view equals every copy, each server holds exactly one subscription for it, and a
/// `changes_since` made while cut completes once the link is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn student1_subscriptions_and_changes_since_survive_a_dropping_and_late_link() {
    let c = Cluster::start("s1-link", 20_000).await;
    let host = c.host(SharedConfig::default().lease_ms).await;
    add_resources(&host, 30);
    for i in 0..10 {
        host.add(user(100 + i, 3, vec![]));
    }
    c.copies_agree(40, "40 clients").await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(Filter { zone: Some(3), ..Filter::default() });
    view_matches(&sub, &c, Query::InZone(3), "the first lists").await;
    let reporter = c.client();
    let mut next_id = 200;
    for round in 0..6u64 {
        let fault_on_link = round % 2 == 0;
        if fault_on_link {
            watcher.set_cut(true);
        } else {
            let n = 1 + round as usize % 3;
            admin(&c.addrs[n - 1], AdminReq::Silence { duration_ms: 500 }).await.unwrap();
        }
        // Changes while the fault lasts: joins, a move out, a leave; and a report.
        host.add(user(next_id, 3, vec![]));
        next_id += 1;
        host.change(100 + round, |r| r.zone = 8);
        host.leave(106 + round % 4);
        report(&reporter, 7_100, round + 1, 600_000).await;
        // A catch-up read made during the cut: it completes after the link is back.
        let pending = {
            let w = watcher.clone();
            tokio::spawn(async move {
                let seq = AtomicU64::new(1_000 * (round + 1));
                w.changes_since(9_100, &seq, 0, &[]).await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        if fault_on_link {
            watcher.set_cut(false);
        }
        let answer = tokio::time::timeout(Duration::from_secs(20), pending).await.expect("changes_since finished").unwrap().expect("an answer");
        assert!(answer.upto > 0);
        let rows = view_matches(&sub, &c, Query::InZone(3), &format!("round {round}")).await;
        assert!(rows.iter().all(|r| r.zone == 3));
        c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 1), "one subscription per server, none left over").await;
    }
    // Each event was a real change of the view: replaying the events gives the view.
    let mut replay: BTreeMap<ClientId, Row> = BTreeMap::new();
    while let Some(ev) = sub.try_recv() {
        match ev {
            SubEvent::Up(r) => {
                replay.insert(r.id, r);
            }
            SubEvent::Down { id, .. } => {
                replay.remove(&id);
            }
        }
    }
    assert_eq!(keys(&replay.into_values().collect::<Vec<_>>()), keys(&sub.rows()), "the events add up to the view");
    host.shutdown();
    c.stop().await;
}

/// Student 2 (dissemination) registers rows with `Row::subscribed` and forwards a zone's updates to the
/// rows of a `Filter { listening: Some(z) }` view, at `row.addr`. The view must hold exactly the rows
/// that listen to zone z, each with a usable address, through joins, zone moves, changes of the
/// subscribed zones, and expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn student2_a_listening_view_holds_exactly_the_zones_subscribers() {
    let c = Cluster::start("s2-listen", 20_000).await;
    let host = c.host(SharedConfig::default().lease_ms).await;
    let watcher = c.client();
    let sub = watcher.dir_subscribe(Filter { listening: Some(5), ..Filter::default() });
    let check = |rows: &[Row], want: &BTreeSet<ClientId>, what: &str| {
        let ids: BTreeSet<ClientId> = rows.iter().map(|r| r.id).collect();
        assert_eq!(&ids, want, "{what}");
        for r in rows {
            assert!(r.subscribed.contains(&5), "{what}: {r:?}");
            let addr: SocketAddr = r.addr.parse().unwrap_or_else(|_| panic!("{what}: unusable address {:?}", r.addr));
            assert_eq!(addr.to_string(), host.addr(), "{what}: the address peers reach it at");
        }
    };
    // Joins: listeners of 5 alone, of 5 and 9, of 9 only, and of nothing.
    for i in 0..12u64 {
        let subscribed = match i % 4 {
            0 => vec![5],
            1 => vec![9, 5],
            2 => vec![9],
            _ => vec![],
        };
        host.add(user(300 + i, (i % 3) as ZoneId, subscribed));
    }
    c.copies_agree(12, "twelve users").await;
    let mut want: BTreeSet<ClientId> = (0..12u64).filter(|i| i % 4 < 2).map(|i| 300 + i).collect();
    check(&view_matches(&sub, &c, Query::Listening(5), "joins").await, &want, "joins");
    // A listener moves zone: it still listens. One stops listening to 5, another starts.
    host.change(300, |r| r.zone = 7);
    host.change(301, |r| r.subscribed = vec![9]);
    host.change(302, |r| r.subscribed = vec![9, 5]);
    want.remove(&301);
    want.insert(302);
    let rows = view_matches(&sub, &c, Query::Listening(5), "moves").await;
    check(&rows, &want, "moves");
    assert_eq!(rows.iter().find(|r| r.id == 300).unwrap().zone, 7, "the newest row is shown");
    // A listener stops without a word: it expires on every copy and leaves the view.
    host.stop(304);
    want.remove(&304);
    c.copies_agree(11, "the stopped listener expired").await;
    check(&view_matches(&sub, &c, Query::Listening(5), "expiry").await, &want, "expiry");
    host.shutdown();
    c.stop().await;
}

/// Pairs `(incident, changed_at)` in an answer.
fn pairs(a: &ChangesAnswer) -> Vec<(RequestId, Index)> {
    a.changes.iter().map(|ch| (ch.incident.id, ch.changed_at)).collect()
}

/// Student 3 (offline clients) reconnects in this order: re-register, then `changes_since` from the
/// `upto` it saved, then the next `changes_since` from that answer's `upto`. While it is offline the
/// servers go through a server restart and a snapshot install, and afterwards a `Gc`. No incident that
/// changed after the saved index is missed, by any server's answer, and no `(incident, changed_at)` is
/// returned by two successive reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn student3_the_reconnect_order_misses_no_change_and_repeats_none() {
    let mut c = Cluster::start("s3-reconnect", 100).await;
    c.set_config(|cfg| cfg.plan_effort = 10).await;
    let host = c.host(SharedConfig::default().lease_ms).await;
    add_resources(&host, 60);
    let peer = host.add(user(500, 4, vec![4]));
    c.copies_agree(61, "resources and the peer").await;
    let reporter = c.client();
    let peer_link = c.client();
    let seq = AtomicU64::new(1);
    // Before going offline: four incidents, read until their plans show; the peer saves `upto`.
    let first: Vec<RequestId> = {
        let mut v = Vec::new();
        for n in 1..=4 {
            v.push(report(&reporter, 7_300, n, 600_000).await);
        }
        v
    };
    let mut saved = 0;
    for _ in 0..200 {
        let a = peer_link.changes_since(9_300, &seq, 0, &[]).await.unwrap();
        if first.iter().all(|id| a.changes.iter().any(|ch| ch.incident.id == *id && ch.outcome.is_some())) {
            saved = a.upto;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(saved > 0);

    // Offline. Meanwhile node 3 is silent long enough to need a snapshot, and node 2 restarts.
    host.disconnect(peer);
    peer_link.set_cut(true);
    let behind = c.statuses().await[2].applied;
    admin(&c.addrs[2], AdminReq::Silence { duration_ms: 6_000 }).await.unwrap();
    let mut later = Vec::new();
    for n in 5..=204 {
        later.push(report(&reporter, 7_300, n, 600_000).await);
    }
    let st = c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready), "node 3 back").await;
    assert!(st[2].base_index > behind, "node 3 installed a snapshot ({} > {behind})", st[2].base_index);
    // Node 2 restarts only now: with node 3 silent too there would be no majority, and a record a
    // node cannot get chosen within its 40 tries (6 s) is dropped (Phase 1, `retry_pending`).
    c.restart(2).await;
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready), "node 2 restarted").await;
    // Wait until every later incident's plan is in every log.
    for n in 1..=3 {
        let only = c.client_of(n);
        let s = AtomicU64::new(1);
        let mut missing = Vec::new();
        for _ in 0..300 {
            let a = only.changes_since(9_310 + n as u64, &s, 0, &[]).await.unwrap();
            missing = later.iter().filter(|id| !a.changes.iter().any(|ch| ch.incident.id == **id && ch.outcome.is_some())).map(|id| id.seq).collect();
            if missing.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(missing.is_empty(), "node {n} has no plan recorded for incidents {missing:?}
{:#?}", c.statuses().await.iter().map(|s| (s.id, s.applied, s.ready)).collect::<Vec<_>>());
    }

    // The reconnect order: re-register, then read from the saved index, then read on.
    host.reconnect(peer);
    c.copies_agree(61, "the peer registered again").await;
    peer_link.set_cut(false);
    let a = peer_link.changes_since(9_300, &seq, saved, &[]).await.unwrap();
    let got: BTreeSet<RequestId> = a.changes.iter().map(|ch| ch.incident.id).collect();
    assert!(later.iter().all(|id| got.contains(id)), "a change made while offline was missed");
    assert!(a.changes.iter().all(|ch| ch.changed_at > saved));
    // The same read answered by each server alone: the restarted one, and the one that installed a
    // snapshot (it may list more, never fewer).
    for n in 1..=3 {
        let s = AtomicU64::new(1);
        let b = c.client_of(n).changes_since(9_320 + n as u64, &s, saved, &[]).await.unwrap();
        let ids: BTreeSet<RequestId> = b.changes.iter().map(|ch| ch.incident.id).collect();
        assert!(later.iter().all(|id| ids.contains(id)), "node {n} missed a change");
    }
    let b = peer_link.changes_since(9_300, &seq, a.upto, &[]).await.unwrap();
    let first_pairs: BTreeSet<(RequestId, Index)> = pairs(&a).into_iter().collect();
    assert_eq!(first_pairs.len(), a.changes.len(), "an incident twice in one answer");
    assert!(pairs(&b).iter().all(|p| !first_pairs.contains(p)), "a change returned twice");

    // A `Gc` (every 5-8 s; plans done more than 1 s ago from now on) collects the plans; the incidents
    // stay (10 min to live). Each shows up once more, with no plan, at the Gc's index, then not again.
    c.set_config(|cfg| cfg.retain_ms = 1_000).await;
    let mut upto = b.upto;
    let mut collected: BTreeMap<RequestId, Index> = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while collected.len() < first.len() + later.len() && Instant::now() < deadline {
        let r = peer_link.changes_since(9_300, &seq, upto, &[]).await.unwrap();
        for ch in &r.changes {
            assert!(ch.changed_at > upto);
            if ch.outcome.is_none() {
                assert!(collected.insert(ch.incident.id, ch.changed_at).is_none(), "a collected plan reported twice");
            }
        }
        upto = r.upto;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(collected.len(), first.len() + later.len(), "every collected plan shows as a change");
    let r = peer_link.changes_since(9_300, &seq, upto, &[]).await.unwrap();
    assert!(r.changes.is_empty(), "nothing new after the Gc: {:?}", pairs(&r));
    host.shutdown();
    c.stop().await;
}

/// Student 4 (claims) makes a disconnected claimant with `ClientHost::set_cut` or `disconnect`. While
/// cut off it must answer no claims; when it is back, the first row it publishes must be current
/// (a lease that ran out meanwhile has freed the item).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn student4_a_cut_off_claimant_answers_no_claims_and_returns_current() {
    let c = Cluster::start("s4-claimant", 20_000).await;
    let host = c.host(400).await;
    let owner = host.add(resource(800, ResourceKind::Pump, 6));
    c.copies_agree(1, "the pump").await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(Filter { zone: Some(6), ..Filter::default() });
    view_matches(&sub, &c, Query::InZone(6), "the pump listed").await;
    while sub.try_recv().is_some() {}
    let item = ResourceRef { owner, item: 0 };
    let cfg = RoundConfig { retry_ms: 30, tries: 4 };
    let addr = host.addr().to_string();
    let claim = |seq: u64| {
        let (items, cfg) = (vec![(item, addr.clone())], cfg.clone());
        async move { DirectClaim::run(1, RequestId { client: 1, seq }, 1, &items, cfg).await }
    };

    // Cut off: no answer at all, and the servers expire it.
    host.set_cut(true);
    let c1 = claim(1).await;
    assert_eq!((c1.round.state(), c1.round.refusals().len()), (RoundState::Failed, 0), "a cut-off claimant answered");
    c.copies_agree(0, "the cut-off claimant expired").await;
    host.set_cut(false);
    c.copies_agree(1, "the claimant back").await;
    assert_eq!(claim(2).await.round.state(), RoundState::Held);

    // Disconnected while it holds the item: no answers; the lease (400 ms) runs out meanwhile.
    host.disconnect(owner);
    let c3 = claim(3).await;
    assert_eq!((c3.round.state(), c3.round.refusals().len()), (RoundState::Failed, 0), "a disconnected claimant answered");
    c.copies_agree(0, "the disconnected claimant expired").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    while sub.try_recv().is_some() {}
    host.reconnect(owner);
    let first = loop {
        match tokio::time::timeout(Duration::from_secs(3), sub.recv()).await.expect("the claimant back in the view") {
            Some(SubEvent::Up(r)) if r.id == owner => break r,
            Some(SubEvent::Down { why: DownWhy::Expired, .. }) | Some(_) => continue,
            None => panic!("subscription ended"),
        }
    };
    assert!(first.resources[0].available, "the first row after reconnecting is stale: {first:?}");
    host.shutdown();
    c.stop().await;
}

/// Student 6 (the peer's incident view) uses `changed_at` as an incident's version: a higher one wins,
/// an equal one is a duplicate. It must not move while the incident does not change, although every
/// server records `Started` and `Taken` in the background (each a copy of the same record), and every
/// server must give the same one. A `Gc` that collects the plan must show as a newer version.
///
/// Not testable yet: a plan released by presumed abort (D143) is not built. Its release reaches
/// `changes_since` only if it is a log command about the request, accepted by the state machine, and
/// listed in `Node::on_apply` (`traced_request`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn student6_changed_at_is_a_version_and_a_gc_shows_as_a_newer_one() {
    let c = Cluster::start("s6-version", 20_000).await;
    let host = c.host(SharedConfig::default().lease_ms).await;
    add_resources(&host, 30);
    c.copies_agree(30, "resources").await;
    let reporter = c.client();
    let x = report(&reporter, 7_600, 1, 600_000).await;
    // Every server's version of the incident, once its plan is in that server's log.
    async fn version(c: &Cluster, n: usize, x: RequestId) -> (Index, bool) {
        let s = AtomicU64::new(1);
        let a = c.client_of(n).changes_since(9_600 + n as u64, &s, 0, &[]).await.unwrap();
        a.changes.iter().find(|ch| ch.incident.id == x).map_or((0, false), |ch| (ch.changed_at, ch.outcome.is_some()))
    }
    let mut v1 = 0;
    for _ in 0..200 {
        let vs = [version(&c, 1, x).await, version(&c, 2, x).await, version(&c, 3, x).await];
        if vs.iter().all(|v| v.1 && v.0 == vs[0].0) {
            v1 = vs[0].0;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(v1 > 0, "every server gives the same version once the plan is recorded");
    // Later copies of the records (from the other servers' background recording) do not move it.
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    for n in 1..=3 {
        let v = version(&c, n, x).await;
        assert!(v.0 == v1 || !v.1, "node {n}: the version moved to {} with no change", v.0);
    }
    // The Gc (every 5-8 s) collects the plan once plans are kept 1 s: a newer version, with no plan.
    c.set_config(|cfg| cfg.retain_ms = 1_000).await;
    let mut after = (0, true);
    for _ in 0..75 {
        after = version(&c, 1, x).await;
        if !after.1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(!after.1 && after.0 > v1, "the collected plan shows as a newer version: {after:?} after {v1}");
    host.shutdown();
    c.stop().await;
}
