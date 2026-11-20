//! End-to-end tests of the directory and of resource-decided claims (design log D77-D82): three
//! real nodes in directory mode, and simulated clients behind one listener, all over TCP on loopback.
//! The directory runs at a tenth of its default timers (heartbeat 200 ms, expiry 600 ms).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, dir_query_at, status, Client, ClientConfig, Subscription};
use rescuemesh::directory::watch::{DownWhy, SubEvent};
use rescuemesh::directory::Filter;
use std::sync::atomic::AtomicU64;
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, ClientId, Query, RefuseReason, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::types::*;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-dir-{name}-{}", std::process::id()));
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

    /// Poll until `cond` holds for the cluster status, or fail after ten seconds.
    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..200 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    /// Wait until every copy holds `rows` rows with the same fingerprint.
    async fn copies_agree(&self, rows: u64, what: &str) -> Vec<NodeStatus> {
        self.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.dir_settled && s.dir_rows == rows && s.dir_hash == st[0].dir_hash), what).await
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 20_000 })
    }

    async fn host(&self, record_grants: bool) -> ClientHost {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants };
        ClientHost::start("127.0.0.1:0", None, self.client(), cfg).await.unwrap()
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn resource(id: ClientId, kind: ResourceKind, zone: ZoneId) -> Row {
    let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

fn user(id: ClientId, zone: ZoneId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::bit(12), addr: String::new(), resources: Vec::new(), subscribed: vec![] }
}

/// `n` resource clients with IDs from 1000, every kind, spread over the zones.
fn add_resources(host: &ClientHost, n: u64) -> Vec<ClientId> {
    (0..n).map(|i| host.add(resource(1_000 + i, ResourceKind::ALL[(i % 10) as usize], (i * 7 % 256) as ZoneId))).collect()
}

/// Every copy's answer to `query`, as `(id, incarnation, version, zone)` sets.
async fn answers(c: &Cluster, query: Query) -> Vec<BTreeSet<(ClientId, u64, u64, ZoneId)>> {
    let mut out = Vec::new();
    for a in &c.addrs {
        let rows = dir_query_at(a, query.clone()).await.expect("a settled copy answers");
        out.push(rows.iter().map(|r| (r.id, r.incarnation, r.version, r.zone)).collect());
    }
    out
}

fn incident(seq: u64) -> ClientOp {
    ClientOp::SubmitIncident(IncidentSpec {
        reporter: 1,
        category: Category::ALL[(seq % 7) as usize],
        zone: (seq * 13 % 256) as ZoneId,
        severity: 1 + (seq % 5) as u8,
        created_ms: rescuemesh::util::now_ms(),
        ttl_ms: 60_000,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_register_and_every_copy_answers_queries_the_same() {
    let c = Cluster::start("register").await;
    let host = c.host(false).await;
    let started = Instant::now();
    add_resources(&host, 400);
    for u in 0..100 {
        host.add(user(5_000 + u, (u % 256) as ZoneId));
    }
    c.copies_agree(500, "500 rows on every copy").await;
    // Each row is sent to all three at once; a lost one is repaired by the next heartbeat.
    assert!(started.elapsed() < Duration::from_millis(2_000), "registered in {:?}", started.elapsed());

    let queries = [
        Query::Online,
        Query::InZone(7),
        Query::InZone(42),
        Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: None },
        Query::WithCaps { caps: Caps::kind(ResourceKind::Medic), zone: Some(0) },
        Query::WithCaps { caps: Caps::bit(12), zone: None },
    ];
    let expected = [500, 0, 0, 40, 0, 100];
    for (q, n) in queries.iter().zip(expected) {
        let a = answers(&c, q.clone()).await;
        assert!(a.iter().all(|x| *x == a[0]), "{q:?}: the copies answer differently");
        if n > 0 {
            assert_eq!(a[0].len(), n, "{q:?}");
        }
    }
    // Zone and capability together: every pump in zone 35 (resource 1005 is a pump there).
    let a = answers(&c, Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: Some(35) }).await;
    assert!(a.iter().all(|x| x.iter().map(|r| r.0).collect::<Vec<_>>() == vec![1_005]), "{a:?}");
    // The first answer through the client middleware, from any server.
    let ans = c.client().dir_query(Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: None }).await.unwrap();
    assert_eq!(ans.rows.len(), 40);
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silenced_server_recovers_its_table() {
    let c = Cluster::start("silence").await;
    let host = c.host(false).await;
    let ids = add_resources(&host, 100);
    c.copies_agree(100, "100 rows").await;

    // Node 2 hears nothing for longer than the expiry, so its copy loses every row.
    admin(&c.addrs[1], AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
    c.wait(|st| st.iter().any(|s| s.id == 2 && s.silent && s.dir_rows == 0), "node 2's rows to expire").await;
    // Meanwhile: 20 clients move, 10 join, 5 leave.
    for id in &ids[..20] {
        host.change(*id, |r| r.zone = 200);
    }
    for i in 0..10 {
        host.add(resource(3_000 + i, ResourceKind::Generator, 9));
    }
    for id in &ids[95..] {
        host.leave(*id);
    }
    let st = c.copies_agree(105, "node 2 to match its peers again").await;
    let n2 = st.iter().find(|s| s.id == 2).unwrap();
    assert!(n2.dir.restores >= 1, "node 2 took in a peer's table: {:?}", n2.dir);
    let moved = answers(&c, Query::InZone(200)).await;
    assert!(moved.iter().all(|x| x.len() == 20 && *x == moved[0]));
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_client_expires_and_a_leaving_one_is_gone_at_once() {
    let c = Cluster::start("expiry").await;
    let host = c.host(false).await;
    let ids = add_resources(&host, 20);
    c.copies_agree(20, "20 rows").await;

    // Stops without a word: gone from every copy within expiry plus one heartbeat (and polling).
    let stopped = Instant::now();
    host.stop(ids[0]);
    c.copies_agree(19, "the stopped client to expire").await;
    let took = stopped.elapsed();
    assert!(took >= Duration::from_millis(EXPIRY_MS - HEARTBEAT_MS), "expired after {took:?}, before its time");
    assert!(took < Duration::from_millis(EXPIRY_MS + HEARTBEAT_MS + 400), "expired after {took:?}");

    // Says it is leaving: gone well before the expiry.
    let left = Instant::now();
    host.leave(ids[1]);
    c.copies_agree(18, "the leaving client to be removed").await;
    assert!(left.elapsed() < Duration::from_millis(EXPIRY_MS), "removed after {:?}", left.elapsed());
    for st in c.statuses().await {
        assert_eq!((st.dir.expired, st.dir.left), (1, 1), "node {}", st.id);
    }
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_moves_zone() {
    let c = Cluster::start("move").await;
    let host = c.host(false).await;
    host.add(user(77, 3));
    c.copies_agree(1, "one row").await;
    host.change(77, |r| r.zone = 4);
    let moved = Instant::now();
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir.changed >= 1), "the move to reach every copy").await;
    assert!(moved.elapsed() < Duration::from_millis(HEARTBEAT_MS + 400), "seen after {:?}", moved.elapsed());
    for (zone, n) in [(4, 1), (3, 0)] {
        let a = answers(&c, Query::InZone(zone)).await;
        assert!(a.iter().all(|x| x.len() == n), "zone {zone}: {a:?}");
        assert!(a.iter().all(|x| x.iter().all(|r| r.2 == 2)), "version 2 everywhere");
    }
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_claimers_for_one_resource_one_is_granted() {
    let c = Cluster::start("two-claimers").await;
    let host = c.host(false).await;
    host.add(resource(40, ResourceKind::Pump, 3));
    c.copies_agree(1, "the pump's row").await;

    // Both users find the pump through the directory, and claim it straight from its owner.
    let found = c.client().dir_query(Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: Some(3) }).await.unwrap();
    let row = &found.rows[0];
    let items = vec![(ResourceRef { owner: row.id, item: row.resources[0].item }, row.addr.clone())];
    let (r1, r2) = (RequestId { client: 1, seq: 1 }, RequestId { client: 2, seq: 1 });
    let (a, b) = tokio::join!(DirectClaim::run(1, r1, 1, &items, RoundConfig::default()), DirectClaim::run(2, r2, 1, &items, RoundConfig::default()));
    let states = [a.round.state(), b.round.state()];
    assert!(states.contains(&RoundState::Held) && states.contains(&RoundState::Failed), "{states:?}");
    let loser = if a.round.state() == RoundState::Failed { &a } else { &b };
    assert_eq!(loser.round.refusals()[0].reason, RefuseReason::Held);
    // The grant changed the owner's row, and every copy shows the pump taken.
    c.wait(|st| st.iter().all(|s| s.dir.changed >= 1), "the taken pump to reach every copy").await;
    let taken = c.client().dir_query(Query::WithCaps { caps: Caps::kind(ResourceKind::Pump), zone: Some(3) }).await.unwrap();
    assert!(!taken.rows[0].resources[0].available);
    host.shutdown();
    c.stop().await;
}

/// The workers plan from the directory and claim before proposing: every resource in an accepted
/// plan was granted to that request and attempt by its owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_planner_uses_only_resources_it_was_granted() {
    let c = Cluster::start("planner").await;
    let host = c.host(true).await;
    // Few resources for many incidents, so claims contend and some plans are refused.
    add_resources(&host, 60);
    c.copies_agree(60, "60 resources").await;
    let client = c.client();
    let mut tasks = Vec::new();
    for seq in 0..80 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let id = RequestId { client: 4_242, seq };
            match client.request(id, incident(seq)).await.expect("answered").result {
                OpResult::Plan { plan, attempt, .. } => (id, plan, attempt),
                other => panic!("unexpected result {other:?}"),
            }
        }));
    }
    let mut plans = Vec::new();
    for t in tasks {
        plans.push(t.await.unwrap());
    }
    let granted = host.granted();
    let mut used = 0;
    for (id, plan, attempt) in &plans {
        for it in &plan.items {
            // Each resource client owns one item (number 0); the plan names the owner.
            let r = ResourceRef { owner: it.resource, item: 0 };
            assert!(granted.contains(&(r, *id, *attempt)), "{id} attempt {attempt} uses {r:?}, which was never granted to it");
            used += 1;
        }
    }
    assert!(used >= 40, "plans used {used} resources; the directory path did not plan");
    // The log records each outcome in the background (design log D90): nobody waited for it above.
    let completed = |s: &NodeStatus| s.completed_by_node.iter().map(|x| x.1).sum::<u64>();
    let st = c.wait(|st| st.len() == 3 && st.iter().all(|s| s.requests_open == 0 && completed(s) == 80), "the log to record every outcome").await;
    let sum = |f: &dyn Fn(&ClaimCounters) -> u64| st.iter().map(|s| f(&s.claims)).sum::<u64>();
    assert!(sum(&|c| c.held) >= 20, "{:?}", st.iter().map(|s| &s.claims).collect::<Vec<_>>());
    assert_eq!(sum(&|c| c.late_acceptances), 0, "a healthy cluster has every plan taken in time");
    assert!(st.iter().all(|s| s.accept_conflicts == 0), "each request completed once");
    host.shutdown();
    c.stop().await;
}

// ---------------------------------------------------------------------------
// Phase 2: client subscriptions (design log D140), subscribed zones (D141), changes since (D142)
// ---------------------------------------------------------------------------

/// The next event of a subscription, or fail after two seconds.
async fn next_event(sub: &mut Subscription, what: &str) -> SubEvent {
    match tokio::time::timeout(Duration::from_secs(2), sub.recv()).await {
        Ok(Some(ev)) => ev,
        _ => panic!("no event: {what}"),
    }
}

/// Wait until every server has sent this subscription its first list.
async fn listed_everywhere(sub: &Subscription) {
    for _ in 0..200 {
        if sub.stats().lists >= 3 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not every server listed the subscription: {:?}", sub.stats());
}

fn zone_filter(z: ZoneId) -> Filter {
    Filter { zone: Some(z), ..Filter::default() }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_sees_a_join_a_move_and_a_leave_once_each() {
    let c = Cluster::start("sub-events").await;
    let host = c.host(false).await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(zone_filter(3));
    listed_everywhere(&sub).await;
    // The client sent `Subscribe` twice to each server (queued, and again when its link connected):
    // each server listed it once (design log D144).
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(sub.stats().lists, 3);
    assert!(c.statuses().await.iter().all(|s| s.dir_lists_sent == 1));

    let joined = Instant::now();
    host.add(user(77, 3));
    match next_event(&mut sub, "the join").await {
        SubEvent::Up(r) => assert_eq!((r.id, r.version), (77, 1), "a new row; its incarnation is the host's start time"),
        other => panic!("{other:?}"),
    }
    let push_ms = joined.elapsed().as_millis();
    host.change(77, |r| r.zone = 4);
    assert!(matches!(next_event(&mut sub, "the move out").await, SubEvent::Down { id: 77, key: (_, 2), why: DownWhy::MovedOut }));
    host.change(77, |r| r.zone = 3);
    assert!(matches!(next_event(&mut sub, "the move back").await, SubEvent::Up(r) if r.version == 3));
    host.leave(77);
    assert!(matches!(next_event(&mut sub, "the leave").await, SubEvent::Down { id: 77, why: DownWhy::Left, .. }));

    // Every change came from three servers; the other copies, and the heartbeats, give no event.
    tokio::time::sleep(Duration::from_millis(3 * HEARTBEAT_MS)).await;
    assert!(sub.try_recv().is_none(), "one event per change");
    let stats = sub.stats();
    assert_eq!((stats.ups, stats.downs), (2, 2));
    assert!(stats.duplicates >= 4, "the other servers' copies were seen and dropped: {stats:?}");
    assert!(push_ms < 500, "a change is pushed, not polled: {push_ms} ms");
    let st = c.statuses().await;
    assert!(st.iter().all(|s| s.dir_subscribers == 1 && s.dir_notifies_sent >= 4), "{:?}", st.iter().map(|s| (s.dir_subscribers, s.dir_notifies_sent)).collect::<Vec<_>>());

    // Dropping the subscription ends it on every server.
    drop(sub);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 0), "the subscription to end everywhere").await;
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zone_subscribers_are_found_by_query_and_by_subscription() {
    let c = Cluster::start("listening").await;
    let host = c.host(false).await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(Filter { listening: Some(5), ..Filter::default() });
    listed_everywhere(&sub).await;
    for id in 0..10u64 {
        let mut row = user(100 + id, (id % 4) as ZoneId);
        row.subscribed = if id % 2 == 0 { vec![5, 9] } else { vec![9] };
        host.add(row);
    }
    c.copies_agree(10, "ten users").await;
    let a = answers(&c, Query::Listening(5)).await;
    assert!(a.iter().all(|x| x.len() == 5 && *x == a[0]), "every copy finds the same five subscribers of zone 5: {a:?}");
    let mut seen = BTreeSet::new();
    while seen.len() < 5 {
        if let SubEvent::Up(r) = next_event(&mut sub, "a subscriber of zone 5").await {
            assert!(r.subscribed.contains(&5));
            seen.insert(r.id);
        }
    }
    // One stops listening to zone 5: it leaves this view, and the query no longer finds it.
    host.change(100, |r| r.subscribed = vec![9]);
    assert!(matches!(next_event(&mut sub, "the unsubscribe").await, SubEvent::Down { id: 100, why: DownWhy::MovedOut, .. }));
    // A row with an invalid subscription list is refused by every copy.
    let mut bad = user(200, 1);
    bad.subscribed = vec![5, 5];
    host.add(bad);
    tokio::time::sleep(Duration::from_millis(2 * HEARTBEAT_MS)).await;
    let st = c.copies_agree(10, "the invalid row refused").await;
    assert!(st.iter().all(|s| s.dir.invalid >= 1));
    host.shutdown();
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_silence_a_server_lists_again_and_the_view_matches_every_copy() {
    let c = Cluster::start("sub-silence").await;
    let host = c.host(false).await;
    let ids: Vec<ClientId> = (0..20).map(|i| host.add(user(300 + i, 3))).collect();
    c.copies_agree(20, "twenty users").await;
    let watcher = c.client();
    let sub = watcher.dir_subscribe(zone_filter(3));
    listed_everywhere(&sub).await;
    let lists_before = c.statuses().await[1].dir_lists_sent;

    // Server 2 is silent while users join, move out and leave.
    admin(&c.addrs[1], AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    for i in 0..5 {
        host.add(user(400 + i, 3));
    }
    for id in &ids[..3] {
        host.change(*id, |r| r.zone = 8);
    }
    for id in &ids[3..6] {
        host.leave(*id);
    }
    c.copies_agree(22, "every copy after the silence").await;
    // Server 2 sent the full list again once it was settled, and the view equals every copy's answer.
    c.wait(|st| st.len() == 3 && st[1].dir_lists_sent > lists_before, "server 2 to list again").await;
    let want = answers(&c, Query::InZone(3)).await;
    let mut got = BTreeSet::new();
    for _ in 0..100 {
        got = sub.rows().iter().map(|r| (r.id, r.incarnation, r.version, r.zone)).collect();
        if got == want[0] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(got, want[0]);
    assert!(want.iter().all(|w| *w == want[0]));
    assert_eq!(got.len(), 19, "20 + 5 joined, 3 moved out to zone 8, 3 left");
    host.shutdown();
    c.stop().await;
}

async fn report(client: Client, n: u64) -> RequestId {
    let id = RequestId { client: 7_000, seq: n };
    assert!(matches!(client.request(id, incident(n)).await.unwrap().result, OpResult::Plan { .. }));
    id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_client_gets_the_incidents_that_changed_since_it_left() {
    let c = Cluster::start("changes").await;
    let host = c.host(false).await;
    add_resources(&host, 60);
    c.copies_agree(60, "60 resources").await;
    let client = c.client();
    let seq = AtomicU64::new(1);
    let first = vec![report(client.clone(), 1).await, report(client.clone(), 2).await, report(client.clone(), 3).await];

    // The records reach the log in the background: wait until all three incidents show their plan.
    let mut known = 0;
    for _ in 0..200 {
        let a = client.changes_since(9_000, &seq, 0, &[]).await.unwrap();
        if first.iter().all(|id| a.changes.iter().any(|ch| ch.incident.id == *id && ch.outcome.is_some())) {
            known = a.upto;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(known > 0, "the three incidents and their plans reached the log");

    // The client goes away knowing `known`; two more incidents are reported meanwhile.
    let later = vec![report(client.clone(), 4).await, report(client.clone(), 5).await];
    let mut got = Vec::new();
    for _ in 0..200 {
        let a = client.changes_since(9_000, &seq, known, &[]).await.unwrap();
        assert!(a.upto >= known);
        got = a.changes.iter().filter(|ch| ch.outcome.is_some()).map(|ch| ch.incident.id).collect::<Vec<_>>();
        if later.iter().all(|id| got.contains(id)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(later.iter().all(|id| got.contains(id)), "{got:?}");
    assert!(first.iter().all(|id| !got.contains(id)), "only what changed after it left: {got:?}");

    // Asking for one zone gives only that zone's incidents.
    let zone = (4 * 13 % 256) as ZoneId;
    let a = client.changes_since(9_000, &seq, 0, &[zone]).await.unwrap();
    assert!(!a.changes.is_empty() && a.changes.iter().all(|ch| ch.incident.spec.zone == zone));
    let st = c.statuses().await;
    assert!(st.iter().map(|s| s.changes_answered).sum::<u64>() > 0);
    host.shutdown();
    c.stop().await;
}

/// A client that disappears without unsubscribing (its process dies) loses its subscriptions on every
/// server as soon as its connections close, even when nothing changes (design log D144).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_goes_away_loses_its_subscriptions_without_any_change() {
    use rescuemesh::directory::msg::DirMsg;
    use rescuemesh::net::{encode, read_frame, write_frame};
    use tokio::io::AsyncWriteExt;
    let c = Cluster::start("sub-gone").await;
    let mut streams = Vec::new();
    for a in &c.addrs {
        let mut s = tokio::net::TcpStream::connect(a).await.unwrap();
        write_frame(&mut s, &encode(&Frame::Client(ClientMsg::Dir(DirMsg::Subscribe { sid: 1, filter: zone_filter(3) })))).await.unwrap();
        s.flush().await.unwrap();
        // The server's list arrives: the subscription is in place.
        let bytes = read_frame(&mut s).await.unwrap();
        assert!(matches!(bincode::deserialize::<Frame>(&bytes).unwrap(), Frame::Reply(NodeReply::Dir(DirMsg::Subscribed { sid: 1, .. }))));
        streams.push(s);
    }
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 1), "one subscription on each server").await;
    drop(streams);
    let gone = Instant::now();
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 0), "the subscriptions to end").await;
    assert!(gone.elapsed() < Duration::from_secs(2), "ended after {:?}", gone.elapsed());
    c.stop().await;
}

/// Review of 2026-11-17, problem 1: a client that sends its requests and then closes its side of the
/// connection (a half-close) still gets every answer, as on `a4ed442`. Admin requests take the same
/// reply path as every other request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_half_closes_its_connection_still_gets_every_reply() {
    use rescuemesh::net::{encode, read_frame, write_frame};
    use tokio::io::AsyncWriteExt;
    let c = Cluster::start("half-close").await;
    let mut s = tokio::net::TcpStream::connect(&c.addrs[0]).await.unwrap();
    for _ in 0..50 {
        write_frame(&mut s, &encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)))).await.unwrap();
    }
    s.flush().await.unwrap();
    s.shutdown().await.unwrap();
    let mut got = 0;
    while got < 50 {
        match tokio::time::timeout(Duration::from_secs(3), read_frame(&mut s)).await {
            Ok(Ok(bytes)) => {
                if matches!(bincode::deserialize::<Frame>(&bytes), Ok(Frame::Reply(NodeReply::Admin(_)))) {
                    got += 1;
                }
            }
            _ => break,
        }
    }
    assert_eq!(got, 50, "answers to a client that half-closed");
    c.stop().await;
}

/// Review of 2026-11-17, problem 2: a subscription made while a server is silent reaches that
/// server when its silence ends, as it would after a real failure and reconnect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_made_while_a_server_is_silent_reaches_it_afterwards() {
    let c = Cluster::start("sub-while-silent").await;
    admin(&c.addrs[1], AdminReq::Silence { duration_ms: 1_000 }).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let watcher = c.client();
    let sub = watcher.dir_subscribe(zone_filter(3));
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.dir_settled && s.dir_subscribers == 1), "the subscription on all three servers").await;
    listed_everywhere(&sub).await;
    c.stop().await;
}

/// Review of 2026-11-17, problem 3: a subscription dropped while the client is cut off ends on every
/// server once the client is reconnected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_dropped_while_cut_ends_on_every_server() {
    let c = Cluster::start("unsub-while-cut").await;
    let watcher = c.client();
    let sub = watcher.dir_subscribe(zone_filter(3));
    listed_everywhere(&sub).await;
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 1), "one subscription on each server").await;
    watcher.set_cut(true);
    drop(sub);
    tokio::time::sleep(Duration::from_millis(50)).await;
    watcher.set_cut(false);
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_subscribers == 0), "the subscription to end everywhere").await;
    c.stop().await;
}

/// A client cut off from every server (`Client::set_cut`, design log D144) misses the pushes made
/// meanwhile; when it reconnects, every server lists its subscription again and its view catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_client_catches_up_when_it_reconnects() {
    let c = Cluster::start("sub-cut").await;
    let host = c.host(false).await;
    host.add(user(600, 3));
    c.copies_agree(1, "one user").await;
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(zone_filter(3));
    listed_everywhere(&sub).await;
    while sub.try_recv().is_some() {}

    watcher.set_cut(true);
    for i in 0..3 {
        host.add(user(610 + i, 3));
    }
    host.leave(600);
    c.copies_agree(3, "the changes on every copy").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(sub.try_recv().is_none(), "nothing arrives while cut");
    assert!(watcher.cut_dropped() > 0, "the pushes reached the client and were dropped");
    assert_eq!(sub.rows().len(), 1, "the view still shows the state before the cut");

    watcher.set_cut(false);
    let want = answers(&c, Query::InZone(3)).await;
    let mut got = BTreeSet::new();
    for _ in 0..100 {
        got = sub.rows().iter().map(|r| (r.id, r.incarnation, r.version, r.zone)).collect();
        if got == want[0] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(got, want[0]);
    let mut events = Vec::new();
    while let Some(ev) = sub.try_recv() {
        events.push(ev);
    }
    assert_eq!(events.iter().filter(|e| matches!(e, SubEvent::Up(_))).count(), 3, "{events:?}");
    assert!(events.iter().any(|e| matches!(e, SubEvent::Down { id: 600, why: DownWhy::Gone, .. })), "{events:?}");
    host.shutdown();
    c.stop().await;
}

/// A simulated client that is disconnected (`ClientHost::disconnect`) expires on every copy; when it
/// reconnects it is back with the same key, and a subscriber sees it go and come back (D144).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disconnected_client_expires_and_returns_with_the_same_key() {
    let c = Cluster::start("disconnect").await;
    let host = c.host(false).await;
    let id = host.add(user(700, 3));
    c.copies_agree(1, "one user").await;
    let key = host.row(id).unwrap().key();
    let watcher = c.client();
    let mut sub = watcher.dir_subscribe(zone_filter(3));
    listed_everywhere(&sub).await;
    assert!(matches!(next_event(&mut sub, "the user in the list").await, SubEvent::Up(r) if r.id == 700));

    host.disconnect(id);
    c.copies_agree(0, "the cut-off user expired everywhere").await;
    assert_eq!(next_event(&mut sub, "the expiry").await, SubEvent::Down { id: 700, key, why: DownWhy::Expired });
    host.reconnect(id);
    c.copies_agree(1, "the user back on every copy").await;
    assert!(matches!(next_event(&mut sub, "the return").await, SubEvent::Up(r) if r.key() == key));
    // It is back for good: its heartbeats go on, so after two expiry periods it is still there.
    tokio::time::sleep(Duration::from_millis(2 * EXPIRY_MS)).await;
    c.copies_agree(1, "the user still on every copy").await;
    assert!(sub.try_recv().is_none(), "no second expiry");
    host.shutdown();
    c.stop().await;
}
