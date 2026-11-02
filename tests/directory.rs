//! End-to-end tests of the directory and of resource-decided claims (design log D77-D82): three
//! real nodes in directory mode, and simulated clients behind one listener, all over TCP on loopback.
//! The directory runs at a tenth of its default timers (heartbeat 200 ms, expiry 600 ms).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, dir_query_at, status, Client, ClientConfig};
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
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(kind), addr: String::new(), resources: vec![item] }
}

fn user(id: ClientId, zone: ZoneId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::bit(12), addr: String::new(), resources: Vec::new() }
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
