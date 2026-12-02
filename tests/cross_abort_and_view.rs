//! Cross-test of student 6's D92 fallback (presumed abort, D150) and incident view (D151), from student
//! 5's side: server faults, presence and "changes since" (the work plan's ring: student 5 tests student
//! 6). Written by student 4 in that slot, on 2026-12-02, at the team's request; design log D139. Three
//! real nodes in directory mode, resource owners behind one listener, over TCP on loopback.
//!
//! What it tries to break:
//! 1. a client gets a plan and never takes it, and the plan's worker goes silent before it can give the
//!    plan up: the client's retry must still end with exactly one plan recorded, the same on every server,
//!    and the abandoned plan's resources must not stay held for it;
//! 2. the incident view fed with the real `changes_since` answers of each server separately, one of them
//!    silenced while incidents were reported and caught up since, plus a stale answer, in different
//!    orders, repeated, and as cloud, peer and held updates: the view must be the same every time, and
//!    hold every incident at its newest version.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClientId, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::state::{IncidentView, Source};
use rescuemesh::types::*;
use rescuemesh::util::now_ms;
use tokio::net::TcpListener;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;
const TAKE_TIMEOUT_MS: u64 = 1_000;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-cross-d92-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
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
            cfg.take_timeout_ms = TAKE_TIMEOUT_MS;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready && s.dir_settled && s.working.len() == 3).count() == 3, "all nodes ready, each counting all three").await;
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
        for _ in 0..400 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    fn client(&self, addrs: &[String]) -> Client {
        Client::connect(addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    async fn resources(&self, n: u64) -> ClientHost {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: true };
        let host = ClientHost::start("127.0.0.1:0", None, self.client(&self.addrs), cfg).await.unwrap();
        for i in 0..n {
            let kind = ResourceKind::ALL[(i % 10) as usize];
            let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
            host.add(Row { id: 1_000 + i, incarnation: 1, version: 1, role: Role::Resource, zone: (i * 7 % 256) as ZoneId, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] });
        }
        self.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_settled && s.dir_rows == n && s.dir_hash == st[0].dir_hash), "every copy to hold the resources").await;
        host
    }

    /// Every server caught up to the same slot with nothing pending and nothing open; the replicas agree.
    async fn settled(&self) -> Vec<NodeStatus> {
        let st = self
            .wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready && s.applied == st[0].applied && s.log_backlog == 0 && s.requests_open == 0), "the log to settle")
            .await;
        assert!(st.iter().all(|s| s.state_hash == st[0].state_hash), "replicas diverged: {st:#?}");
        st
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn spec(seq: u64, zone: ZoneId) -> IncidentSpec {
    IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone, severity: 1 + (seq % 5) as u8, created_ms: now_ms(), ttl_ms: 600_000 }
}

fn plan_hash(plan: &Plan) -> u64 {
    rescuemesh::util::fnv64(&bincode::serialize(plan).unwrap())
}

/// 1. Twice: a client gets a plan and never sends `Take`; the plan's worker is silenced at once, so it
/// cannot give the plan up in time. The client retries. Exactly one plan is recorded for the request,
/// the same one on all three servers and the one the client took; the abandoned plan's resources are
/// not held for it; the replicas agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_whose_worker_goes_silent_before_its_abort_ends_with_exactly_one_plan_everywhere() {
    let c = Cluster::start("silent-worker").await;
    let host = c.resources(40).await;
    let client = c.client(&c.addrs);
    for seq in 1..=2u64 {
        let id = RequestId { client: 9_301, seq };
        let OpResult::Plan { plan, worker, attempt } = client.request_without_take(id, ClientOp::SubmitIncident(spec(seq, (seq * 13) as ZoneId))).await.expect("answered").result else {
            panic!("not a plan")
        };
        // The worker goes silent before its take timeout: it cannot give the plan up now.
        admin(&c.addrs[worker as usize - 1], AdminReq::Silence { duration_ms: 3 * TAKE_TIMEOUT_MS }).await.unwrap();
        let reply = client.request(id, ClientOp::SubmitIncident(spec(seq, (seq * 13) as ZoneId))).await.expect("the retry is answered");
        let OpResult::Plan { plan: taken, worker: w2, attempt: a2 } = reply.result else { panic!("not a plan") };
        assert!(a2 > attempt || (w2, a2) == (worker, attempt), "{id}: the retry got ({w2}, {a2}) after ({worker}, {attempt})");
        c.settled().await;
        for (n, a) in c.addrs.iter().enumerate() {
            let Ok(AdminResp::Confirmed(rows)) = admin(a, AdminReq::Confirmed).await else { panic!("node {} gave no records", n + 1) };
            let mine: Vec<&ConfirmedRow> = rows.iter().filter(|r| r.request == id).collect();
            assert_eq!(mine.len(), 1, "node {}: exactly one plan recorded for {id}: {mine:?}", n + 1);
            assert_eq!((mine[0].worker, mine[0].attempt, mine[0].plan_hash), (w2, a2, plan_hash(&taken)), "node {} records another plan than the one taken", n + 1);
        }
        // The abandoned plan's resources: not held for it once its claims are released or their leases end.
        if (w2, a2) != (worker, attempt) {
            let deadline = Instant::now() + Duration::from_millis(3 * TAKE_TIMEOUT_MS + 2 * SharedConfig::default().lease_ms + 2_000);
            for it in &plan.items {
                let item = ResourceRef { owner: it.resource, item: 0 };
                loop {
                    let stale = host.holder(item).is_some_and(|(r, a)| r == id && a == attempt);
                    if !stale {
                        break;
                    }
                    assert!(Instant::now() < deadline, "{id}: {item:?} still held for the abandoned attempt {attempt}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
    host.shutdown();
    c.stop().await;
}

/// 2. The incident view built from the real `changes_since` answers of each server read on its own,
/// after server 3 was silent while some incidents were reported, plus an answer read before the last
/// ones: in any order, repeated, from any source, the view is the same and holds every incident at the
/// newest version any server gave.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_incident_view_from_every_servers_changes_since_is_the_same_in_any_order() {
    let c = Cluster::start("view").await;
    let _host = c.resources(40).await;
    let reporter = c.client(&c.addrs);
    const ZONE: ZoneId = 3;
    // Incident 1 is a medical one: its plan has an action volunteers can claim.
    let report = |seq: u64| {
        let reporter = reporter.clone();
        async move {
            let id = RequestId { client: 9_401, seq };
            let s = if seq == 1 { IncidentSpec { category: Category::Medical, ..spec(seq, ZONE) } } else { spec(seq, ZONE) };
            let OpResult::Plan { plan, .. } = reporter.request(id, ClientOp::SubmitIncident(s)).await.unwrap().result else { panic!("not a plan") };
            (id, plan)
        }
    };
    let mut ids = Vec::new();
    let mut first_plan = Plan::default();
    for seq in 1..=6 {
        let (id, plan) = report(seq).await;
        if seq == 1 {
            first_plan = plan;
        }
        ids.push(id);
    }
    assert!(!first_plan.actions.is_empty());
    c.settled().await;
    let read = |n: usize, client: ClientId| {
        let only = c.client(&c.addrs[n..n + 1]);
        async move {
            let seq = AtomicU64::new(1);
            only.changes_since(client, &seq, 0, &[ZONE]).await.expect("a settled copy answers")
        }
    };
    let stale = read(0, 94_000).await;
    // After that read, incident 1 changes twice more: a task of it is contested (Reconciling, D133) and
    // the contest closes. So the stale answer holds an older version of it than the servers do now.
    let task = TaskRef { incident: ids[0], index: 0 };
    let ask = |client: u64, acted: bool| ClientOp::ClaimTask { task, claimer: client, acted };
    assert!(matches!(reporter.request(RequestId { client: 95_001, seq: 1 }, ask(95_001, false)).await.unwrap().result, OpResult::Task { outcome: TaskOutcome::Granted, .. }));
    assert!(matches!(reporter.request(RequestId { client: 95_002, seq: 1 }, ask(95_002, true)).await.unwrap().result, OpResult::Task { outcome: TaskOutcome::Contested, .. }));
    let release = ClientOp::ReleaseTask { task, claimer: 95_002, claim: RequestId { client: 95_002, seq: 1 } };
    assert!(matches!(reporter.request(RequestId { client: 95_002, seq: 2 }, release).await.unwrap().result, OpResult::Task { outcome: TaskOutcome::Released, .. }));
    // Server 3 is silent while four more are reported; it catches up afterwards.
    admin(&c.addrs[2], AdminReq::Silence { duration_ms: 1_500 }).await.unwrap();
    for seq in 7..=10 {
        ids.push(report(seq).await.0);
    }
    c.settled().await;
    let answers = [read(0, 94_001).await, read(1, 94_002).await, read(2, 94_003).await];
    for (n, a) in answers.iter().enumerate() {
        let listed: Vec<RequestId> = a.changes.iter().map(|ch| ch.incident.id).collect();
        assert!(ids.iter().all(|id| listed.contains(id)), "server {}'s changes_since misses some of {ids:?}: {listed:?}", n + 1);
    }
    let older = stale.changes.iter().find(|ch| ch.incident.id == ids[0]).map(|ch| ch.changed_at).expect("the stale answer lists incident 1");
    let newer = answers[0].changes.iter().find(|ch| ch.incident.id == ids[0]).map(|ch| ch.changed_at).unwrap();
    assert!(older < newer, "incident 1 changed after the stale read: {older} then {newer}");
    let newest: BTreeMap<RequestId, Index> = answers.iter().flat_map(|a| a.changes.iter()).fold(BTreeMap::new(), |mut m, ch| {
        let v = m.entry(ch.incident.id).or_insert(0);
        *v = (*v).max(ch.changed_at);
        m
    });

    let now = now_ms();
    let build = |order: &[usize], reverse: bool, extra: bool| {
        let mut v = IncidentView::new();
        for &n in order {
            let mut list = answers[n].changes.clone();
            if reverse {
                list.reverse();
            }
            for ch in &list {
                v.apply(ch, Source::Cloud, now);
                if extra {
                    v.apply(ch, Source::Peer(8), now);
                    v.apply(ch, Source::Held, now);
                }
            }
        }
        if extra {
            for ch in &stale.changes {
                v.apply(ch, Source::Peer(9), now);
            }
        }
        v
    };
    let views = [build(&[0, 1, 2], false, false), build(&[2, 1, 0], true, false), build(&[1, 2, 0, 1], false, true), build(&[2, 2, 0], true, true)];
    let digest = views[0].digest();
    for (i, v) in views.iter().enumerate() {
        assert_eq!(v.digest(), digest, "view {i} differs");
        assert_eq!(v.len(), newest.len(), "view {i} holds {} incidents, the servers {}", v.len(), newest.len());
        for (id, version) in &newest {
            assert_eq!(v.version(*id), *version, "view {i}: {id} not at the newest version");
        }
    }
    assert_eq!(views[0].speculative(), 0, "every incident here is confirmed by the cloud");
    c.stop().await;
}
