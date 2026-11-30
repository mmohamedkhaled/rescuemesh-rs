//! End-to-end tests of claims made offline, conflicts and the Reconciling state (design log D131-D134):
//! three real nodes in directory mode, a resource owner behind its listener, and peers, all over TCP on
//! loopback. These are the demonstration scenario "conflicting claim", checked on all three servers.

use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, ClientId, RefuseReason, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::directory::claim::RoundConfig;
use rescuemesh::peer::claim_log::{claim_or_offline, Claimed, OfflineClaims, TaskEffect};
use rescuemesh::peer::reconcile::{Effect, OfflineClaim, OwnerLinks, ReconcileConfig, Reconciler};
use rescuemesh::types::*;
use rescuemesh::util::now_ms;
use tokio::net::TcpListener;

const HEARTBEAT_MS: u64 = 200;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-claims-{name}-{}", std::process::id()));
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
            cfg.dir_expiry_ms = HEARTBEAT_MS * 3;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait_status(|st| st.iter().filter(|s| s.ready && s.dir_settled && s.working.len() == 3).count() == 3, "all nodes ready").await;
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

    async fn wait_status(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..300 {
            let st = self.statuses().await;
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}\n{:#?}", self.statuses().await);
    }

    /// Every server's view of the Reconciling state.
    async fn views(&self) -> Vec<ReconcileView> {
        let mut v = Vec::new();
        for a in &self.addrs {
            if let Ok(AdminResp::Reconciling(view)) = admin(a, AdminReq::Reconciling).await {
                v.push(view);
            }
        }
        v
    }

    /// Wait until all three servers' views satisfy `cond`.
    async fn wait_views(&self, cond: impl Fn(&ReconcileView) -> bool, what: &str) -> Vec<ReconcileView> {
        for _ in 0..300 {
            let v = self.views().await;
            if v.len() == 3 && v.iter().all(&cond) {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for every server to show: {what}\n{:#?}", self.views().await);
    }

    /// All three replicas at the same index hold the same state.
    async fn same_state(&self) {
        let st = self.wait_status(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.applied == st[0].applied && s.log_backlog == 0), "the log to settle").await;
        assert!(st.iter().all(|s| s.state_hash == st[0].state_hash), "replicas diverged");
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

fn pump_owner(id: ClientId) -> Row {
    let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: 3, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

/// Report an incident and wait for its plan; the request ID is the incident's ID.
async fn incident(client: &Client, id: RequestId, category: Category) -> Plan {
    let spec = IncidentSpec { reporter: id.client, category, zone: 3, severity: 4, created_ms: now_ms(), ttl_ms: 600_000 };
    match client.request(id, ClientOp::SubmitIncident(spec)).await.expect("the incident gets a plan").result {
        OpResult::Plan { plan, .. } => plan,
        other => panic!("not a plan: {other:?}"),
    }
}

/// Send what a reconciler returns to the owner, and feed it every answer that comes back for `ms`.
async fn exchange(rec: &mut Reconciler, links: &mut OwnerLinks, owner_addr: &str, msgs: Vec<ClaimMsg>, ms: u64) -> Vec<ClaimMsg> {
    let addr = owner_addr.to_string();
    links.send_all(msgs, |_| Some(addr.clone())).await;
    let mut answers = Vec::new();
    let until = tokio::time::Instant::now() + Duration::from_millis(ms);
    while let Ok(Some(m)) = tokio::time::timeout_at(until, links.answers.recv()).await {
        rec.on_answer(&m, now_ms());
        answers.push(m);
    }
    answers
}

/// The scenario of the project text: two peers claim the same pump while cut off, both act on it, and
/// reconnect. The first to reach the owner keeps it; the second is told it lost, and the pump is
/// `Reconciling` on all three servers, with the two incidents involved, until the loser has undone what
/// it did. Then everything goes back, and the three replicas agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicting_claim_is_reconciling_on_every_server_until_the_loser_withdraws() {
    let cluster = Cluster::start("resource").await;
    let host = ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap();
    host.add(pump_owner(40));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 1), "every copy to hold the pump's owner").await;

    // Two incidents, reported while everyone is online; their plans are recorded in the log.
    let users = cluster.client();
    let (r7, r9) = (RequestId { client: 7, seq: 1 }, RequestId { client: 9, seq: 1 });
    incident(&users, r7, Category::Medical).await;
    incident(&users, r9, Category::Medical).await;
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 2), "both plans recorded").await;

    // Both peers saw the pump free, then lost their connection, claimed it and sent a responder.
    let seen = host.row(40).unwrap();
    let seen = (seen.incarnation, seen.version);
    let claim = |request: RequestId| OfflineClaim { item: pump, request, seen, made_ms: now_ms(), lease_ms: 30_000, acted: true };
    let (mut p7, mut p9) = (Reconciler::new(Claimer::Client(7), ReconcileConfig::default()), Reconciler::new(Claimer::Client(9), ReconcileConfig::default()));
    let (mut l7, mut l9) = (OwnerLinks::new(), OwnerLinks::new());
    p7.claim_offline(claim(r7), now_ms());
    p9.claim_offline(claim(r9), now_ms());
    assert!(p7.is_speculative(pump) && p9.is_speculative(pump), "shown as speculative while offline");

    // Peer 7 reconnects first and keeps the pump.
    let out = p7.on_reconnect(Vec::new(), now_ms());
    exchange(&mut p7, &mut l7, host.addr(), out, 300).await;
    assert_eq!(p7.take_effects(), vec![Effect::Confirmed(pump)]);
    assert!(!p7.is_speculative(pump));

    // Peer 9 reconnects: it lost after acting, so it must undo, and the pump is Reconciling everywhere.
    let out = p9.on_reconnect(Vec::new(), now_ms());
    let answers = exchange(&mut p9, &mut l9, host.addr(), out, 300).await;
    assert!(matches!(answers[0], ClaimMsg::Refused { reason: RefuseReason::Contested, .. }), "{answers:?}");
    assert_eq!(p9.take_effects(), vec![Effect::Undo(pump)]);
    let holder = Party { request: r7, claimer: Claimer::Client(7) };
    let loser = Party { request: r9, claimer: Claimer::Client(9) };
    let views = cluster
        .wait_views(|v| v.open.len() == 1 && v.open[0].item == Contested::Resource(pump) && v.open[0].holder == holder && v.open[0].losers == vec![loser], "the pump Reconciling, held by peer 7, lost by peer 9")
        .await;
    for v in &views {
        assert_eq!(v.incidents, vec![r7, r9], "both incidents show Reconciling");
    }
    let st = cluster.statuses().await;
    assert!(st.iter().all(|s| s.reconciling_open == 1 && s.reconciling_incidents == 2));
    assert!(host.contest(pump).is_some());
    assert_eq!(host.pending_reports(), 0, "the owner's report is in the log");

    // Anyone else is refused while it lasts.
    let mut p3 = Reconciler::new(Claimer::Client(3), ReconcileConfig::default());
    let mut l3 = OwnerLinks::new();
    p3.claim_offline(OfflineClaim { item: pump, request: RequestId { client: 3, seq: 1 }, seen, made_ms: now_ms(), lease_ms: 30_000, acted: false }, now_ms());
    let out = p3.on_reconnect(Vec::new(), now_ms());
    exchange(&mut p3, &mut l3, host.addr(), out, 300).await;
    assert_eq!(p3.take_effects(), vec![Effect::Lost(pump)]);

    // Peer 9 recalls its responder and withdraws: the contest closes on every server.
    let w = p9.undone(pump, now_ms()).unwrap();
    exchange(&mut p9, &mut l9, host.addr(), vec![w], 100).await;
    let views = cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "no contest left").await;
    assert!(views.iter().all(|v| (v.opened, v.closed) == (1, 1)));
    assert!(host.contest(pump).is_none());
    let s = host.conflict_stats();
    assert_eq!((s.spec_granted, s.contests_opened, s.closed_withdrawn, s.spec_stale), (1, 1, 1, 1));
    cluster.wait_status(|st| st.iter().all(|s| s.reconciling_open == 0 && s.reconciling_incidents == 0), "statuses back").await;
    cluster.same_state().await;
    drop(host);
    cluster.stop().await;
}

/// Response tasks are decided by the log. Volunteer 1 takes the task online; volunteer 2 asks without
/// having acted and is refused; volunteer 3 took it while offline and acted: the task and its incident
/// are Reconciling on all three servers until volunteer 3 withdraws.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicting_task_claim_is_reconciling_until_the_loser_withdraws() {
    let cluster = Cluster::start("task").await;
    let users = cluster.client();
    let r = RequestId { client: 5, seq: 1 };
    let plan = incident(&users, r, Category::Flooding).await;
    assert!(!plan.actions.is_empty(), "a plan has actions to volunteer for");
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 1), "the plan recorded").await;
    let task = TaskRef { incident: r, index: 0 };
    let ask = |client: u64, acted: bool| {
        let users = users.clone();
        async move {
            match users.request(RequestId { client, seq: 100 }, ClientOp::ClaimTask { task, claimer: client, acted }).await.unwrap().result {
                OpResult::Task { outcome, holder } => (outcome, holder),
                other => panic!("{other:?}"),
            }
        }
    };
    let (first, holder) = ask(1, false).await;
    assert_eq!(first, TaskOutcome::Granted);
    let holder = holder.unwrap();
    assert_eq!(ask(1, false).await.0, TaskOutcome::Granted, "a retry gets the same answer");
    assert_eq!(ask(2, false).await.0, TaskOutcome::Refused);
    assert_eq!(ask(3, true).await.0, TaskOutcome::Contested);
    let views = cluster.wait_views(|v| v.open.len() == 1 && v.incidents == vec![r], "the task and its incident Reconciling").await;
    assert_eq!(views[0].open[0].item, Contested::Task(task));
    assert_eq!(views[0].open[0].holder, holder);
    // Volunteer 3 withdraws.
    let released = users.request(RequestId { client: 3, seq: 101 }, ClientOp::ReleaseTask { task, claimer: 3, claim: RequestId { client: 3, seq: 100 } }).await.unwrap().result;
    assert!(matches!(released, OpResult::Task { outcome: TaskOutcome::Released, .. }), "{released:?}");
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty() && v.tasks_held == 1, "the contest closed, volunteer 1 still holds the task").await;
    assert_eq!(ask(3, true).await.0, TaskOutcome::Refused, "a late copy of the withdrawn claim does not reopen it");
    cluster.same_state().await;
    cluster.stop().await;
}

/// The owner reports a contest while one server is silent: the other two record it, and the silent one
/// shows it once it has caught up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_made_while_a_server_is_silent_reaches_it_after_its_return() {
    let cluster = Cluster::start("silent").await;
    let host = ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap();
    host.add(pump_owner(40));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 1), "every copy to hold the pump's owner").await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let _ = admin(&cluster.addrs[0], AdminReq::Silence { duration_ms: 3_000 }).await;
    let (mut p7, mut p9) = (Reconciler::new(Claimer::Client(7), ReconcileConfig::default()), Reconciler::new(Claimer::Client(9), ReconcileConfig::default()));
    let (mut l7, mut l9) = (OwnerLinks::new(), OwnerLinks::new());
    for (p, l, c) in [(&mut p7, &mut l7, 7u64), (&mut p9, &mut l9, 9u64)] {
        p.claim_offline(OfflineClaim { item: pump, request: RequestId { client: c, seq: 1 }, seen, made_ms: now_ms(), lease_ms: 30_000, acted: true }, now_ms());
        let out = p.on_reconnect(Vec::new(), now_ms());
        exchange(p, l, host.addr(), out, 300).await;
    }
    // Recorded by the two servers that are not silent.
    for _ in 0..100 {
        if host.pending_reports() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(host.pending_reports(), 0, "two servers are a majority: the report is recorded");
    // The silent one returns, catches up, and shows the contest too.
    cluster.wait_views(|v| v.open.len() == 1, "the contest on all three, the returned server included").await;
    cluster.same_state().await;
    drop(host);
    cluster.stop().await;
}

/// Send what a peer's claims return to the owner, and feed it every answer that comes back for `ms`.
async fn exchange_logged(p: &mut OfflineClaims, links: &mut OwnerLinks, owner_addr: &str, msgs: Vec<ClaimMsg>, ms: u64) -> Vec<ClaimMsg> {
    let addr = owner_addr.to_string();
    links.send_all(msgs, |_| Some(addr.clone())).await;
    let mut answers = Vec::new();
    let until = tokio::time::Instant::now() + Duration::from_millis(ms);
    while let Ok(Some(m)) = tokio::time::timeout_at(until, links.answers.recv()).await {
        p.on_answer(&m, now_ms());
        answers.push(m);
    }
    answers
}

/// The whole path of one peer, with its claims on disk (design log D139). Peer 9 claims the pump online
/// (`DirectClaim`). Peer 7 cannot reach the owner, so `claim_or_offline` records its claim as made
/// offline; it acts on it, and its process restarts. After the restart the claim and the action are
/// still there; on reconnect it loses to peer 9, the pump is Reconciling on all three servers, and the
/// withdrawal closes it. Then a task claimed offline and started goes to the servers on reconnect, is
/// contested, and is withdrawn. Nothing is left in the peer's log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_cannot_reach_the_owner_claims_offline_keeps_it_across_a_restart_and_reconciles() {
    let cluster = Cluster::start("logged").await;
    let host = ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap();
    host.add(pump_owner(40));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 1), "every copy to hold the pump's owner").await;
    let users = cluster.client();
    let (r7, r9) = (RequestId { client: 7, seq: 1 }, RequestId { client: 9, seq: 1 });
    // Medical incidents: their plans do not take the pump.
    let plan = incident(&users, r7, Category::Medical).await;
    incident(&users, r9, Category::Medical).await;
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 2), "both plans recorded").await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let dir = std::env::temp_dir().join(format!("rescuemesh-claims-peer7-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let fast = RoundConfig { retry_ms: 50, tries: 3 };

    // Peer 9 reaches the owner: an ordinary claim.
    let dir9 = dir.with_extension("9");
    let _ = std::fs::remove_dir_all(&dir9);
    let mut p9 = OfflineClaims::open(&dir9, 9, ReconcileConfig::default(), now_ms()).unwrap();
    let online = claim_or_offline(&mut p9, pump, host.addr(), seen, r9, 30_000, fast.clone()).await.unwrap();
    assert!(matches!(online, Claimed::Held(_)), "peer 9 holds it online");
    assert!(p9.log().claims().is_empty(), "an online claim is not speculative");

    // Peer 7 cannot reach the owner (a dead address): the claim is made offline, on disk.
    let mut p7 = OfflineClaims::open(&dir, 7, ReconcileConfig::default(), now_ms()).unwrap();
    let offline = claim_or_offline(&mut p7, pump, "127.0.0.1:1", seen, r7, 30_000, fast).await.unwrap();
    assert!(matches!(offline, Claimed::Offline));
    assert!(p7.reconciler().is_speculative(pump));
    assert!(p7.act(pump).unwrap(), "it sends a responder");

    // The process restarts: the claim and the action are still there.
    drop(p7);
    let mut p7 = OfflineClaims::open(&dir, 7, ReconcileConfig::default(), now_ms()).unwrap();
    assert!(p7.reconciler().is_speculative(pump) && p7.reconciler().acting(pump, now_ms()));

    // Reconnect: it lost after acting, so the pump is Reconciling everywhere, both incidents with it.
    let mut links = OwnerLinks::new();
    let out = p7.on_reconnect(now_ms()).to_owners;
    let answers = exchange_logged(&mut p7, &mut links, host.addr(), out, 300).await;
    assert!(matches!(answers[0], ClaimMsg::Refused { reason: RefuseReason::Contested, .. }), "{answers:?}");
    assert_eq!(p7.take_effects().unwrap(), vec![Effect::Undo(pump)]);
    let holder = Party { request: r9, claimer: Claimer::Client(9) };
    let views = cluster.wait_views(|v| v.open.len() == 1 && v.open[0].holder == holder, "the pump Reconciling, held by peer 9").await;
    assert_eq!(views[0].incidents, vec![r7, r9]);

    // Peer 7 recalls its responder and withdraws.
    let w = p7.undone(pump, now_ms()).unwrap();
    exchange_logged(&mut p7, &mut links, host.addr(), vec![w], 100).await;
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "no contest left").await;

    // A task of peer 7's incident: volunteer 1 takes it online; peer 7 had claimed it offline and
    // started, so on reconnect it is contested, and withdrawn.
    assert!(!plan.actions.is_empty());
    let task = TaskRef { incident: r7, index: 0 };
    let first = users.request(RequestId { client: 1, seq: 100 }, ClientOp::ClaimTask { task, claimer: 1, acted: false }).await.unwrap().result;
    assert!(matches!(first, OpResult::Task { outcome: TaskOutcome::Granted, .. }), "{first:?}");
    assert!(p7.claim_task(task, RequestId { client: 7, seq: 2 }, (0, 0), 30_000, now_ms()).unwrap());
    assert!(p7.act_task(task).unwrap());
    let r = p7.on_reconnect(now_ms());
    assert!(r.to_owners.is_empty(), "the pump's claim is settled");
    let (id, op) = r.to_servers.into_iter().next().unwrap();
    let answer = users.request(id, op).await.unwrap().result;
    assert_eq!(p7.on_task_answer(task, &answer).unwrap(), Some(TaskEffect::Undo(task)));
    cluster.wait_views(|v| v.open.len() == 1 && v.open[0].item == Contested::Task(task), "the task Reconciling").await;
    let (id, op) = p7.task_undone(task).unwrap();
    let answer = users.request(id, op).await.unwrap().result;
    assert_eq!(p7.on_task_answer(task, &answer).unwrap(), None);
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "the task contest closed").await;

    // The pump's claim leaves the log once its withdrawal has been sent enough times.
    for _ in 0..50 {
        p7.tick(now_ms()).unwrap();
        if p7.log().claims().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(p7.log().claims().is_empty(), "nothing left in the peer's log: {:?}", p7.log().claims());
    cluster.same_state().await;
    drop((p7, p9, host));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir9);
    cluster.stop().await;
}

/// A volunteer claims a task the moment its plan arrives, before the log has recorded the plan (found by
/// running the demonstration, design log D139). The answer must agree with the log: granted and held, on
/// every server. Repeated on several incidents, since it is a race.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_claimed_as_soon_as_its_plan_arrives_is_answered_as_the_log_decides() {
    let cluster = Cluster::start("early-task").await;
    let users = cluster.client();
    for i in 0..5u64 {
        let r = RequestId { client: 50 + i, seq: 1 };
        let plan = incident(&users, r, Category::Flooding).await;
        assert!(!plan.actions.is_empty());
        let task = TaskRef { incident: r, index: 0 };
        let volunteer = 80 + i;
        let answer = users.request(RequestId { client: volunteer, seq: 1 }, ClientOp::ClaimTask { task, claimer: volunteer, acted: false }).await.unwrap().result;
        let OpResult::Task { outcome, holder } = answer else { panic!("{answer:?}") };
        assert_eq!(outcome, TaskOutcome::Granted, "incident {i}: the claim waits for the plan instead of finding no task");
        assert_eq!(holder, Some(Party { request: RequestId { client: volunteer, seq: 1 }, claimer: Claimer::Client(volunteer) }));
    }
    cluster.wait_views(|v| v.tasks_held == 5 && v.open.is_empty(), "five tasks held, each by the volunteer told so").await;
    cluster.same_state().await;
    cluster.stop().await;
}
