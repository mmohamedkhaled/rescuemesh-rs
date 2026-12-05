//! End-to-end tests of claims made offline, conflicts and the Reconciling state (design log D131-D134):
//! three real nodes in directory mode, a resource owner behind its listener, and peers, all over TCP on
//! loopback. These are the demonstration scenario "conflicting claim", checked on all three servers.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, ClientId, RefuseReason, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::net::DirectClaim;
use rescuemesh::peer::offline::{reconnect, AllNew, ClaimOutcome, FileStore, HostRegistrar, KeepOutbox, OfflineClient, ReconnectConfig, Settle, SpecAction, Wiring};
use rescuemesh::peer::reconcile::{claim_or_offline, Claimed, Effect, LiveReconciler, OfflineClaim, OwnerLinks, ReconcileConfig, Reconciler};
use rescuemesh::peer::replace::{replace_lost, ReplaceConfig, Replaced};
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

fn user(id: ClientId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone: 3, caps: Caps::bit(12), addr: String::new(), resources: Vec::new(), subscribed: vec![] }
}

/// The whole path of one peer, student 3's offline client and student 4's reconciliation together
/// (design log D139). Peer 9 claims the pump online. Peer 7 is offline: `claim_or_offline` cannot reach
/// the owner, so the claim goes into the offline log; the peer acts on it, and its process restarts.
/// After the restart the claim and the action are still there. On reconnect, the offline client's five
/// steps hand the claim to `LiveReconciler`: it lost after acting, so the pump and both incidents are
/// Reconciling on all three servers, and the offline log records the claim as `Reconciling`. The peer
/// undoes and withdraws, and the contest closes. Then the same for a response task, decided by the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_peer_claims_restarts_reconnects_and_reconciles_through_its_offline_log() {
    let cluster = Cluster::start("offline-log").await;
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap());
    host.add(pump_owner(40));
    host.add(user(7));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 2), "every copy to hold the owner and the peer").await;
    let users = cluster.client();
    let (r7, r9) = (RequestId { client: 7, seq: 1 }, RequestId { client: 9, seq: 1 });
    let plan = incident(&users, r7, Category::Medical).await;
    incident(&users, r9, Category::Medical).await;
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 2), "both plans recorded").await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let dir = std::env::temp_dir().join(format!("rescuemesh-claims-offline7-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = ReconnectConfig { retry_ms: 200, holder_timeout_ms: 1_000, send_timeout_ms: 5_000 };
    let open = || OfflineClient::open(7, 7_000, FileStore::open(&dir, true).unwrap(), cfg).unwrap();

    // Peer 9 reaches the owner: an ordinary claim.
    let online = DirectClaim::run(9, r9, 1, &[(pump, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(online.round.state(), RoundState::Held);

    // Peer 7 is offline and cannot reach the owner: the claim goes into its offline log, then it acts.
    let mut p7 = open();
    p7.go_offline(now_ms()).unwrap();
    let fast = RoundConfig { retry_ms: 50, tries: 3 };
    let Claimed::Offline { seq } = claim_or_offline(&mut p7, pump, "127.0.0.1:1", seen, r7, 30_000, fast).await.unwrap() else { panic!("not recorded offline") };
    assert!(p7.act(seq).unwrap(), "it sends a responder");
    assert_eq!(p7.speculative().len(), 1, "labelled speculative");

    // The process restarts: the claim and the action are still there.
    drop(p7);
    let mut p7 = open();
    assert!(matches!(&p7.log().get(seq).unwrap().action, SpecAction::Claim(c) if c.acted && c.request == r7));

    // Reconnect: the five steps, the last handing the claim to reconciliation.
    let w = Wiring {
        cloud: cluster.client(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), 7, cluster.addrs.clone())),
        holders: Vec::new(),
        zones: vec![3],
        changes_client: 7_100,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    };
    let owner_addr = host.addr().to_string();
    let mut live = LiveReconciler::new(7, cluster.client(), Box::new(move |id| (id == 40).then(|| owner_addr.clone())), ReconcileConfig::default());
    let (mut view, mut out) = (AllNew::default(), KeepOutbox::default());
    let r = reconnect(&mut p7, &w, &mut live, &mut view, &mut out).await.unwrap();
    assert_eq!((r.claims, r.claims_reconciling, r.claims_unanswered), (1, 1, 0), "{r:?}");
    assert_eq!(p7.log().get(seq).unwrap().settled, Some(Settle::Claim(ClaimOutcome::Reconciling)));
    let holder = Party { request: r9, claimer: Claimer::Client(9) };
    let views = cluster.wait_views(|v| v.open.len() == 1 && v.open[0].holder == holder, "the pump Reconciling, held by peer 9").await;
    assert_eq!(views[0].incidents, vec![r7, r9]);

    // Peer 7 recalls its responder and withdraws.
    assert!(live.undone(pump).await);
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "no contest left").await;

    // A task of peer 7's incident: volunteer 1 takes it online; peer 7 had claimed it offline and
    // started, so on reconnect it is contested, and withdrawn.
    assert!(!plan.actions.is_empty());
    let task = TaskRef { incident: r7, index: 0 };
    let first = users.request(RequestId { client: 1, seq: 100 }, ClientOp::ClaimTask { task, claimer: 1, acted: false }).await.unwrap().result;
    assert!(matches!(first, OpResult::Task { outcome: TaskOutcome::Granted, .. }), "{first:?}");
    p7.go_offline(now_ms()).unwrap();
    let tseq = p7.claim_task(task, RequestId { client: 7, seq: 2 }, 30_000, now_ms()).unwrap();
    assert!(p7.act(tseq).unwrap());
    let r = reconnect(&mut p7, &w, &mut live, &mut view, &mut out).await.unwrap();
    assert_eq!((r.claims, r.claims_reconciling), (1, 1), "{r:?}");
    cluster.wait_views(|v| v.open.len() == 1 && v.open[0].item == Contested::Task(task), "the task Reconciling").await;
    assert!(live.task_undone(task).await);
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "the task contest closed").await;
    assert!(p7.speculative().is_empty(), "nothing speculative left");
    cluster.same_state().await;
    drop((p7, host));
    let _ = std::fs::remove_dir_all(&dir);
    cluster.stop().await;
}

/// A volunteer claims a task before the log has recorded its plan (found by running the demonstration,
/// design log D139): here the claim is sent together with the incident's report, so it always reaches
/// the servers first, as one from a volunteer who heard of the plan from a peer would. A server holds it
/// until its copy of the log has the plan, so the answer is the log's real one: granted, and held by that
/// volunteer on every server. Without the wait the log would answer that there is no such task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_claimed_before_its_plan_is_recorded_waits_for_the_plan_and_is_granted() {
    let cluster = Cluster::start("early-task").await;
    let users = cluster.client();
    for i in 0..3u64 {
        let r = RequestId { client: 50 + i, seq: 1 };
        let task = TaskRef { incident: r, index: 0 };
        let volunteer = 80 + i;
        let report = {
            let users = users.clone();
            tokio::spawn(async move { incident(&users, r, Category::Flooding).await })
        };
        let answer = users.request(RequestId { client: volunteer, seq: 1 }, ClientOp::ClaimTask { task, claimer: volunteer, acted: false }).await.unwrap().result;
        assert!(!report.await.unwrap().actions.is_empty());
        let OpResult::Task { outcome, holder } = answer else { panic!("{answer:?}") };
        assert_eq!(outcome, TaskOutcome::Granted, "incident {i}: the claim waits for the plan instead of finding no task");
        assert_eq!(holder, Some(Party { request: RequestId { client: volunteer, seq: 1 }, claimer: Claimer::Client(volunteer) }));
    }
    cluster.wait_views(|v| v.tasks_held == 3 && v.open.is_empty(), "three tasks held, each by the volunteer told so").await;
    cluster.same_state().await;
    cluster.stop().await;
}

/// Found by student 3's cross-test (design log D139): a peer that lost a contest and restarted before
/// undoing could not withdraw, because the contest was only in the memory of the process that ended,
/// so the pump stayed Reconciling for the loser's whole lease. The offline log keeps the claim, so the
/// restarted peer withdraws from it (`OfflineClient::reconciling`, `LiveReconciler::undone_logged`), and
/// the contest closes at the undo, long before the 300 s lease. Then the same for a response task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loser_that_restarts_before_undoing_withdraws_from_its_offline_log() {
    let cluster = Cluster::start("restart-undo").await;
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap());
    host.add(pump_owner(40));
    host.add(user(7));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 2), "every copy to hold the owner and the peer").await;
    let users = cluster.client();
    let (r7, r9) = (RequestId { client: 7, seq: 1 }, RequestId { client: 9, seq: 1 });
    incident(&users, r7, Category::Medical).await;
    incident(&users, r9, Category::Medical).await;
    // Medical: its plan has actions to volunteer for, and does not take the pump.
    let plan = incident(&users, RequestId { client: 5, seq: 1 }, Category::Medical).await;
    assert!(!plan.actions.is_empty());
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 3), "the plans recorded").await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let online = DirectClaim::run(9, r9, 1, &[(pump, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(online.round.state(), RoundState::Held, "peer 9 holds the pump");
    let task = TaskRef { incident: RequestId { client: 5, seq: 1 }, index: 0 };
    let first = users.request(RequestId { client: 1, seq: 100 }, ClientOp::ClaimTask { task, claimer: 1, acted: false }).await.unwrap().result;
    assert!(matches!(first, OpResult::Task { outcome: TaskOutcome::Granted, .. }), "volunteer 1 holds the task");

    // Peer 7 claims both offline with a 300 s lease, acts on both, reconnects, and loses both.
    let dir = std::env::temp_dir().join(format!("rescuemesh-claims-restart7-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = ReconnectConfig { retry_ms: 200, holder_timeout_ms: 1_000, send_timeout_ms: 5_000 };
    let open = || OfflineClient::open(7, 7_000, FileStore::open(&dir, true).unwrap(), cfg).unwrap();
    let mut p7 = open();
    p7.go_offline(now_ms()).unwrap();
    let s1 = p7.claim(pump, seen, r7, 300_000, now_ms()).unwrap();
    let s2 = p7.claim_task(task, RequestId { client: 7, seq: 2 }, 300_000, now_ms()).unwrap();
    assert!(p7.act(s1).unwrap() && p7.act(s2).unwrap());
    let w = Wiring {
        cloud: cluster.client(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), 7, cluster.addrs.clone())),
        holders: Vec::new(),
        zones: vec![3],
        changes_client: 7_100,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    };
    let owner_addr = host.addr().to_string();
    let live = |addr: String| LiveReconciler::new(7, cluster.client(), Box::new(move |id| (id == 40).then(|| addr.clone())), ReconcileConfig::default());
    let mut before = live(owner_addr.clone());
    let r = reconnect(&mut p7, &w, &mut before, &mut AllNew::default(), &mut KeepOutbox::default()).await.unwrap();
    assert_eq!((r.claims, r.claims_reconciling), (2, 2), "{r:?}");
    cluster.wait_views(|v| v.open.len() == 2, "the pump and the task Reconciling on every server").await;

    // The process restarts before the application undoes anything.
    drop((p7, before));
    let p7 = open();
    let mut after = live(owner_addr);
    assert!(!after.undone(pump).await, "the new process never saw the contest");
    let lost = p7.reconciling();
    assert_eq!(lost.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![s1, s2], "the log still knows both");
    let undone = std::time::Instant::now();
    for (_, c) in &lost {
        assert!(after.undone_logged(c).await, "{c:?}");
    }
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "both contests closed on every server").await;
    assert!(undone.elapsed() < Duration::from_secs(10), "closed at the undo, not at the end of the 300 s lease");
    assert!(host.contest(pump).is_none());
    cluster.same_state().await;
    drop((p7, online, host));
    let _ = std::fs::remove_dir_all(&dir);
    cluster.stop().await;
}

/// Found by reviewing D139: a claim made offline that its owner (or the log) granted could not be given
/// back, so the item stayed taken until the claim's lease ended (300 s here). After a restart, the peer
/// releases both from its offline log (`OfflineClient::held`, `LiveReconciler::release_logged`), and both
/// are free at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_granted_offline_is_given_back_before_its_lease_ends_also_after_a_restart() {
    let cluster = Cluster::start("release").await;
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap());
    host.add(pump_owner(40));
    host.add(user(7));
    let pump = ResourceRef { owner: 40, item: 0 };
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 2), "every copy to hold the owner and the peer").await;
    let users = cluster.client();
    let r5 = RequestId { client: 5, seq: 1 };
    let plan = incident(&users, r5, Category::Medical).await;
    assert!(!plan.actions.is_empty());
    cluster.wait_status(|st| st.iter().all(|s| s.requests_open == 0 && s.completed_by_node.iter().map(|x| x.1).sum::<u64>() == 1), "the plan recorded").await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let task = TaskRef { incident: r5, index: 0 };

    let dir = std::env::temp_dir().join(format!("rescuemesh-claims-release7-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = ReconnectConfig { retry_ms: 200, holder_timeout_ms: 1_000, send_timeout_ms: 5_000 };
    let open = || OfflineClient::open(7, 7_000, FileStore::open(&dir, true).unwrap(), cfg).unwrap();
    let mut p7 = open();
    p7.go_offline(now_ms()).unwrap();
    p7.claim(pump, seen, RequestId { client: 7, seq: 1 }, 300_000, now_ms()).unwrap();
    p7.claim_task(task, RequestId { client: 7, seq: 2 }, 300_000, now_ms()).unwrap();
    let w = Wiring {
        cloud: cluster.client(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), 7, cluster.addrs.clone())),
        holders: Vec::new(),
        zones: vec![3],
        changes_client: 7_100,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    };
    let owner_addr = host.addr().to_string();
    let live = |addr: String| LiveReconciler::new(7, cluster.client(), Box::new(move |id| (id == 40).then(|| addr.clone())), ReconcileConfig::default());
    let mut before = live(owner_addr.clone());
    let r = reconnect(&mut p7, &w, &mut before, &mut AllNew::default(), &mut KeepOutbox::default()).await.unwrap();
    assert_eq!((r.claims, r.claims_held), (2, 2), "{r:?}");
    assert!(host.holder(pump).is_some(), "the pump is held for peer 7");
    cluster.wait_views(|v| v.tasks_held == 1, "the task held for peer 7").await;

    // The process restarts; the log still knows what it holds, and gives both back.
    drop((p7, before));
    let p7 = open();
    let mut after = live(owner_addr);
    let held = p7.held();
    assert_eq!(held.len(), 2);
    let started = std::time::Instant::now();
    for (_, c) in &held {
        assert!(after.release_logged(c).await, "{c:?}");
    }
    for _ in 0..100 {
        if host.holder(pump).is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(host.holder(pump).is_none(), "the pump is free");
    cluster.wait_views(|v| v.tasks_held == 0, "the task free on every server").await;
    assert!(started.elapsed() < Duration::from_secs(10), "given back at once, not at the end of the 300 s lease");
    // Anyone may take them now.
    let next = DirectClaim::run(9, RequestId { client: 9, seq: 1 }, 1, &[(pump, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(next.round.state(), RoundState::Held, "peer 9 gets the pump");
    cluster.same_state().await;
    drop((p7, next, host));
    let _ = std::fs::remove_dir_all(&dir);
    cluster.stop().await;
}

/// The loser of a contest gets another pump instead of sending its responder home (design log D176).
/// Three pump owners: A in the incident's zone 3, B in zone 4 next to it, C in the far corner of the map.
/// Peer 9 holds A; peer 7 claimed A offline, acted, and lost on reconnect. Peer 7 withdraws from A and
/// asks for a replacement: B, the nearest free pump, granted by its owner as an ordinary claim. Then, with
/// C taken too and nothing free, a second search waits and searches again until peer 9 gives A back,
/// and gets A. A search the application stops finds nothing and claims nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_loser_of_a_contest_gets_the_nearest_free_pump_instead() {
    let cluster = Cluster::start("replace").await;
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, cluster.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms: 30_000, ..HostConfig::default() }).await.unwrap());
    let at = |id: ClientId, zone: ZoneId| {
        let mut r = pump_owner(id);
        r.zone = zone;
        r
    };
    host.add(at(40, 3));
    host.add(at(41, 4));
    host.add(at(42, 255));
    host.add(user(7));
    let (a, b, c) = (ResourceRef { owner: 40, item: 0 }, ResourceRef { owner: 41, item: 0 }, ResourceRef { owner: 42, item: 0 });
    cluster.wait_status(|st| st.iter().all(|s| s.dir_rows == 4), "every copy to hold the three owners and the peer").await;
    let users = cluster.client();
    let (r7, r9) = (RequestId { client: 7, seq: 1 }, RequestId { client: 9, seq: 1 });
    // Medical incidents: their plans need no pump, so the servers' own plans claim none of the three.
    incident(&users, r7, Category::Medical).await;
    incident(&users, r9, Category::Medical).await;
    let row = host.row(40).unwrap();
    let seen = (row.incarnation, row.version);
    let dir = std::env::temp_dir().join(format!("rescuemesh-claims-replace7-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = ReconnectConfig { retry_ms: 200, holder_timeout_ms: 1_000, send_timeout_ms: 5_000 };
    let mut p7 = OfflineClient::open(7, 7_000, FileStore::open(&dir, true).unwrap(), cfg).unwrap();

    // Peer 9 holds A. Peer 7, offline, claims A and sends a responder; on reconnect it loses.
    let mut held9 = DirectClaim::run(9, r9, 1, &[(a, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(held9.round.state(), RoundState::Held);
    p7.go_offline(now_ms()).unwrap();
    let fast = RoundConfig { retry_ms: 50, tries: 3 };
    let Claimed::Offline { seq } = claim_or_offline(&mut p7, a, "127.0.0.1:1", seen, r7, 30_000, fast).await.unwrap() else { panic!("not recorded offline") };
    assert!(p7.act(seq).unwrap());
    let w = Wiring {
        cloud: cluster.client(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), 7, cluster.addrs.clone())),
        holders: Vec::new(),
        zones: vec![3],
        changes_client: 7_100,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    };
    let owner_addr = host.addr().to_string();
    let mut live = LiveReconciler::new(7, cluster.client(), Box::new(move |_| Some(owner_addr.clone())), ReconcileConfig::default());
    let (mut view, mut out) = (AllNew::default(), KeepOutbox::default());
    let r = reconnect(&mut p7, &w, &mut live, &mut view, &mut out).await.unwrap();
    assert_eq!(r.claims_reconciling, 1, "{r:?}");
    cluster.wait_views(|v| v.open.len() == 1, "the pump Reconciling").await;

    // Peer 7 gives A up first, then asks for another pump: B, the nearest free one, not C.
    assert!(live.undone(a).await);
    cluster.wait_views(|v| v.open.is_empty() && v.incidents.is_empty(), "no contest left").await;
    let rc = ReplaceConfig { first_wait_ms: 100, max_wait_ms: 400, ..ReplaceConfig::default() };
    let got = replace_lost(&mut p7, &users, ResourceKind::Pump, 3, RequestId { client: 7, seq: 3 }, &rc, || true).await.unwrap();
    let Replaced::Held { item, claim: held7, searches } = got else { panic!("not granted: {got:?}") };
    assert_eq!((item, searches), (b, 1), "the nearest free pump, at the first search");
    assert!(held7.round.holds(b, held7.round.held_until().unwrap() - 1));
    assert!(p7.speculative().is_empty(), "an ordinary claim: nothing speculative");
    let owner_b = host.row(41).unwrap();
    assert!(!owner_b.resources[0].available, "owner B shows its pump taken");

    // Nothing free now: C is taken as well. A search the application stops claims nothing.
    let taken = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(c, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(taken.round.state(), RoundState::Held);
    cluster.wait_status(|_| host.row(42).is_some_and(|r| !r.resources[0].available), "owner C shows its pump taken").await;
    tokio::time::sleep(Duration::from_millis(HEARTBEAT_MS * 2)).await;
    let mut asked = 0;
    let got = replace_lost(&mut p7, &users, ResourceKind::Pump, 3, RequestId { client: 7, seq: 4 }, &rc, || {
        asked += 1;
        asked <= 2
    })
    .await
    .unwrap();
    assert!(matches!(got, Replaced::NotNeeded { searches: 2 }), "{got:?}");

    // Still needed: the search waits and searches again until peer 9 gives A back, and then gets A.
    let give_back = async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        held9.release().await;
    };
    let search = replace_lost(&mut p7, &users, ResourceKind::Pump, 3, RequestId { client: 7, seq: 5 }, &rc, || true);
    let ((), got) = tokio::join!(give_back, search);
    let got = got.unwrap();
    let Replaced::Held { item, searches, .. } = got else { panic!("not granted: {got:?}") };
    assert_eq!(item, a, "pump A, once peer 9 gave it back");
    assert!(searches >= 2, "it waited and searched again: {searches}");
    cluster.same_state().await;
    drop((p7, host));
    let _ = std::fs::remove_dir_all(&dir);
    cluster.stop().await;
}
