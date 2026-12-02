//! Extra adversarial tests of student 4's reconciliation rules through student 3's offline client, written
//! by student 4 on 2026-12-02 (design log D139). They are not student 3's cross-test of student 4, which is
//! student 3's own. Three real nodes, a resource owner behind its listener, and peers that are student 3's
//! `OfflineClient`s reconnecting through the five steps, with student 4's `LiveReconciler` as step 5.
//!
//! What it tries to break:
//! 1. two peers that both acted offline reconnect at the same moment: exactly one may hold the pump,
//!    the other is `Reconciling`, and all three servers agree on which;
//! 2. a peer crashes in step 5, after the owner answered and before its log recorded the answer: handed
//!    over again by a new process, the claim gets the same answer, and the owner counts one loser, not two;
//! 3. the disk fails while "acted" is written: the action is never counted, so after a restart the claim
//!    is refused quietly and nothing becomes `Reconciling` (nothing is shown that is not on disk).

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, Claimer, ClientId, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::offline::{reconnect, AllNew, ClaimOutcome, Event, FileStore, HostRegistrar, KeepOutbox, LogStore, MemStore, OfflineClient, Out, ReconnectConfig, Settle, SpecAction, Wiring};
use rescuemesh::peer::reconcile::{LiveReconciler, ReconcileConfig};
use rescuemesh::types::*;
use rescuemesh::util::now_ms;
use tokio::net::TcpListener;

const HEARTBEAT_MS: u64 = 200;
const ZONE: ZoneId = 3;
const OWNER: ClientId = 40;
const PUMP: ResourceRef = ResourceRef { owner: OWNER, item: 0 };

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-cross-offrec-{name}-{}", std::process::id()));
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
        c.wait(|st| st.iter().filter(|s| s.ready && s.dir_settled && s.working.len() == 3).count() == 3, "all nodes ready").await;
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

    async fn same_state(&self) {
        let st = self.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.applied == st[0].applied && s.log_backlog == 0), "the log to settle").await;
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

fn pump_owner() -> Row {
    let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 1, available: true };
    Row { id: OWNER, incarnation: 1, version: 1, role: Role::Resource, zone: ZONE, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

fn user(id: ClientId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone: ZONE, caps: Caps::bit(12), addr: String::new(), resources: Vec::new(), subscribed: vec![ZONE] }
}

/// The owner's host, the peers' rows on it, and the cloud ready; returns the row key the peers saw.
async fn setup(c: &Cluster, peers: &[ClientId]) -> (Arc<ClientHost>, (u64, u64)) {
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, c.client(), HostConfig { heartbeat_ms: HEARTBEAT_MS, ..HostConfig::default() }).await.unwrap());
    host.add(pump_owner());
    for p in peers {
        host.add(user(*p));
    }
    let rows = 1 + peers.len() as u64;
    c.wait(|st| st.iter().all(|s| s.dir_rows == rows), "every copy to hold the owner and the peers").await;
    let row = host.row(OWNER).unwrap();
    (host, (row.incarnation, row.version))
}

fn cfg() -> ReconnectConfig {
    ReconnectConfig { retry_ms: 200, holder_timeout_ms: 1_000, send_timeout_ms: 5_000 }
}

fn wiring(c: &Cluster, host: &Arc<ClientHost>, me: ClientId) -> Wiring {
    Wiring {
        cloud: c.client(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), me, c.addrs.clone())),
        holders: Vec::new(),
        zones: vec![ZONE],
        changes_client: 70_000 + me,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    }
}

fn live(c: &Cluster, host: &ClientHost, me: ClientId) -> LiveReconciler {
    let owner = host.addr().to_string();
    LiveReconciler::new(me, c.client(), Box::new(move |id| (id == OWNER).then(|| owner.clone())), ReconcileConfig::default())
}

fn request(me: ClientId) -> RequestId {
    RequestId { client: me, seq: 1 }
}

fn party(me: ClientId) -> Party {
    Party { request: request(me), claimer: Claimer::Client(me) }
}

/// The outcome the offline log recorded for its only claim.
fn outcome<S: LogStore>(p: &OfflineClient<S>, seq: u64) -> Option<Settle> {
    p.log().get(seq).and_then(|l| l.settled)
}

/// 1. Two peers both claimed the pump offline and both acted; they reconnect at the same moment, each
/// through the five steps. Exactly one holds it, the other is `Reconciling`, and every server names the
/// same holder and loser. After the loser undoes, the contest closes everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_peers_that_acted_offline_reconnect_at_once_and_exactly_one_holds() {
    let c = Cluster::start("both").await;
    let (host, seen) = setup(&c, &[7, 9]).await;
    let base = c.dir.join("peers");
    let mut peers = Vec::new();
    for me in [7u64, 9] {
        let mut p = OfflineClient::open(me, 7_000 + me, FileStore::open(&base.join(me.to_string()), true).unwrap(), cfg()).unwrap();
        p.go_offline(now_ms()).unwrap();
        let seq = p.claim(PUMP, seen, request(me), 30_000, now_ms()).unwrap();
        assert!(p.act(seq).unwrap());
        peers.push((me, p, seq));
    }
    let (w7, w9) = (wiring(&c, &host, 7), wiring(&c, &host, 9));
    let (mut l7, mut l9) = (live(&c, &host, 7), live(&c, &host, 9));
    let [(_, p7, s7), (_, p9, s9)] = &mut peers[..] else { unreachable!() };
    let (mut v7, mut o7, mut v9, mut o9) = (AllNew::default(), KeepOutbox::default(), AllNew::default(), KeepOutbox::default());
    let (r7, r9) = tokio::join!(reconnect(p7, &w7, &mut l7, &mut v7, &mut o7), reconnect(p9, &w9, &mut l9, &mut v9, &mut o9));
    let (r7, r9) = (r7.unwrap(), r9.unwrap());
    assert_eq!((r7.claims_unanswered, r9.claims_unanswered), (0, 0), "{r7:?}\n{r9:?}");
    let held = Some(Settle::Claim(ClaimOutcome::Held));
    let reconciling = Some(Settle::Claim(ClaimOutcome::Reconciling));
    let (o7, o9) = (outcome(p7, *s7), outcome(p9, *s9));
    let (winner, loser) = match (o7, o9) {
        (a, b) if a == held && b == reconciling => (7, 9),
        (a, b) if a == reconciling && b == held => (9, 7),
        other => panic!("not exactly one holder and one Reconciling: {other:?}"),
    };
    let views = c.wait_views(|v| v.open.len() == 1 && v.open[0].holder == party(winner) && v.open[0].losers == vec![party(loser)], "the same holder and loser on every server").await;
    assert_eq!(views[0].open[0].item, Contested::Resource(PUMP));
    let undo = if loser == 7 { &mut l7 } else { &mut l9 };
    assert!(undo.undone(PUMP).await);
    c.wait_views(|v| v.open.is_empty(), "the contest closed everywhere").await;
    c.same_state().await;
    drop((peers, host));
    c.stop().await;
}

/// 2. A peer crashes during step 5: the owner has answered (a contest, since peer 9 holds the pump), but
/// the offline log has not recorded the answer. The restarted process hands the claim over again with a
/// new `LiveReconciler`: the answer is the same, and the owner and the servers still count one loser.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_handed_over_again_after_a_crash_in_step_five_gets_the_same_answer() {
    let c = Cluster::start("crash").await;
    let (host, seen) = setup(&c, &[7]).await;
    let held = DirectClaim::run(9, request(9), 1, &[(PUMP, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(held.round.state(), RoundState::Held, "peer 9 holds the pump online");
    let dir = c.dir.join("peer7");
    let mut p = OfflineClient::open(7, 7_007, FileStore::open(&dir, true).unwrap(), cfg()).unwrap();
    p.go_offline(now_ms()).unwrap();
    let seq = p.claim(PUMP, seen, request(7), 30_000, now_ms()).unwrap();
    assert!(p.act(seq).unwrap());

    // The five steps by hand, up to step 5, and the reconciler's answer, which the log never gets.
    let cloud = c.client();
    let reads = AtomicU64::new(1);
    let t = now_ms();
    assert_eq!(p.start_reconnect(t, 0).unwrap(), vec![Out::Register]);
    let out = p.on_event(t, Event::Registered).unwrap();
    let [Out::ChangesSince { since }] = out[..] else { panic!("{out:?}") };
    let a = cloud.changes_since(70_107, &reads, since, &[ZONE]).await.unwrap();
    let out = p.on_event(now_ms(), Event::Changes { since, changes: a.changes, upto: a.upto }).unwrap();
    let Some(Out::Reconcile { claims }) = out.into_iter().find(|o| matches!(o, Out::Reconcile { .. })) else { panic!("no hand-over") };
    let mut first = live(&c, &host, 7);
    let answer = first.settle(claims).await;
    assert_eq!(answer, vec![(seq, ClaimOutcome::Reconciling)]);
    c.wait_views(|v| v.open.len() == 1 && v.open[0].losers == vec![party(7)], "the contest, with peer 7 its one loser").await;
    // The crash: neither the client nor its reconciler survives, and the answer is not in the log.
    drop((p, first));
    let mut p = OfflineClient::open(7, 7_007, FileStore::open(&dir, true).unwrap(), cfg()).unwrap();
    let l = p.log().get(seq).unwrap();
    assert!(l.settled.is_none() && l.handed, "still unsettled, and marked handed on disk");
    assert!(!p.act(seq).unwrap(), "a handed claim is not acted on again");

    // Handed over again through the real five steps, by a new process.
    let w = wiring(&c, &host, 7);
    let mut again = live(&c, &host, 7);
    let r = reconnect(&mut p, &w, &mut again, &mut AllNew::default(), &mut KeepOutbox::default()).await.unwrap();
    assert_eq!((r.claims, r.claims_reconciling), (1, 1), "{r:?}");
    assert_eq!(outcome(&p, seq), Some(Settle::Claim(ClaimOutcome::Reconciling)));
    let contest = host.contest(PUMP).expect("the owner's contest is still open");
    assert_eq!(contest.losers.len(), 1, "one loser, not two: {contest:?}");
    let views = c.wait_views(|v| v.open.len() == 1, "one contest on every server").await;
    assert!(views.iter().all(|v| v.open[0].losers == vec![party(7)] && v.opened == 1), "{views:#?}");
    assert!(again.undone(PUMP).await);
    c.wait_views(|v| v.open.is_empty(), "the contest closed").await;
    c.same_state().await;
    drop((p, held, host));
    c.stop().await;
}

/// 3. The disk fails while "acted" is being written (half of the record reaches it). The action is not
/// counted: `act` returns the error, the log takes no more writes, and after a restart the claim reads
/// as not acted on. Handed over, it is refused quietly: nothing is `Reconciling` anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_action_whose_write_failed_is_never_counted_and_nothing_becomes_reconciling() {
    let c = Cluster::start("torn").await;
    let (host, seen) = setup(&c, &[7]).await;
    let held = DirectClaim::run(9, request(9), 1, &[(PUMP, host.addr().to_string())], RoundConfig::default()).await;
    assert_eq!(held.round.state(), RoundState::Held);
    let disk = MemStore::new();
    let mut p = OfflineClient::open(7, 7_007, disk.clone(), cfg()).unwrap();
    p.go_offline(now_ms()).unwrap();
    let seq = p.claim(PUMP, seen, request(7), 30_000, now_ms()).unwrap();
    disk.fail_next_syncs(1);
    assert!(p.act(seq).is_err(), "the write failed, so the action may not be shown");
    assert!(p.claim(PUMP, seen, RequestId { client: 7, seq: 2 }, 30_000, now_ms()).is_err(), "the log is fenced after a failed sync");
    drop(p);

    let mut p = OfflineClient::open(7, 7_007, disk.clone(), cfg()).unwrap();
    assert!(matches!(&p.log().get(seq).unwrap().action, SpecAction::Claim(x) if !x.acted), "after the restart the claim is not acted on");
    let w = wiring(&c, &host, 7);
    let mut l = live(&c, &host, 7);
    let r = reconnect(&mut p, &w, &mut l, &mut AllNew::default(), &mut KeepOutbox::default()).await.unwrap();
    assert_eq!((r.claims, r.claims_refused, r.claims_reconciling), (1, 1, 0), "{r:?}");
    assert_eq!(outcome(&p, seq), Some(Settle::Claim(ClaimOutcome::Refused)));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let views = c.views().await;
    assert!(views.len() == 3 && views.iter().all(|v| v.open.is_empty() && v.opened == 0), "nothing became Reconciling: {views:#?}");
    assert!(host.contest(PUMP).is_none());
    c.same_state().await;
    drop((p, held, host));
    c.stop().await;
}
