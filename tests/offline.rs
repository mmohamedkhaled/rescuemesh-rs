//! offline clients end to end (design log d125): three real nodes in directory mode over loopback,
//! a holder peer behind the tcp stand-in, and the offline client on a real log file. the directory
//! runs at a tenth of its default timers (heartbeat 200 ms, expiry 600 ms) so the tests are quick.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::client::{admin, dir_query_at, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClientId, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::offline::{reconnect, AcceptAll, AllNew, FileStore, HostRegistrar, KeepOutbox, OfflineClient, PeerUpdate, ReconnectConfig, Settle, SpecAction, UpdateKey, UpdateKind, Wiring};
use rescuemesh::peer::pending::net::{hold_call, HoldMsg, HoldReply, HoldServer};
use rescuemesh::peer::pending::{Offered, Retention};
use rescuemesh::types::*;
use rescuemesh::util::now_ms;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;
/// the offline peer, its zone, and the client ids of its reports and its changes-since reads.
const PEER: ClientId = 500;
const ZONE: ZoneId = 4;
const REPORTS: u64 = 77_000;
const READS: u64 = 9_500;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-offline-{name}-{}", std::process::id()));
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
        c.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.dir_settled), "all nodes ready").await;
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

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) {
        for _ in 0..400 {
            if cond(&self.statuses().await) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}");
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    async fn host(&self) -> Arc<ClientHost> {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false };
        Arc::new(ClientHost::start("127.0.0.1:0", None, self.client(), cfg).await.unwrap())
    }

    /// how many servers list client `id` in zone `ZONE` right now.
    async fn listing(&self, id: ClientId) -> usize {
        let mut n = 0;
        for a in &self.addrs {
            if dir_query_at(a, Query::InZone(ZONE)).await.is_ok_and(|rows| rows.iter().any(|r| r.id == id)) {
                n += 1;
            }
        }
        n
    }

    /// wait until every node's own log lists each of `ids`. outcomes reach the log in the background
    /// in directory mode, and `changes_since` takes the first server's answer, which is complete
    /// only up to that server's log; so a test that expects the newest incidents waits for all three.
    async fn every_log_has(&self, ids: &[RequestId]) {
        for n in 0..3 {
            let only = Client::connect(&self.addrs[n..n + 1], ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 });
            let seq = AtomicU64::new(1);
            let mut missing = ids.len();
            for _ in 0..200 {
                let a = only.changes_since(READS + 10 + n as u64, &seq, 0, &[ZONE]).await.unwrap();
                missing = ids.iter().filter(|id| !a.changes.iter().any(|ch| ch.incident.id == **id)).count();
                if missing == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(missing, 0, "node {} never listed every incident", n + 1);
        }
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn user(id: ClientId) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone: ZONE, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: vec![ZONE] }
}

fn add_resources(host: &ClientHost, n: u64) {
    for i in 0..n {
        let kind = ResourceKind::ALL[(i % 10) as usize];
        let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
        host.add(Row { id: 1_000 + i, incarnation: 1, version: 1, role: Role::Resource, zone: (i * 7 % 256) as ZoneId, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] });
    }
}

fn spec(seq: u64, ttl_ms: u64) -> IncidentSpec {
    IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone: ZONE, severity: 1 + (seq % 5) as u8, created_ms: now_ms(), ttl_ms }
}

async fn report(client: &Client, seq: u64) -> RequestId {
    let id = RequestId { client: 7_300, seq };
    assert!(matches!(client.request(id, ClientOp::SubmitIncident(spec(seq, 600_000))).await.unwrap().result, OpResult::Plan { .. }));
    id
}

fn summary_key(id: RequestId) -> UpdateKey {
    UpdateKey { incident: id, kind: UpdateKind::Summary }
}

fn wiring(c: &Cluster, peer_link: &Client, host: &Arc<ClientHost>, holders: Vec<String>) -> Wiring {
    Wiring {
        cloud: peer_link.clone(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), PEER, c.addrs.clone())),
        holders,
        zones: vec![ZONE],
        changes_client: READS,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    }
}

/// the latest version of each incident the cloud reports in `ZONE`, read by another client.
async fn cloud_versions(reader: &Client, seq: &AtomicU64) -> Vec<(Incident, Index)> {
    let a = reader.changes_since(READS + 1, seq, 0, &[ZONE]).await.unwrap();
    a.changes.into_iter().map(|ch| (ch.incident, ch.changed_at)).collect()
}

/// the demo scenario "offline peer": disconnect a peer, create updates elsewhere, let it act while
/// offline, reconnect it, and check the synchronization (the project text's wording).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_peer_comes_back_with_every_update_meant_for_it() {
    let c = Cluster::start("peer").await;
    let host = c.host().await;
    add_resources(&host, 30);
    host.add(user(PEER));
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 31), "resources and the peer registered").await;
    let reporter = c.client();
    let peer_link = c.client();
    let holder: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
    let log_dir = c.dir.join("peer-log");
    let cfg = ReconnectConfig { retry_ms: 300, holder_timeout_ms: 2_000, send_timeout_ms: 15_000 };
    let mut peer = OfflineClient::open(PEER, REPORTS, FileStore::open(&log_dir, true).unwrap(), cfg).unwrap();
    let w = wiring(&c, &peer_link, &host, vec![holder.addr().to_string()]);

    // online: four incidents; the peer catches up once (a reconnection with nothing missed). A plan is
    // answered before the log records it (D90), so wait until every copy of the log has all four, or the
    // read can come before the last one under load (seen under load on 2026-12-02: 3 of 4).
    let mut first_four = Vec::new();
    for n in 1..=4 {
        first_four.push(report(&reporter, n).await);
    }
    c.every_log_has(&first_four).await;
    let (mut rec, mut view, mut out) = (AcceptAll::default(), AllNew::default(), KeepOutbox::default());
    let first = reconnect(&mut peer, &w, &mut rec, &mut view, &mut out).await.unwrap();
    assert!(first.changes_new >= 4 && first.upto_after > 0, "{first:?}");
    let saved = peer.log().upto();

    // offline: the peer drops off the network and the servers expire it
    host.disconnect(PEER);
    peer_link.set_cut(true);
    peer.go_offline(now_ms()).unwrap();
    for _ in 0..100 {
        if c.listing(PEER).await == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(c.listing(PEER).await, 0, "the offline peer is still listed");

    // meanwhile the cloud moves on: twenty new incidents in the peer's zone
    let mut later = Vec::new();
    for n in 5..=24 {
        later.push(report(&reporter, n).await);
    }
    c.every_log_has(&later).await;
    // and another peer, unable to reach it, leaves updates with the holder
    let reads = AtomicU64::new(1);
    let versions = cloud_versions(&reporter, &reads).await;
    let (inc_a, v_a) = versions.iter().find(|(i, _)| i.id == later[0]).cloned().unwrap();
    let hold = |u: PeerUpdate| {
        let addr = holder.addr().to_string();
        async move {
            match hold_call(&addr, &HoldMsg::Hold { to: PEER, update: u }, 2_000).await.unwrap() {
                HoldReply::Offered(o) => o,
                other => panic!("{other:?}"),
            }
        }
    };
    let summary = |inc: &Incident, version: Index| PeerUpdate { incident: inc.clone(), kind: UpdateKind::Summary, version, outcome: None, from: 600 };
    // an older copy, then the newer one replaces it
    assert_eq!(hold(summary(&inc_a, v_a.saturating_sub(1).max(1))).await, Offered::Held);
    assert_eq!(hold(summary(&inc_a, v_a + 1)).await, Offered::Replaced);
    // an acknowledgement from that peer
    assert_eq!(hold(PeerUpdate::ack(inc_a.clone(), v_a, 600)).await, Offered::Held);
    // a summary only peers know (speculative), and one whose incident ends before the peer is back
    let peer_only = Incident { id: RequestId { client: 88_000, seq: 1 }, spec: spec(1, 600_000), status: IncidentStatus::Open };
    let short = Incident { id: RequestId { client: 88_000, seq: 2 }, spec: spec(2, 1_500), status: IncidentStatus::Open };
    assert_eq!(hold(summary(&peer_only, 0)).await, Offered::Held);
    assert_eq!(hold(summary(&short, 0)).await, Offered::Held);

    // the peer acts while offline: each action is on disk and labelled speculative
    let mine = peer.report(spec(99, 600_000), now_ms()).unwrap();
    let known = peer.view(now_ms()).into_iter().find(|u| u.kind == UpdateKind::Summary).cloned().unwrap();
    let ack = peer.ack(known.incident.clone(), known.version, now_ms()).unwrap();
    let item = ResourceRef { owner: 1_000, item: 0 };
    let claim = peer.claim(item, (1, 1), mine, 600_000, now_ms()).unwrap();
    assert_eq!(peer.speculative().len(), 3);
    assert!(peer.view(now_ms()).iter().all(|u| !later.contains(&u.incident.id)), "nothing new is shown while offline");
    tokio::time::sleep(Duration::from_millis(1_600)).await;

    // back: the five steps
    peer_link.set_cut(false);
    let (mut rec, mut view, mut out) = (AcceptAll::default(), AllNew::default(), KeepOutbox::default());
    let r = reconnect(&mut peer, &w, &mut rec, &mut view, &mut out).await.unwrap();
    println!("{r:#?}");

    // 1. registered again
    assert!(c.listing(PEER).await >= 2, "not registered again");
    assert!(!peer.is_offline());
    // 2. the held updates: the newer copy, the ack and the peer-only summary; the short one was obsolete
    assert_eq!((r.holders, r.holders_unreachable, r.held_got), (1, 0, 3), "{r:?}");
    assert_eq!(peer.log().update(&summary_key(peer_only.id)).map(|u| u.is_speculative()), Some(true), "the peer-only summary, labelled speculative");
    assert!(peer.log().update(&summary_key(short.id)).is_none(), "an obsolete update was delivered");
    assert!(peer.log().update(&UpdateKey { incident: inc_a.id, kind: UpdateKind::Ack { by: 600 } }).is_some());
    let st = holder.store().lock().unwrap().stats();
    assert_eq!((st.superseded, st.ttl_ended), (1, 1), "{st:?}");
    // 3. every incident reported while it was away, from the saved upto
    assert_eq!(r.upto_before, saved);
    for id in &later {
        assert!(peer.log().update(&summary_key(*id)).is_some_and(|u| u.version > saved), "missed {id}");
    }
    // the holder's copy of inc_a was one ahead of the cloud's; the higher version is kept
    assert!(peer.log().update(&summary_key(inc_a.id)).unwrap().version >= v_a + 1);
    // every update the view got was on disk first, and none was given twice
    let given: BTreeSet<(UpdateKey, Index)> = view.applied.iter().map(|u| (u.key(), u.version)).collect();
    assert_eq!(given.len(), view.applied.len(), "an update given to the view twice");
    assert_eq!(view.applied.len(), r.held_new + r.changes_new, "every new update goes to the incident view");
    for u in &view.applied {
        assert!(peer.log().update(&u.key()).is_some_and(|h| h.version >= u.version));
    }
    // 4. the speculative report is in the cloud, once; the ack went to dissemination
    assert_eq!((r.reports_sent, r.acks_sent, r.unsent), (1, 1, 0), "{r:?}");
    assert_eq!(out.sent.len(), 1);
    assert_eq!(out.sent[0].kind, UpdateKind::Ack { by: PEER });
    assert_eq!(peer.log().get(ack).unwrap().settled, Some(Settle::Delivered));
    let after = cloud_versions(&reporter, &reads).await;
    assert_eq!(after.iter().filter(|(i, _)| i.id == mine).count(), 1, "the offline report is not in the cloud once");
    // 5. the claim went to reconciliation with the version it saw
    assert_eq!(rec.seen.len(), 1);
    assert_eq!((rec.seen[0].0, rec.seen[0].1.target, rec.seen[0].1.seen), (claim, rescuemesh::peer::msg::ClaimTarget::Resource(item), (1, 1)));
    assert!(peer.speculative().is_empty());
    // the holder lets go once the peer's ack arrives
    for _ in 0..100 {
        if holder.store().lock().unwrap().held_for(PEER) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(holder.store().lock().unwrap().held_for(PEER), 0);
    assert_eq!(holder.store().lock().unwrap().stats().delivered, 3);

    // a restart reads back exactly what is shown
    let upto = peer.log().upto();
    let shown: Vec<PeerUpdate> = peer.log().updates().cloned().collect();
    drop(peer);
    let again = OfflineClient::open(PEER, REPORTS, FileStore::open(&log_dir, true).unwrap(), cfg).unwrap();
    assert_eq!(again.log().upto(), upto);
    assert_eq!(again.log().updates().cloned().collect::<Vec<_>>(), shown);
    assert!(again.speculative().is_empty() && !again.is_offline());
    c.stop().await;
}

/// the parts that may fail: a holder that cannot be reached, a server that is silent while the peer
/// is away, and a report that already reached the cloud before the peer crashed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_holder_a_silent_server_and_a_crash_lose_nothing_the_cloud_knows() {
    let c = Cluster::start("faults").await;
    let host = c.host().await;
    add_resources(&host, 30);
    host.add(user(PEER));
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 31), "resources and the peer registered").await;
    let reporter = c.client();
    let peer_link = c.client();
    let good: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
    let gone: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
    let log_dir = c.dir.join("peer-log");
    let cfg = ReconnectConfig { retry_ms: 300, holder_timeout_ms: 1_500, send_timeout_ms: 15_000 };
    let mut peer = OfflineClient::open(PEER, REPORTS, FileStore::open(&log_dir, true).unwrap(), cfg).unwrap();
    let w = wiring(&c, &peer_link, &host, vec![good.addr().to_string(), gone.addr().to_string()]);
    report(&reporter, 1).await;
    let (mut rec, mut view, mut out) = (AcceptAll::default(), AllNew::default(), KeepOutbox::default());
    reconnect(&mut peer, &w, &mut rec, &mut view, &mut out).await.unwrap();

    host.disconnect(PEER);
    peer_link.set_cut(true);
    peer.go_offline(now_ms()).unwrap();
    // a server is silent for a while: the others go on, and it catches up later
    admin(&c.addrs[2], AdminReq::Silence { duration_ms: 3_000 }).await.unwrap();
    let mut later = Vec::new();
    for n in 2..=11 {
        later.push(report(&reporter, n).await);
    }
    c.wait(|st| st.len() == 3 && st.iter().all(|s| !s.silent && s.ready), "the silent server is back").await;
    c.every_log_has(&later).await;
    // each holder keeps a copy of one cloud incident; the second holder then becomes unreachable
    let reads = AtomicU64::new(1);
    let versions = cloud_versions(&reporter, &reads).await;
    let pick = |id: RequestId| versions.iter().find(|(i, _)| i.id == id).cloned().unwrap();
    let ((a, va), (b, vb)) = (pick(later[0]), pick(later[1]));
    for (h, inc, v) in [(&good, &a, va), (&gone, &b, vb)] {
        let u = PeerUpdate { incident: inc.clone(), kind: UpdateKind::Summary, version: v, outcome: None, from: 600 };
        hold_call(h.addr(), &HoldMsg::Hold { to: PEER, update: u }, 2_000).await.unwrap();
    }
    gone.set_cut(true);
    // the peer reports offline, and the report reaches the cloud just before the peer crashes
    let mine = peer.report(spec(50, 600_000), now_ms()).unwrap();
    let SpecAction::Report { spec: logged, .. } = peer.log().unsettled().next().unwrap().action.clone() else { panic!("not a report") };
    drop(peer);
    reporter.request(mine, ClientOp::SubmitIncident(logged)).await.unwrap();

    // after the crash: the log is read back, and the peer reconnects
    let mut peer = OfflineClient::open(PEER, REPORTS, FileStore::open(&log_dir, true).unwrap(), cfg).unwrap();
    assert!(peer.is_offline());
    assert_eq!(peer.speculative().len(), 1, "the logged report survived the crash");
    c.every_log_has(&[mine]).await;
    peer_link.set_cut(false);
    let (mut rec, mut view, mut out) = (AcceptAll::default(), AllNew::default(), KeepOutbox::default());
    let r = reconnect(&mut peer, &w, &mut rec, &mut view, &mut out).await.unwrap();
    println!("{r:#?}");
    // the unreachable holder was given up; its update still arrives, because the cloud knows it
    assert_eq!((r.holders, r.holders_unreachable, r.held_got), (2, 1, 1), "{r:?}");
    assert_eq!(gone.store().lock().unwrap().held_for(PEER), 1, "an unreachable holder keeps its copy");
    for id in &later {
        assert!(peer.log().update(&summary_key(*id)).is_some(), "missed {id}");
    }
    // the report sent before the crash and again now is one incident
    assert_eq!(r.reports_sent, 1);
    let after = cloud_versions(&reporter, &reads).await;
    assert_eq!(after.iter().filter(|(i, _)| i.id == mine).count(), 1, "a report sent twice became two incidents");
    assert!(peer.speculative().is_empty());
    c.stop().await;
}
