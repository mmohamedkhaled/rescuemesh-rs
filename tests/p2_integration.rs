//! Phase 2 parts working together, by role 6 (integration, design log D159): three real nodes in
//! directory mode over loopback, the directory at a tenth of its default timers.
//!
//! Student 3's offline client reconnects through its five steps (D124) with student 6's incident view
//! (D151) as its `IncidentSink`, in place of the stub that said every update is new: the view ends up
//! with what the cloud and the holder told it, labelled by where it came from, and the same updates in
//! another order give the same view.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::client::{dir_query_at, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, ClientId, Query, ResourceItem, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::offline::{reconnect, AcceptAll, FileStore, HostRegistrar, IncidentSink, KeepOutbox, OfflineClient, PeerUpdate, ReconnectConfig, UpdateKind, Wiring};
use rescuemesh::peer::pending::net::{hold_call, HoldMsg, HoldReply, HoldServer};
use rescuemesh::peer::pending::{Offered, Retention};
use rescuemesh::peer::state::{IncidentView, Source};
use rescuemesh::types::*;
use rescuemesh::util::now_ms;

const HEARTBEAT_MS: u64 = 200;
const EXPIRY_MS: u64 = 600;
const PEER: ClientId = 510;
const ZONE: ZoneId = 6;
const READS: u64 = 9_600;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-p2int-{name}-{}", std::process::id()));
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

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) {
        for _ in 0..400 {
            let mut st = Vec::new();
            for a in &self.addrs {
                if let Some(s) = status(a).await {
                    st.push(s);
                }
            }
            if cond(&st) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}");
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    async fn listing(&self, id: ClientId) -> usize {
        let mut n = 0;
        for a in &self.addrs {
            if dir_query_at(a, Query::InZone(ZONE)).await.is_ok_and(|rows| rows.iter().any(|r| r.id == id)) {
                n += 1;
            }
        }
        n
    }

    /// Every node's log lists each of `ids` (outcomes reach the log in the background).
    async fn every_log_has(&self, ids: &[RequestId]) {
        for n in 0..3 {
            let only = Client::connect(&self.addrs[n..n + 1], ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 });
            let seq = AtomicU64::new(1);
            let mut missing = ids.len();
            for _ in 0..200 {
                let a = only.changes_since(READS + 10 + n as u64, &seq, 0, &[ZONE]).await.unwrap();
                missing = ids.iter().filter(|id| !a.changes.iter().any(|ch| ch.incident.id == **id && ch.outcome.is_some())).count();
                if missing == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(missing, 0, "node {} never listed every incident with its plan", n + 1);
        }
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn spec(seq: u64) -> IncidentSpec {
    IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone: ZONE, severity: 1 + (seq % 5) as u8, created_ms: now_ms(), ttl_ms: 600_000 }
}

async fn report(client: &Client, seq: u64) -> RequestId {
    let id = RequestId { client: 7_310, seq };
    assert!(matches!(client.request(id, ClientOp::SubmitIncident(spec(seq))).await.unwrap().result, OpResult::Plan { .. }));
    id
}

/// The cloud's newest version of each incident of `ZONE`, read by another client.
async fn cloud_versions(reader: &Client, seq: &AtomicU64) -> Vec<(RequestId, Index)> {
    let a = reader.changes_since(READS + 1, seq, 0, &[ZONE]).await.unwrap();
    a.changes.into_iter().map(|ch| (ch.incident.id, ch.changed_at)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_clients_reconnection_fills_its_incident_view() {
    let c = Cluster::start("view").await;
    let host = {
        let cfg = HostConfig { heartbeat_ms: HEARTBEAT_MS, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false };
        Arc::new(ClientHost::start("127.0.0.1:0", None, c.client(), cfg).await.unwrap())
    };
    for i in 0..20u64 {
        let kind = ResourceKind::ALL[(i % 10) as usize];
        let item = ResourceItem { item: 0, kind, quantity: 2, available: true };
        host.add(Row {
            id: 1_000 + i,
            incarnation: 1,
            version: 1,
            role: Role::Resource,
            zone: (i * 7 % 256) as ZoneId,
            caps: Caps::kind(kind),
            addr: String::new(),
            resources: vec![item],
            subscribed: vec![],
        });
    }
    host.add(Row { id: PEER, incarnation: 1, version: 1, role: Role::User, zone: ZONE, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: vec![ZONE] });
    c.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_rows == 21), "resources and the peer registered").await;
    let reporter = c.client();
    let peer_link = c.client();
    let holder: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
    let cfg = ReconnectConfig { retry_ms: 300, holder_timeout_ms: 2_000, send_timeout_ms: 15_000 };
    let mut peer = OfflineClient::open(PEER, 77_100, FileStore::open(&c.dir.join("peer-log"), true).unwrap(), cfg).unwrap();
    let w = Wiring {
        cloud: peer_link.clone(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), PEER, c.addrs.clone())),
        holders: vec![holder.addr().to_string()],
        zones: vec![ZONE],
        changes_client: READS,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 500,
        tick_ms: 20,
    };
    let reads = AtomicU64::new(1);
    let mut view = IncidentView::new();

    // Online: four incidents, then a reconnection that misses nothing. The view has the cloud's.
    let mut first = Vec::new();
    for n in 1..=4 {
        first.push(report(&reporter, n).await);
    }
    c.every_log_has(&first).await;
    reconnect(&mut peer, &w, &mut AcceptAll::default(), &mut view, &mut KeepOutbox::default()).await.unwrap();
    for (id, version) in cloud_versions(&reporter, &reads).await {
        let s = view.get(id).unwrap_or_else(|| panic!("{id} missing from the view"));
        assert_eq!(s.version, version, "{id}: the view's version is the cloud's");
        assert!(!s.speculative && s.outcome.is_some(), "{id}: confirmed, with its plan");
    }

    // Offline: the servers expire it while six incidents are reported, and another peer leaves it a
    // speculative summary (an incident only peers know) and an acknowledgement.
    host.disconnect(PEER);
    peer_link.set_cut(true);
    peer.go_offline(now_ms()).unwrap();
    for _ in 0..100 {
        if c.listing(PEER).await == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut later = Vec::new();
    for n in 5..=10 {
        later.push(report(&reporter, n).await);
    }
    c.every_log_has(&later).await;
    let versions = cloud_versions(&reporter, &reads).await;
    let (a_id, a_version) = *versions.iter().find(|(id, _)| *id == later[0]).unwrap();
    let a_incident = Incident { id: a_id, spec: spec(5), status: IncidentStatus::Planned };
    let peer_only = Incident { id: RequestId { client: 88_100, seq: 1 }, spec: spec(1), status: IncidentStatus::Open };
    for u in [PeerUpdate { incident: peer_only.clone(), kind: UpdateKind::Summary, version: 0, outcome: None, from: 610 }, PeerUpdate::ack(a_incident, a_version, 610)] {
        let reply = hold_call(holder.addr(), &HoldMsg::Hold { to: PEER, update: u }, 2_000).await.unwrap();
        assert!(matches!(reply, HoldReply::Offered(Offered::Held)), "{reply:?}");
    }

    // Back: the five steps, with the view as the sink.
    peer_link.set_cut(false);
    let r = reconnect(&mut peer, &w, &mut AcceptAll::default(), &mut view, &mut KeepOutbox::default()).await.unwrap();
    assert!(c.listing(PEER).await >= 2, "registered again");
    assert_eq!(r.held_got, 2, "{r:?}");
    for id in &later {
        let s = view.get(*id).unwrap_or_else(|| panic!("{id}, reported while the peer was away, is missing"));
        let cloud = versions.iter().find(|(v, _)| v == id).unwrap().1;
        assert!(s.version >= cloud && !s.speculative, "{id}: confirmed at the cloud's version {cloud}, got {s:?}");
        assert!(view.sources(*id).contains(&Source::Cloud));
    }
    let only = view.get(peer_only.id).expect("the incident only peers know");
    assert!(only.speculative && only.version == 0, "labelled speculative: {only:?}");
    assert_eq!(view.sources(peer_only.id), BTreeSet::from([Source::Held]));
    assert_eq!(view.get(a_id).unwrap().acks.get(&610), Some(&a_version), "the held acknowledgement");
    assert_eq!(view.stats().conflicts, 0);

    // The same updates in reverse order, through the same sink, give the same view.
    let mut again = IncidentView::new();
    let mut held: Vec<PeerUpdate> = peer.log().updates().cloned().collect();
    held.reverse();
    for u in &held {
        IncidentSink::apply(&mut again, u);
    }
    assert_eq!(again.states(), view.states(), "the view depends on the order of the updates");
    host.disconnect(PEER);
    c.stop().await;
}
