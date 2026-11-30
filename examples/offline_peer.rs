//! the demo scenario "offline peer" (design log d120-d126): disconnect a client, create updates
//! elsewhere, reconnect it, and show the best-effort synchronization. three nodes in directory mode
//! run in this process on loopback; the peer's log is a real file.
//!
//!   cargo run --release --example offline_peer

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rescuemesh::client::{dir_query_at, status, Client, ClientConfig};
use rescuemesh::directory::msg::{Caps, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, HostConfig};
use rescuemesh::node::{self, NodeConfig, ResourceSource};
use rescuemesh::peer::reconcile::{LiveReconciler, ReconcileConfig};
use rescuemesh::peer::offline::{reconnect, AcceptAll, AllNew, FileStore, HostRegistrar, KeepOutbox, OfflineClient, PeerUpdate, ReconnectConfig, SpecAction, UpdateKind, Wiring};
use rescuemesh::peer::pending::net::{hold_call, HoldMsg, HoldServer};
use rescuemesh::peer::pending::Retention;
use rescuemesh::types::*;
use rescuemesh::util::now_ms;

const PEER: u64 = 500;
const ZONE: ZoneId = 4;

fn spec(seq: u64, ttl_ms: u64) -> IncidentSpec {
    IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone: ZONE, severity: 1 + (seq % 5) as u8, created_ms: now_ms(), ttl_ms }
}

async fn listed(addrs: &[String]) -> usize {
    let mut n = 0;
    for a in addrs {
        if dir_query_at(a, Query::InZone(ZONE)).await.is_ok_and(|rows| rows.iter().any(|r| r.id == PEER)) {
            n += 1;
        }
    }
    n
}

#[tokio::main]
async fn main() {
    // the cloud: three nodes in directory mode, with the directory at a tenth of its timers
    let dir = std::env::temp_dir().join(format!("rescuemesh-example-offline-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    let mut nodes = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = i as NodeId + 1;
        let peers = (1..=3u8).filter(|p| *p != id).map(|p| (p, addrs[p as usize - 1].clone())).collect();
        let mut cfg = NodeConfig::new(id, peers, dir.join(format!("node{id}")));
        cfg.fsync = false;
        cfg.resources = ResourceSource::Directory;
        cfg.dir_heartbeat_ms = 200;
        cfg.dir_expiry_ms = 600;
        nodes.push(node::start(cfg, listener).unwrap());
    }
    loop {
        let mut ready = 0;
        for a in &addrs {
            if status(a).await.is_some_and(|s| s.ready && s.dir_settled) {
                ready += 1;
            }
        }
        if ready == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let client = || Client::connect(&addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 });
    println!("cloud: three nodes in directory mode at {addrs:?}");

    // the simulated clients: resources, and the peer that will go offline (in zone 4, listening to it)
    let host = Arc::new(ClientHost::start("127.0.0.1:0", None, client(), HostConfig { heartbeat_ms: 200, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false }).await.unwrap());
    for i in 0..10u64 {
        let kind = ResourceKind::ALL[i as usize];
        host.add(Row { id: 1_000 + i, incarnation: 1, version: 1, role: Role::Resource, zone: ZONE, caps: Caps::kind(kind), addr: String::new(), resources: vec![ResourceItem { item: 0, kind, quantity: 1, available: true }], subscribed: vec![] });
    }
    host.add(Row { id: PEER, incarnation: 1, version: 1, role: Role::User, zone: ZONE, caps: Caps::NONE, addr: String::new(), resources: vec![], subscribed: vec![ZONE] });
    let holder: HoldServer<PeerUpdate> = HoldServer::start("127.0.0.1:0", Retention::default()).await.unwrap();
    let log_dir = dir.join("peer-500");
    let mut peer = OfflineClient::open(PEER, 77_000, FileStore::open(&log_dir, true).unwrap(), ReconnectConfig::default()).unwrap();
    let reporter = client();
    let peer_link = client();
    let w = Wiring {
        cloud: peer_link.clone(),
        registrar: Arc::new(HostRegistrar::new(host.clone(), PEER, addrs.clone())),
        holders: vec![holder.addr().to_string()],
        zones: vec![ZONE],
        changes_client: 9_500,
        changes_seq: Arc::new(AtomicU64::new(1)),
        hold_call_ms: 1_000,
        tick_ms: 20,
    };
    for n in 1..=3 {
        reporter.request(RequestId { client: 7_300, seq: n }, ClientOp::SubmitIncident(spec(n, 600_000))).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let r = reconnect(&mut peer, &w, &mut AcceptAll::default(), &mut AllNew::default(), &mut KeepOutbox::default()).await.unwrap();
    println!("\nonline: peer {PEER} knows {} incidents of zone {ZONE}, read up to log index {}", peer.view(now_ms()).len(), r.upto_after);

    // 1. the peer goes offline
    host.disconnect(PEER);
    peer_link.set_cut(true);
    peer.go_offline(now_ms()).unwrap();
    while listed(&addrs).await > 0 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!("\n1. peer {PEER} is offline: no server lists it any more");

    // 2. updates are made elsewhere
    for n in 4..=8 {
        reporter.request(RequestId { client: 7_300, seq: n }, ClientOp::SubmitIncident(spec(n, 600_000))).await.unwrap();
    }
    println!("2. meanwhile five incidents are reported in zone {ZONE}");
    let peer_only = Incident { id: RequestId { client: 88_000, seq: 1 }, spec: spec(1, 600_000), status: IncidentStatus::Open };
    let short = Incident { id: RequestId { client: 88_000, seq: 2 }, spec: spec(2, 1_000), status: IncidentStatus::Open };
    for inc in [&peer_only, &short] {
        let u = PeerUpdate { incident: inc.clone(), kind: UpdateKind::Summary, version: 0, outcome: None, from: 600 };
        hold_call(holder.addr(), &HoldMsg::Hold { to: PEER, update: u }, 1_000).await.unwrap();
    }
    println!("   peer 600 cannot reach it and leaves two summaries with a holder; one ends in 1 s (it will be obsolete)");

    // 3. the peer acts offline: written to its log first, labelled speculative
    let mine = peer.report(spec(99, 600_000), now_ms()).unwrap();
    let known = peer.view(now_ms())[0].clone();
    peer.ack(known.incident.clone(), known.version, now_ms()).unwrap();
    let seen = host.row(1_000).map(|r| r.key()).unwrap_or((1, 1));
    let claim = peer.claim(ResourceRef { owner: 1_000, item: 0 }, seen, mine, 600_000, now_ms()).unwrap();
    println!("3. offline, the peer reports an incident, acknowledges one, and claims a medic:");
    for l in peer.speculative() {
        let what = match &l.action {
            SpecAction::Report { id, spec } => format!("report {:?} in zone {} as request {id}", spec.category, spec.zone),
            SpecAction::Ack { incident, version } => format!("acknowledge incident {} at version {version}", incident.id),
            SpecAction::Claim(c) => format!("claim {:?} (its owner's row seen at {:?})", c.target, c.seen),
        };
        println!("   [speculative] #{} {what}", l.seq);
    }
    tokio::time::sleep(Duration::from_millis(2_000)).await;

    // 4. back
    peer_link.set_cut(false);
    // the claim goes to its owner through student 4's reconciliation (the owners run on `host`)
    let owners = host.addr().to_string();
    let mut rec = LiveReconciler::new(PEER, client(), Box::new(move |id| (1_000..1_100).contains(&id).then(|| owners.clone())), ReconcileConfig::default());
    let (mut view, mut out) = (AllNew::default(), KeepOutbox::default());
    let r = reconnect(&mut peer, &w, &mut rec, &mut view, &mut out).await.unwrap();
    println!("\n4. peer {PEER} reconnects after {} ms offline; reconciled in {} ms:", r.offline_ms, r.total_ms);
    println!("   register again          {:>4} ms  (listed by {} servers)", r.register_ms, listed(&addrs).await);
    println!("   collect held updates    {:>4} ms  ({} from {} holder; the short one was dropped as obsolete)", r.collect_ms, r.held_got, r.holders);
    println!("   changes since index {:<3} {:>4} ms  ({} incidents, {} new to it; now up to {})", r.upto_before, r.catchup_ms, r.changes_got, r.changes_new, r.upto_after);
    println!("   send logged actions     {:>4} ms  ({} report, {} ack, {} obsolete)", r.send_ms, r.reports_sent, r.acks_sent, r.obsolete);
    let outcome = peer.log().get(claim).and_then(|l| l.settled);
    println!("   hand claims over        {:>4} ms  ({} claim to its owner through reconciliation: {outcome:?})", r.claims_ms, r.claims);
    let hs = holder.store().lock().unwrap().stats();
    println!("   holder: {} held, {} delivered, {} dropped because the ttl ended", hs.held, hs.delivered, hs.ttl_ended);
    println!("\nwhat the peer shows now (every line is in its log on disk):");
    let mut shown: Vec<&PeerUpdate> = peer.view(now_ms());
    shown.sort_by_key(|u| (u.incident.id, u.version));
    for u in shown {
        let label = if u.is_speculative() { "speculative" } else { "confirmed" };
        println!("   {:<12} {:?} {} v{} ({label})", format!("{:?}", u.kind), u.incident.spec.category, u.incident.id, u.version);
    }
    println!("still speculative: {}", peer.speculative().len());
    drop(peer);
    for n in nodes {
        n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
