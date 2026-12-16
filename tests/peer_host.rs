//! `PeerHost` (design log D103): many simulated peers behind one address, which takes both claims and
//! P2P envelopes, with each peer's directory row and P2P link kept in step.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use rescuemesh::client::{status, Client, ClientConfig};
use rescuemesh::directory::claim::RoundConfig;
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, ClientId, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::net::{encode, read_frame, write_frame};
use rescuemesh::peer::host::PeerHost;
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::msg::{Body, Envelope, IncidentAck, MsgIds, P2pFrame, PeerId, MAX_P2P_FRAME};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::*;
use rescuemesh::util::Clock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type Log = Vec<(u64, LinkEvent)>;

/// The short link times of `tests/peer_tcp.rs`: give up after 1 s, remember 5 s.
fn fast() -> TcpConfig {
    TcpConfig {
        timers: LinkTimers { first_resend_ms: 50, max_resend_ms: 200, give_up_ms: 1_000, remember_ms: 5_000 },
        connect_timeout_ms: 200,
        backoff_first_ms: 50,
        backoff_max_ms: 200,
        idle_ms: 300,
        stall_ms: 500,
        queue_age_ms: 200,
        inbox_age_ms: 500,
        ..TcpConfig::default()
    }
}

fn host_cfg() -> HostConfig {
    HostConfig { heartbeat_ms: 200, ..HostConfig::default() }
}

/// No cloud: the rows go nowhere, which these tests do not need (the three-node test has one).
fn no_servers() -> Client {
    Client::connect(&[], ClientConfig::default())
}

fn user(id: ClientId, zone: ZoneId, subscribed: Vec<ZoneId>) -> Row {
    Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed }
}

fn resource(id: ClientId, zone: ZoneId) -> Row {
    let item = ResourceItem { item: 0, kind: ResourceKind::Pump, quantity: 2, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

fn env(ids: &mut MsgIds, from: PeerId, to: PeerId) -> Envelope {
    let ack = IncidentAck { incident: RequestId { client: from, seq: 1 }, by: from, version: 1 };
    Envelope { id: ids.fresh(), from, to, hops: 0, created_ms: 0, body: Body::IncidentAck(ack) }
}

fn out(addr: &str, env: &Envelope) -> Outgoing {
    Outgoing { addr: addr.to_string(), env: env.clone() }
}

/// A `PeerHost` on a port of its own, polled once so that it is ready to send.
async fn peer_host(clock: &Clock) -> PeerHost {
    let mut p = PeerHost::start("127.0.0.1:0", None, no_servers(), host_cfg(), fast()).await.expect("listen");
    assert!(p.poll(clock.ms()).is_empty());
    p
}

/// Another process's link, serving `peer`.
async fn other(clock: &Clock, peer: PeerId) -> TcpLinks {
    let mut a = TcpLinks::start(Some("127.0.0.1:0"), fast()).await.expect("listen");
    a.add_peer(peer);
    assert!(a.poll(clock.ms()).is_empty());
    a
}

/// Polls every link every 2 ms for `ms` milliseconds: each one's events with their times.
async fn drive(links: &mut [&mut dyn PeerLink], clock: &Clock, ms: u64) -> Vec<Log> {
    let mut logs = vec![Vec::new(); links.len()];
    let end = clock.ms() + ms;
    loop {
        let now = clock.ms();
        for (link, log) in links.iter_mut().zip(logs.iter_mut()) {
            log.extend(link.poll(now).into_iter().map(|ev| (now, ev)));
        }
        if now >= end {
            return logs;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn events(log: &Log) -> Vec<LinkEvent> {
    log.iter().map(|(_, ev)| ev.clone()).collect()
}

fn received(log: &Log) -> usize {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::Received(_))).count()
}

fn delivered(log: &Log) -> usize {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::Delivered { .. })).count()
}

fn gave_up(log: &Log) -> usize {
    log.iter().filter(|(_, ev)| matches!(ev, LinkEvent::GaveUp(_))).count()
}

async fn raw_write(s: &mut TcpStream, bytes: &[u8]) {
    write_frame(s, bytes).await.expect("write");
    s.flush().await.expect("flush");
}

/// A claim by client 1 on `owner`'s item 0, as `DirectClaim` sends it.
fn claim(owner: ClientId, seq: u64) -> Vec<u8> {
    let msg = ClaimMsg::Claim { item: ResourceRef { owner, item: 0 }, request: RequestId { client: 1, seq }, attempt: 1, plan: 1, claimer: Claimer::Client(1) };
    encode(&Frame::Claim(msg))
}

/// True if the next frame read within 1 s is an answer to a claim.
async fn answered(s: &mut TcpStream) -> bool {
    let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(1), read_frame(s)).await else { return false };
    matches!(bincode::deserialize::<Frame>(&bytes), Ok(Frame::Claim(_)))
}

/// True if the other side closes the connection within 1 s.
async fn closed_by_peer(s: &mut TcpStream) -> bool {
    let mut buf = [0u8; 4096];
    let end = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        match tokio::time::timeout_at(end, s.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return true,
            Ok(Ok(_)) => continue,
            Err(_) => return false,
        }
    }
}

/// Writes `env` as one `Deliver` on a fresh connection to `addr`, and reads its `Ack`.
async fn deliver_raw(addr: &str, env: &Envelope, host: &mut PeerHost, clock: &Clock) -> Log {
    let mut s = TcpStream::connect(addr).await.unwrap();
    raw_write(&mut s, &encode(&Frame::P2p(P2pFrame::Deliver(env.clone())))).await;
    let log = drive(&mut [host], clock, 200).await.remove(0);
    let bytes = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut s)).await.expect("an Ack within 1 s").expect("a frame");
    assert!(matches!(bincode::deserialize::<Frame>(&bytes), Ok(Frame::P2p(P2pFrame::Ack { .. }))));
    log
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_address_takes_claims_and_p2p() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    assert_eq!(p.add(resource(7, 3)), 7);
    let addr = p.addr().to_string();
    assert_eq!(p.host().row(7).unwrap().addr, addr, "the row's address is the shared door");
    let claim = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(ResourceRef { owner: 7, item: 0 }, addr.clone())], RoundConfig::default()).await;
    assert!(claim.holds_all(), "a claim at the address is served");
    let mut a = other(&clock, 1).await;
    let e = env(&mut MsgIds::new(1, 1), 1, 7);
    a.send(out(&addr, &e));
    let logs = drive(&mut [&mut a, &mut p], &clock, 300).await;
    assert_eq!(events(&logs[1]), vec![LinkEvent::Received(e.clone())]);
    assert_eq!(events(&logs[0]), vec![LinkEvent::Delivered { from: 1, to: 7, id: e.id }]);
    assert_eq!(p.links().counters().adopted, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_client_host_still_skips_p2p() {
    let clock = Clock::new();
    let host = ClientHost::start("127.0.0.1:0", None, no_servers(), host_cfg()).await.unwrap();
    host.add(resource(7, 3));
    let addr = host.addr().to_string();
    let mut a = other(&clock, 1).await;
    a.send(out(&addr, &env(&mut MsgIds::new(1, 1), 1, 7)));
    let logs = drive(&mut [&mut a], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[0]), 1, "without an acceptor, P2P frames are skipped: no Ack");
    let mut s = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut s, &encode(&Frame::P2p(P2pFrame::Deliver(env(&mut MsgIds::new(1, 2), 1, 7))))).await;
    raw_write(&mut s, &claim(7, 1)).await;
    assert!(answered(&mut s).await, "a claim after a skipped P2P frame is still answered");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_peers_behind_one_address() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    for id in 1_000..1_200 {
        p.add(user(id, (id % 4) as ZoneId, vec![(id % 4) as ZoneId]));
    }
    let addr = p.addr().to_string();
    let mut a = other(&clock, 1).await;
    let mut ids = MsgIds::new(1, 1);
    for id in 1_000..1_200 {
        a.send(out(&addr, &env(&mut ids, 1, id)));
    }
    let logs = drive(&mut [&mut a, &mut p], &clock, 1_000).await;
    assert_eq!((received(&logs[1]), delivered(&logs[0])), (200, 200));
    assert_eq!(p.links().counters().adopted, 1, "one connection for all 200");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_offline_peer_gets_nothing_and_its_sends_give_up() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let paddr = p.addr().to_string();
    let mut a = other(&clock, 1).await;
    let a_addr = a.addr().unwrap().to_string();
    let (mut ids1, mut ids7) = (MsgIds::new(1, 1), MsgIds::new(7, 1));
    let before = env(&mut ids1, 1, 7);
    a.send(out(&paddr, &before));
    let logs = drive(&mut [&mut a, &mut p], &clock, 300).await;
    assert_eq!(received(&logs[1]), 1);
    // Out of coverage, twice: the row is kept (disconnected), nothing reaches it and nothing leaves it.
    p.set_online(7, false);
    p.set_online(7, false);
    assert!(p.host().row(7).is_some(), "an offline peer keeps its row");
    a.send(out(&paddr, &env(&mut ids1, 1, 7)));
    p.send(out(&a_addr, &env(&mut ids7, 7, 1)));
    let logs = drive(&mut [&mut a, &mut p], &clock, 1_300).await;
    assert_eq!((gave_up(&logs[0]), gave_up(&logs[1])), (1, 1), "both directions give up");
    assert_eq!(received(&logs[0]) + received(&logs[1]), 0);
    // Back, twice: delivered again, and what it received before is still remembered.
    p.set_online(7, true);
    p.set_online(7, true);
    a.send(out(&paddr, &env(&mut ids1, 1, 7)));
    let logs = drive(&mut [&mut a, &mut p], &clock, 300).await;
    assert_eq!((delivered(&logs[0]), received(&logs[1])), (1, 1));
    let log = deliver_raw(&paddr, &before, &mut p, &clock).await;
    assert_eq!(received(&log), 0, "an envelope received before going offline was received again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_peer_has_a_new_incarnation_and_forgets() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let paddr = p.addr().to_string();
    let e = env(&mut MsgIds::new(1, 1), 1, 7);
    assert_eq!(received(&deliver_raw(&paddr, &e, &mut p, &clock).await), 1);
    let first = p.host().row(7).unwrap().incarnation;
    p.restart(user(7, 1, vec![1]));
    assert!(p.host().row(7).unwrap().incarnation > first, "a restart is a new incarnation");
    assert_eq!(received(&deliver_raw(&paddr, &e, &mut p, &clock).await), 1, "the new process received it again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adding_a_hosted_peer_again_is_a_restart() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let paddr = p.addr().to_string();
    let e = env(&mut MsgIds::new(1, 1), 1, 7);
    assert_eq!(received(&deliver_raw(&paddr, &e, &mut p, &clock).await), 1);
    let first = p.host().row(7).unwrap().incarnation;
    p.add(user(7, 1, vec![1]));
    assert!(p.host().row(7).unwrap().incarnation > first);
    assert_eq!(received(&deliver_raw(&paddr, &e, &mut p, &clock).await), 1, "row and link agree: both started again");
}

/// A process that starts again is back in coverage: its row is sent again, so the link must take it
/// back online too, or row and link would disagree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_restarted_while_offline_is_back_online() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    p.set_online(7, false);
    p.restart(user(7, 1, vec![1]));
    let paddr = p.addr().to_string();
    let mut a = other(&clock, 1).await;
    a.send(out(&paddr, &env(&mut MsgIds::new(1, 1), 1, 7)));
    let logs = drive(&mut [&mut a, &mut p], &clock, 300).await;
    assert_eq!((delivered(&logs[0]), received(&logs[1])), (1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_leaves_or_stops_is_no_longer_served() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    p.add(user(8, 1, vec![1]));
    let paddr = p.addr().to_string();
    p.leave(7);
    p.stop(8);
    assert!(p.host().row(7).is_none(), "a peer that left has no row");
    let mut a = other(&clock, 1).await;
    let mut ids = MsgIds::new(1, 1);
    a.send(out(&paddr, &env(&mut ids, 1, 7)));
    a.send(out(&paddr, &env(&mut ids, 1, 8)));
    let logs = drive(&mut [&mut a, &mut p], &clock, 1_300).await;
    assert_eq!(gave_up(&logs[0]), 2);
    assert_eq!(received(&logs[1]), 0);
}

/// The row's half of the lifecycle (review of D103): a resource out of coverage answers no claims, as
/// its row is disconnected, and answers again once back; a stopped one answers none, and taking it
/// offline and online again does not bring its row back, because it is no longer hosted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_row_follows_the_lifecycle_too() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(resource(7, 3));
    p.add(resource(8, 3));
    let mut s = TcpStream::connect(p.addr()).await.unwrap();
    raw_write(&mut s, &claim(7, 1)).await;
    assert!(answered(&mut s).await, "online: answered");
    p.set_online(7, false);
    raw_write(&mut s, &claim(7, 2)).await;
    assert!(!answered(&mut s).await, "out of coverage: its row is disconnected and answers nothing");
    p.set_online(7, true);
    raw_write(&mut s, &claim(7, 3)).await;
    assert!(answered(&mut s).await, "back in coverage: answered again");
    p.stop(8);
    raw_write(&mut s, &claim(8, 1)).await;
    assert!(!answered(&mut s).await, "stopped: answers nothing");
    p.set_online(8, false);
    p.set_online(8, true);
    raw_write(&mut s, &claim(8, 2)).await;
    assert!(!answered(&mut s).await, "a stopped peer is not brought back by set_online");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifecycle_calls_on_an_unknown_peer_do_nothing() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let n = p.host().len();
    p.set_online(99, false);
    p.set_online(99, true);
    p.stop(99);
    p.leave(99);
    p.change(99, |r| r.zone = 3);
    assert!(p.host().row(99).is_none());
    assert_eq!(p.host().len(), n);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_garbage_first_frame_on_the_shared_door_does_not_reach_the_link() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(resource(7, 3));
    let addr = p.addr().to_string();
    let mut garbage = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut garbage, &[0xff; 16]).await;
    raw_write(&mut garbage, &claim(7, 1)).await;
    assert!(answered(&mut garbage).await, "garbage first, then a claim: the claim is answered");
    let mut admin = TcpStream::connect(&addr).await.unwrap();
    raw_write(&mut admin, &encode(&Frame::Client(ClientMsg::Admin(AdminReq::Status)))).await;
    raw_write(&mut admin, &claim(7, 2)).await;
    assert!(answered(&mut admin).await, "a client frame first, then a claim: the claim is answered");
    assert_eq!(p.links().counters().adopted, 0, "nothing reached the link");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversized_first_p2p_frame_is_refused() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let id = RequestId { client: 1, seq: 1 };
    let spec = IncidentSpec { reporter: 1, category: Category::Flooding, zone: 3, severity: 4, created_ms: 0, ttl_ms: 600_000 };
    let plan = Plan { route: vec![0; 40_000], ..Plan::default() };
    let outcome = IncidentOutcome { worker: 1, attempt: 1, plan };
    let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Planned }, changed_at: 1, outcome: Some(outcome) };
    let big = Envelope { body: Body::Summary(change), ..env(&mut MsgIds::new(1, 1), 1, 7) };
    let bytes = encode(&Frame::P2p(P2pFrame::Deliver(big)));
    assert!(bytes.len() > MAX_P2P_FRAME);
    let mut s = TcpStream::connect(p.addr()).await.unwrap();
    raw_write(&mut s, &bytes).await;
    assert!(closed_by_peer(&mut s).await, "the door closes a first P2P frame over the link's limit");
    assert_eq!(p.links().counters().adopted, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_host_can_be_driven_from_a_plain_thread() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    let mut a = other(&clock, 1).await;
    let a_addr = a.addr().unwrap().to_string();
    let thread = std::thread::spawn(move || {
        p.add(user(7, 1, vec![1]));
        p.set_online(7, false);
        p.set_online(7, true);
        p.send(out(&a_addr, &env(&mut MsgIds::new(7, 1), 7, 1)));
        let mut log = Vec::new();
        let end = Instant::now() + Duration::from_millis(500);
        while Instant::now() < end {
            log.extend(p.poll(clock.ms()));
            std::thread::sleep(Duration::from_millis(2));
        }
        (p, log)
    });
    let logs = drive(&mut [&mut a], &clock, 600).await;
    let (p, log) = thread.join().expect("the thread did not panic");
    assert_eq!(received(&logs[0]), 1);
    assert!(matches!(log[..], [LinkEvent::Delivered { from: 7, to: 1, .. }]), "{log:?}");
    drop(p);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutting_down_frees_the_port() {
    let clock = Clock::new();
    let mut p = peer_host(&clock).await;
    p.add(user(7, 1, vec![1]));
    let addr = p.addr().to_string();
    p.shutdown();
    let started = Instant::now();
    loop {
        match PeerHost::start(&addr, None, no_servers(), host_cfg(), fast()).await {
            Ok(_) => break,
            Err(err) => {
                assert!(started.elapsed() < Duration::from_secs(1), "the port is still taken after 1 s: {err}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// End to end on three real nodes
// ---------------------------------------------------------------------------

/// Three nodes in directory mode over loopback, as in `tests/directory_roles.rs`, with the directory
/// at a tenth of its default timers (heartbeat 200 ms, expiry 600 ms).
struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-peerhost-{name}-{}", std::process::id()));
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
            cfg.dir_heartbeat_ms = 200;
            cfg.dir_expiry_ms = 600;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.dir_settled), "all nodes ready").await;
        c
    }

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        for _ in 0..300 {
            let mut st = Vec::new();
            for a in &self.addrs {
                if let Some(s) = status(a).await {
                    st.push(s);
                }
            }
            if cond(&st) {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for: {what}");
    }

    fn client(&self) -> Client {
        Client::connect(&self.addrs, ClientConfig { timeout_ms: 400, max_timeout_ms: 1_000, deadline_ms: 30_000 })
    }

    async fn stop(self) {
        for h in self.handles {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The team plan's end-to-end test for this role: peers on two client "machines" register through
/// `PeerHost`, find a zone's listeners through the directory, and reach each one directly at its row's
/// address; a claim on a resource of one of them works at the same address.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_then_p2p_on_three_real_nodes() {
    let cluster = Cluster::start("e2e").await;
    let clock = Clock::new();
    let mut p1 = PeerHost::start("127.0.0.1:0", None, cluster.client(), host_cfg(), fast()).await.unwrap();
    let mut p2 = PeerHost::start("127.0.0.1:0", None, cluster.client(), host_cfg(), fast()).await.unwrap();
    p1.poll(clock.ms());
    p2.poll(clock.ms());
    for id in 101..=120 {
        let z = (id % 4) as ZoneId;
        // 101 owns a pump and listens to its zone too.
        p1.add(if id == 101 { Row { subscribed: vec![z], ..resource(id, z) } } else { user(id, z, vec![z]) });
    }
    for id in 201..=220 {
        let z = (id % 4) as ZoneId;
        p2.add(user(id, z, vec![z]));
    }
    // The directory lists zone 1's listeners: five on each host, 101 among them.
    let client = cluster.client();
    let mut listeners = Vec::new();
    for _ in 0..100 {
        listeners = client.dir_query(Query::Listening(1)).await.map(|a| a.rows).unwrap_or_default();
        if listeners.len() == 10 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(listeners.len(), 10, "{listeners:?}");
    assert!(listeners.iter().all(|r| r.addr == p1.addr() || r.addr == p2.addr()), "every row's address is its host's shared door");
    assert!(listeners.iter().any(|r| r.id == 101));
    // Peer 202 tells every listener directly, at the address its row gives. A send counts from the
    // link's last poll, so both are polled now: the directory wait above must not eat the give-up time.
    p1.poll(clock.ms());
    p2.poll(clock.ms());
    let mut ids = MsgIds::new(202, 1);
    for r in &listeners {
        p2.send(out(&r.addr, &env(&mut ids, 202, r.id)));
    }
    let logs = drive(&mut [&mut p1, &mut p2], &clock, 1_000).await;
    let got: BTreeSet<PeerId> = logs.iter().flatten().filter_map(|(_, ev)| if let LinkEvent::Received(e) = ev { Some(e.to) } else { None }).collect();
    assert_eq!(got, listeners.iter().map(|r| r.id).collect::<BTreeSet<_>>(), "every listener received it");
    assert_eq!(delivered(&logs[1]), 10);
    // A claim on 101's pump, at the same address that took its P2P envelope.
    let claim = DirectClaim::run(1, RequestId { client: 1, seq: 1 }, 1, &[(ResourceRef { owner: 101, item: 0 }, p1.addr().to_string())], RoundConfig::default()).await;
    assert!(claim.holds_all());
    // The three copies of the directory agree.
    cluster.wait(|st| st.len() == 3 && st.iter().all(|s| s.dir_settled && s.dir_hash == st[0].dir_hash), "the three copies to agree").await;
    p1.shutdown();
    p2.shutdown();
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_discovered_peer_claims_from_a_direct_offer_after_the_cloud_stops() {
    use rescuemesh::peer::workload::{PeerWorld, WorldConfig, OFFER_TTL_MS};
    let cluster = Cluster::start("resource-offer").await;
    let clock = Clock::new();
    let mut hosts = Vec::new();
    for row in [resource(101, 2), user(202, 2, vec![2])] {
        let mut link = PeerHost::start("127.0.0.1:0", None, cluster.client(), host_cfg(), fast()).await.unwrap();
        let id = link.add(row);
        let row = link.host().row(id).unwrap();
        let mut world = PeerWorld::new(link, WorldConfig::default());
        world.add_peer(id, row.incarnation, row.zone, &row.addr);
        hosts.push(world);
    }
    let listener = cluster.client();
    let deadline = Instant::now() + Duration::from_secs(5);
    let audience = loop {
        if let Ok(answer) = listener.dir_query(Query::Listening(2)).await {
            if answer.rows.iter().any(|row| row.id == 202) {
                break answer.rows.into_iter().map(|row| (row.id, row.addr)).collect();
            }
        }
        assert!(Instant::now() < deadline, "subscription failed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    hosts[0].set_listeners(2, audience);
    cluster.stop().await;
    let row = hosts[0].link().host().row(101).unwrap();
    let start = clock.ms();
    for host in &mut hosts { host.poll(start); }
    assert_eq!(hosts[0].publish_resources(&row, start), 1);
    let candidates = loop {
        let now = clock.ms();
        for host in &mut hosts { host.poll(now); }
        let items = hosts[1].offered_resources(202, now);
        if !items.is_empty() { break items; }
        assert!(now < start + 3000, "offer failed to reach its subscriber");
        tokio::time::sleep(Duration::from_millis(2)).await;
    };
    assert_eq!(candidates, vec![(ResourceRef { owner: 101, item: 0 }, row.addr)]);
    let mut claim = DirectClaim::run(202, RequestId { client: 202, seq: 1 }, 1, &candidates, RoundConfig::default()).await;
    assert!(claim.holds_all());
    assert!(!hosts[0].link().host().row(101).unwrap().resources[0].available);
    claim.release().await;
    assert!(hosts[1].offered_resources(202, start + OFFER_TTL_MS).is_empty());
    for host in hosts { host.into_link().shutdown(); }
}
