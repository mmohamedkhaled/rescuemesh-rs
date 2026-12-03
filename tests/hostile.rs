//! What the servers do with frames no honest client or server sends (design log D166): frames with extreme
//! values in every field, frames with flipped bits, noise, and frames from a "server" that is not part of
//! the cluster. A server must not stop, must not stop serving others, and the three must still agree.
//!
//! Nothing here is authenticated, so a connection that claims to be one of the three servers is outside
//! the model (as a server that lies is): such frames are not generated.

use std::path::PathBuf;
use std::time::Duration;

use rescuemesh::client::{status, Client, ClientConfig};
use rescuemesh::directory::claim::RoundConfig;
use rescuemesh::directory::msg::{Caps, ClaimMsg, Claimer, DirMsg, Filter, Query, RefuseReason, ResourceItem, ResourceRef, Role, Row, Update};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::net::{encode, write_frame};
use rescuemesh::node::{self, NodeConfig, NodeHandle, ResourceSource};
use rescuemesh::peer::msg::{Body, Dissem, Envelope, IncidentAck, MsgId, P2pFrame};
use rescuemesh::peer::net::{TcpConfig, TcpLinks};
use rescuemesh::peer::workload::{PeerWorld, WorldConfig};
use rescuemesh::types::*;
use rescuemesh::util::SplitMix64;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

/// The client whose requests must be served whatever the others send.
const HONEST: u64 = 1_234_567;

struct Cluster {
    addrs: Vec<String>,
    handles: Vec<NodeHandle>,
    dir: PathBuf,
}

impl Cluster {
    async fn start(name: &str, resources: ResourceSource) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rescuemesh-hostile-{name}-{}", std::process::id()));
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
            cfg.resources = resources;
            cfg.dir_heartbeat_ms = 200;
            cfg.dir_expiry_ms = 600;
            handles.push(node::start(cfg, listener).unwrap());
        }
        let c = Cluster { addrs, handles, dir };
        c.wait(|st| st.iter().filter(|s| s.ready).count() == 3, "three ready nodes").await;
        c
    }

    async fn wait(&self, cond: impl Fn(&[NodeStatus]) -> bool, what: &str) -> Vec<NodeStatus> {
        let mut st = Vec::new();
        for _ in 0..400 {
            st.clear();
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
        panic!("timed out waiting for: {what}\n{st:#?}");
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

/// Numbers where arithmetic goes wrong, and ordinary ones.
fn num(r: &mut SplitMix64) -> u64 {
    match r.below(9) {
        0 => 0,
        1 => 1,
        2 => u64::MAX,
        3 => u64::MAX - 1,
        4 => i64::MAX as u64,
        5 => u32::MAX as u64,
        6 => r.below(8),
        7 => rescuemesh::util::now_ms(),
        _ => r.next_u64(),
    }
}

fn small(r: &mut SplitMix64) -> u32 {
    [0, 1, 2, 7, u32::MAX, u32::MAX - 1, 1 << 31][r.below(7) as usize]
}

fn request(r: &mut SplitMix64) -> RequestId {
    RequestId { client: num(r), seq: num(r) }
}

fn zone(r: &mut SplitMix64) -> ZoneId {
    [0, 1, 255, 256, u16::MAX][r.below(5) as usize]
}

fn spec(r: &mut SplitMix64) -> IncidentSpec {
    IncidentSpec {
        reporter: num(r),
        category: Category::ALL[r.below(Category::ALL.len() as u64) as usize],
        zone: zone(r),
        severity: [0, 1, 5, 6, u8::MAX][r.below(5) as usize],
        created_ms: num(r),
        ttl_ms: num(r),
    }
}

fn plan(r: &mut SplitMix64) -> Plan {
    let items = (0..r.below(4)).map(|_| PlanItem { resource: num(r), version: num(r), kind: ResourceKind::ALL[r.below(10) as usize], zone: zone(r), eta: small(r) }).collect();
    Plan { priority: small(r), items, route: (0..r.below(5)).map(|_| zone(r)).collect(), actions: vec![], unmet: vec![ResourceKind::Pump], rounds: small(r) }
}

fn row(r: &mut SplitMix64) -> Row {
    let items = (0..r.below(3)).map(|_| ResourceItem { item: small(r), kind: ResourceKind::Pump, quantity: small(r), available: r.below(2) == 0 }).collect();
    Row {
        id: num(r),
        incarnation: num(r),
        version: num(r),
        role: Role::Resource,
        zone: zone(r),
        caps: Caps::kind(ResourceKind::Pump),
        addr: ["", "127.0.0.1:1", "not an address", "[::]:0", "\u{0}"][r.below(5) as usize].into(),
        resources: items,
        subscribed: (0..r.below(3)).map(|_| zone(r)).collect(),
    }
}

/// A client's frame of any kind except the control plane (which an operator uses).
fn client_frame(r: &mut SplitMix64) -> Frame {
    let op = |r: &mut SplitMix64| match r.below(7) {
        0 | 1 => ClientOp::SubmitIncident(spec(r)),
        2 => ClientOp::OfferResource(ResourceSpec { owner: num(r), kind: ResourceKind::Pump, zone: zone(r), quantity: small(r), ttl_ms: num(r) }),
        3 => ClientOp::GetStatus(request(r)),
        4 => ClientOp::ChangesSince { since: num(r), zones: (0..r.below(3)).map(|_| zone(r)).collect(), limit: small(r) },
        5 => ClientOp::ClaimTask { task: TaskRef { incident: request(r), index: r.next_u64() as _ }, claimer: num(r), acted: r.below(2) == 0 },
        _ => ClientOp::ReleaseTask { task: TaskRef { incident: request(r), index: r.next_u64() as _ }, claimer: num(r), claim: request(r) },
    };
    Frame::Client(match r.below(10) {
        0..=3 => ClientMsg::Request { id: request(r), op: op(r) },
        4 => ClientMsg::Take { request: request(r), worker: r.next_u64() as NodeId, attempt: small(r), plan: plan(r) },
        5 => ClientMsg::NotTaken { request: request(r), worker: r.next_u64() as NodeId, attempt: small(r), plan: plan(r) },
        6 => ClientMsg::Dir(DirMsg::Update(Update::Publish(row(r)))),
        7 => ClientMsg::Dir(DirMsg::Update(Update::Leave { id: num(r), incarnation: num(r), version: num(r) })),
        8 => ClientMsg::Dir(DirMsg::Query { qid: num(r), query: if r.below(2) == 0 { Query::InZone(zone(r)) } else { Query::WithCaps { caps: Caps::NONE, zone: Some(zone(r)) } } }),
        _ => ClientMsg::Dir(DirMsg::Subscribe { sid: num(r), filter: Filter { zone: Some(zone(r)), listening: Some(zone(r)), ..Filter::default() } }),
    })
}

/// Frames that say they come from a server, of one that does not exist.
fn stranger_frame(r: &mut SplitMix64) -> Frame {
    let from = [0, 4, 77, 255][r.below(4) as usize];
    // Half of them about the honest client's requests.
    let request = |r: &mut SplitMix64| if r.below(2) == 0 { RequestId { client: HONEST, seq: 1 + r.below(40) } } else { request(r) };
    let msg = match r.below(5) {
        0 => PeerMsg::Bid(Bid { request: request(r), attempt: 1 + r.below(3) as u32, round: small(r), entry: BidEntry { node: from, cost: 0, sample_version: 0, nonce: 0 }, exclude: Some(1 + r.below(3) as NodeId) }),
        1 => PeerMsg::NoBid { request: request(r), attempt: small(r), exclude: None, full: true, critical: true },
        2 => PeerMsg::AlreadyTaken { request: request(r), worker: from, attempt: small(r), plan: plan(r) },
        3 => PeerMsg::Ping { seq: num(r), sent_us: num(r) },
        _ => PeerMsg::Pong { seq: num(r), sent_us: num(r) },
    };
    Frame::Peer { from, msg }
}

/// What must never be generated by flipping bits: the control plane, and a frame that says it is from one
/// of the three servers.
fn out_of_model(bytes: &[u8]) -> bool {
    matches!(bincode::deserialize::<Frame>(bytes), Ok(Frame::Client(ClientMsg::Admin(_)) | Frame::Peer { from: 1..=3, .. }))
}

/// `frame` as it is on the wire, or with bits flipped, or noise instead of it.
fn spoiled(r: &mut SplitMix64, frame: &Frame) -> Vec<u8> {
    let mut bytes = encode(frame);
    if r.below(3) == 0 {
        for _ in 0..1 + r.below(4) {
            let at = r.below(bytes.len() as u64) as usize;
            bytes[at] ^= 1 << r.below(8);
        }
    }
    if r.below(50) == 0 {
        bytes = (0..r.below(300)).map(|_| r.next_u64() as u8).collect();
    }
    bytes
}

/// Sends `frames` frames of `make` to `addrs`, over many connections that nobody reads.
async fn attack(addrs: &[String], seed: u64, frames: usize, make: impl Fn(&mut SplitMix64) -> Frame) -> usize {
    let mut r = SplitMix64::new(seed);
    let mut sent = 0;
    while sent < frames {
        let addr = &addrs[r.below(addrs.len() as u64) as usize];
        let Ok(mut s) = TcpStream::connect(addr).await else { panic!("{addr} does not accept connections any more") };
        for _ in 0..1 + r.below(60) {
            let frame = make(&mut r);
            let bytes = spoiled(&mut r, &frame);
            if out_of_model(&bytes) {
                continue;
            }
            sent += 1;
            if write_frame(&mut s, &bytes).await.is_err() {
                break;
            }
            if r.below(200) == 0 {
                // Cut in the middle of a frame.
                let _ = s.write_all(&[0, 0, 1, 0, 9, 9]).await;
                break;
            }
        }
        let _ = s.flush().await;
    }
    sent
}

fn incident(seq: u64) -> ClientOp {
    ClientOp::SubmitIncident(IncidentSpec { reporter: 1, category: Category::ALL[(seq % 7) as usize], zone: (seq * 13 % 256) as ZoneId, severity: 2, created_ms: rescuemesh::util::now_ms(), ttl_ms: 60_000 })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_frames_do_not_stop_the_servers_or_make_them_differ() {
    for (name, source) in [("dir", ResourceSource::Directory), ("cloud", ResourceSource::Cloud)] {
        let c = Cluster::start(name, source).await;
        let host = if source == ResourceSource::Directory {
            let cfg = HostConfig { heartbeat_ms: 200, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false };
            let host = ClientHost::start("127.0.0.1:0", None, c.client(), cfg).await.unwrap();
            for i in 0..40 {
                let item = ResourceItem { item: 0, kind: ResourceKind::ALL[(i % 10) as usize], quantity: 2, available: true };
                host.add(Row { id: 5_000 + i, incarnation: 1, version: 1, role: Role::Resource, zone: (i * 7 % 256) as ZoneId, caps: Caps::kind(item.kind), addr: String::new(), resources: vec![item], subscribed: vec![] });
            }
            Some(host)
        } else {
            None
        };
        let client = c.client();
        let seeds: u64 = std::env::var("RM_HOSTILE_SEEDS").map_or(4, |v| v.parse().expect("a number"));
        let mut attackers = Vec::new();
        for seed in 0..seeds {
            let addrs = c.addrs.clone();
            attackers.push(tokio::spawn(async move { attack(&addrs, 0xD166 + seed, 1_500, |r| if r.below(5) == 0 { stranger_frame(r) } else { client_frame(r) }).await }));
        }
        // An honest client is served all the while.
        for seq in 1..=20 {
            let r = client.request(RequestId { client: HONEST, seq }, incident(seq)).await.unwrap_or_else(|e| panic!("{name}: request {seq} under attack: {e:?}"));
            assert!(matches!(r.result, OpResult::Plan { worker: 1..=3, .. }), "{name}: {:?}", r.result);
            assert!(r.latency_us < 4_000_000, "{name}: request {seq} took {} ms", r.latency_us / 1_000);
        }
        for a in attackers {
            assert!(a.await.unwrap() >= 1_500);
        }
        for seq in 21..=30 {
            let r = client.request(RequestId { client: HONEST, seq }, incident(seq)).await.unwrap_or_else(|e| panic!("{name}: request {seq} after the attack: {e:?}"));
            assert!(matches!(r.result, OpResult::Plan { worker: 1..=3, .. }));
        }
        let st = c.wait(|st| st.len() == 3 && st.iter().all(|s| s.ready && s.applied == st[0].applied && s.state_hash == st[0].state_hash && s.log_backlog == 0), "the replicas to agree").await;
        assert!(st.iter().all(|s| s.suspected.is_empty() && s.strangers > 0));
        if let Some(h) = host {
            h.shutdown();
        }
        c.stop().await;
    }
}

/// Claims and their answers with extreme values, for any item but the honest one.
fn claim_frame(r: &mut SplitMix64) -> Frame {
    let item = ResourceRef { owner: [5_000, 5_001, num(r)][r.below(3) as usize], item: [0, 1, small(r)][r.below(3) as usize] };
    let item = if item.owner == HONEST { ResourceRef { owner: 1, ..item } } else { item };
    let claimer = if r.below(2) == 0 { Claimer::Server(r.next_u64() as NodeId) } else { Claimer::Client(num(r)) };
    let (request, attempt, plan) = (request(r), small(r), small(r));
    Frame::Claim(match r.below(7) {
        0 | 1 => ClaimMsg::Claim { item, request, attempt, plan, claimer },
        2 => ClaimMsg::Release { item, request, attempt, plan, claimer },
        3 => ClaimMsg::Granted { item, request, attempt, plan, lease_ms: num(r), version: num(r) },
        4 => ClaimMsg::Refused { item, request, attempt, plan, reason: RefuseReason::Contested, version: num(r), held_for_ms: num(r) },
        5 => ClaimMsg::Speculative { item, request, claimer, seen: (num(r), num(r)), acted: r.below(2) == 0, left_ms: num(r) },
        _ => ClaimMsg::Withdraw { item, request, claimer },
    })
}

/// Envelopes with extreme values, to the peers of the test and to others. Nobody vouches for an envelope,
/// so one about the honest peers' incidents would simply be believed: those are left alone.
fn p2p_frame(r: &mut SplitMix64) -> Frame {
    let peer = |r: &mut SplitMix64| if r.below(4) == 0 { num(r) } else { 1 + r.below(12) };
    let summary = |r: &mut SplitMix64| {
        let id = RequestId { client: 1_000 + num(r) % 1_000_000, seq: num(r) };
        let status = IncidentStatus::Open;
        let outcome = (r.below(2) == 0).then(|| IncidentOutcome { worker: r.next_u64() as NodeId, attempt: small(r), plan: plan(r) });
        IncidentChange { incident: Incident { id, spec: spec(r), status }, changed_at: num(r), outcome }
    };
    let body = match r.below(6) {
        0 | 1 => Body::Summary(summary(r)),
        2 => Body::IncidentAck(IncidentAck { incident: request(r), by: peer(r), version: num(r) }),
        3 | 4 => {
            let addr = ["127.0.0.1:1", "", "not an address", "127.0.0.1:99999"];
            let part = (0..r.below(6)).map(|_| (peer(r), addr[r.below(4) as usize].to_string())).collect();
            Body::Disseminate(Dissem { summary: summary(r), origin: peer(r), origin_addr: addr[r.below(4) as usize].into(), part })
        }
        _ => Body::ResourceOffer(row(r)),
    };
    let id = MsgId { origin: peer(r), incarnation: num(r), seq: num(r) };
    if r.below(8) == 0 {
        return Frame::P2p(P2pFrame::Ack { from: peer(r), to: peer(r), id });
    }
    Frame::P2p(P2pFrame::Deliver(Envelope { id, from: peer(r), to: peer(r), hops: [0, 1, 2, 4, 15, 16, u8::MAX][r.below(7) as usize], created_ms: num(r), body }))
}

/// A resource owner keeps granting: the claim of an honest client on an item nobody attacks is answered
/// while every other item is fought over with nonsense.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_claims_do_not_stop_an_owner() {
    let servers = Client::connect(&[], ClientConfig::default());
    let host = ClientHost::start("127.0.0.1:0", None, servers, HostConfig { heartbeat_ms: 200, ..HostConfig::default() }).await.unwrap();
    for owner in [5_000, 5_001, HONEST] {
        let items = (0..2).map(|item| ResourceItem { item, kind: ResourceKind::Pump, quantity: 1, available: true }).collect();
        host.add(Row { id: owner, incarnation: 1, version: 1, role: Role::Resource, zone: 1, caps: Caps::kind(ResourceKind::Pump), addr: String::new(), resources: items, subscribed: vec![] });
    }
    let addr = host.addr().to_string();
    let seeds: u64 = std::env::var("RM_HOSTILE_SEEDS").map_or(4, |v| v.parse().expect("a number"));
    let attackers: Vec<_> = (0..seeds)
        .map(|seed| {
            let addrs = vec![addr.clone()];
            tokio::spawn(async move { attack(&addrs, 0xC1A + seed, 20_000, claim_frame).await })
        })
        .collect();
    let mut seq = 0;
    loop {
        let over = attackers.iter().all(|a| a.is_finished());
        seq += 1;
        let item = (ResourceRef { owner: HONEST, item: (seq % 2) as u32 }, addr.clone());
        for tries in 0.. {
            let mut c = DirectClaim::run(9, RequestId { client: 9, seq }, 1, &[item.clone()], RoundConfig::default()).await;
            let held = c.holds_all();
            // The release of the claim before may still be on its way, on another connection.
            let why = c.round.refusals();
            assert!(held || (tries < 100 && why.iter().all(|r| r.reason == RefuseReason::Held)), "claim {seq}: {:?}, refused {why:?}", c.round.state());
            c.release().await;
            if held {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if over {
            break;
        }
    }
    for a in attackers {
        assert!(a.await.unwrap() >= 20_000);
    }
    assert!(host.storage_error().is_none());
    host.shutdown();
}

/// Peers keep telling each other: twelve peers of one zone, whose listener takes nonsense all the while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_envelopes_do_not_stop_the_peers() {
    let mut links = TcpLinks::start(Some("127.0.0.1:0"), TcpConfig::default()).await.unwrap();
    (1..=12).for_each(|id| links.add_peer(id));
    let addr = links.addr().unwrap().to_string();
    let mut w = PeerWorld::new(links, WorldConfig::default());
    for id in 1..=12 {
        w.add_peer(id, 1, 5, &addr);
    }
    w.set_listeners(5, (1..=12).map(|id| (id, addr.clone())).collect());
    let seeds: u64 = std::env::var("RM_HOSTILE_SEEDS").map_or(4, |v| v.parse().expect("a number"));
    let attackers: Vec<_> = (0..seeds)
        .map(|seed| {
            let addrs = vec![addr.clone()];
            tokio::spawn(async move { attack(&addrs, 0xE27 + seed, 10_000, p2p_frame).await })
        })
        .collect();
    let clock = rescuemesh::util::Clock::new();
    let mut told = Vec::new();
    let mut quiet = None;
    loop {
        let now = clock.ms();
        w.poll(now);
        w.expire(now);
        if told.len() < 24 || (quiet.is_none() && told.len() < 200) {
            // One report after the other: told by peer 1 to 12 in turn.
            let reporter = 1 + told.len() as u64 % 12;
            let id = RequestId { client: reporter, seq: 1 + told.len() as u64 };
            let spec = IncidentSpec { reporter, category: Category::Flooding, zone: 5, severity: 3, created_ms: now, ttl_ms: 600_000 };
            let change = IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Open }, changed_at: 1 + told.len() as u64, outcome: None };
            assert!(w.cloud(reporter, &change, now).is_news());
            told.push(id);
        }
        if attackers.iter().all(|a| a.is_finished()) {
            let since = *quiet.get_or_insert(now);
            let missing = told.iter().map(|id| (1..=12).filter(|p| w.view(*p).unwrap().version(*id) == 0).count()).sum::<usize>();
            if missing == 0 && told.len() >= 24 {
                break;
            }
            assert!(now < since + 30_000, "{missing} of {} summaries missing 30 s after the last hostile envelope; {:?}; {:?}; {:?}", told.len() * 12, w.link().counters(), w.stats(), w.gossip_stats());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for a in attackers {
        assert!(a.await.unwrap() >= 10_000);
    }
}
