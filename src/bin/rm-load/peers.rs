//! `rm-load --peers N`: the Phase 2 workload (design log D152). N peers, each a directory client with its
//! own incident view, run alongside the Phase 1 users against the real cloud. Each peer, in a loop with
//! a think time, picks one operation by weight (`--peer-mix`):
//!
//! - **report** an incident in its zone through the cloud and tell its zone the plan over P2P; a share
//!   (`--crash-before-take`) crash between the plan and `Take`, and retry after `--crash-retry-ms`
//!   (design log D150);
//! - **claim** a free resource of its zone straight from its owner (`DirectClaim`), and release it;
//! - **move** to another zone (its row and its subscribed zone change);
//! - go **offline** for `--peer-offline-ms` and come back: its row stops and returns, the P2P link
//!   holds what it gave up on, and on return the peer reads `changes_since` from where it left off.
//!
//! Registering and subscribing happen at the start: every peer's row lists its zone as subscribed,
//! and the workload keeps one directory subscription per zone (`Filter::listening`), which gives the
//! P2P layer each zone's listeners. P2P runs on the fake network (`SimLinks`, on the wall clock; the
//! default) or on student 1's TCP link (`--p2p tcp`, D102). Over TCP the peers live in student 1's
//! `PeerHost` (D103): one listener per process takes their claims and their P2P, so peers in different
//! `rm-load` processes (the lab's client PCs) reach each other at their rows' address (D141). On either
//! link a peer's row and its place on the link change together, in the world's thread (D159).
//! `peer::workload` has the world: zone dissemination (`peer::gossip`, `--gossip`, D110-D115) and the
//! held updates.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rescuemesh::client::{Client, ClientConfig, Subscription};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, Query, ResourceItem, ResourceRef, Role, Row};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::directory::Filter;
use rescuemesh::peer::host::PeerHost;
use rescuemesh::peer::link::LinkTimers;
use rescuemesh::peer::net::TcpConfig;
use rescuemesh::peer::sim::{SimFaults, SimLinks};
use rescuemesh::peer::workload::{PeerWorld, WorldConfig, WorldSnapshot};
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::stats::{summarize, Summary};
use rescuemesh::types::*;
use rescuemesh::util::{mix, now_ms, SplitMix64};

/// The operations, in `--peer-mix` order.
const OPS: [&str; 5] = ["report", "claim", "move", "offline", "offer"];

#[derive(Clone, Debug)]
pub struct PeerLoad {
    pub peers: usize,
    /// Peers are spread over the first `zones` zones, so that each zone has several.
    pub zones: u16,
    pub think_ms: f64,
    /// The optional fifth weight enables peer-owned resource advertisements.
    pub mix: [u64; 5],
    pub offline_ms: u64,
    pub crash_share: f64,
    pub crash_retry_ms: u64,
    pub fanout: usize,
    /// Zone dissemination (design log D110-D115): the split list (the design) or random push (the comparison).
    pub gossip: rescuemesh::peer::gossip::Mode,
    pub hop_limit: u8,
    pub ack_timeout_ms: u64,
    /// P2P frames lost on SimLinks, per mille.
    pub loss_permille: u32,
    pub transport: Transport,
    /// Over TCP: how many worlds, each with its own thread and its own host (design log D164).
    pub threads: usize,
    /// How long the P2P layer may settle after the last operation.
    pub settle_ms: Option<u64>,
    /// Where the worlds' end is written, for `rm-load worlds` (peers spread over several processes).
    pub world_out: Option<PathBuf>,
}

/// Which P2P link the peers use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Transport {
    /// The fake network in this process (D101).
    Sim,
    /// Student 1's TCP link (D102) in their `PeerHost` (D103): one listener for every peer of this
    /// process, for claims and P2P, at `listen`, advertised in the peers' rows as `advertise` (default:
    /// the bound address).
    Tcp { listen: String, advertise: Option<String> },
}

impl Transport {
    fn name(&self) -> &'static str {
        match self {
            Transport::Sim => "sim",
            Transport::Tcp { .. } => "tcp",
        }
    }
}

impl PeerLoad {
    pub fn usage() -> &'static str {
        "\
the Phase 2 workload (design log D152; directory mode, --resource-clients N):
  --peers N            run N peers next to the users: each registers, subscribes to its zone, reports
                       incidents, claims, moves zones and goes offline and back
  --peer-zones K       peers live in the first K zones (default 16)
  --peer-think-ms MS   mean think time between a peer's operations (default 500)
  --peer-mix R,C,M,O[,A]   weights of report, claim, move, offline, advertise a resource
                       (default 70,10,10,10,0; e.g. 40,30,0,0,30 exercises offers and direct claims)
  --peer-offline-ms MS how long a peer stays offline (default 3000)
  --crash-before-take F  share of reports whose client crashes before Take and retries (default 0)
  --crash-retry-ms MS  when that client retries (default 4000: after the servers' 2 s take timeout)
  --fanout N           parts a zone's listener list is split into, or random targets per hop (default 8)
  --gossip split|random  zone dissemination: the split list (default) or random push (the comparison)
  --hop-limit N        deepest forward of one dissemination (default 4)
  --ack-timeout-ms MS  when the origin repairs listeners that have not acknowledged (default 7000)
  --p2p-loss PCT       P2P frames lost on the fake network (default 0)
  --p2p sim|tcp        the P2P link: the fake network in this process (default), or the TCP link (D102)
  --p2p-listen ADDR    with tcp: where the peers' host listens, for claims and P2P (default 127.0.0.1:0)
  --p2p-advertise ADDR with tcp: the address other machines reach it at (default: the bound address)
  --peer-threads K     with tcp: split the peers over K threads, each with its own host on the next port
                       (default 1; one thread carries about 125,000 P2P envelopes a second, design log D164)
  --peer-settle-ms MS  how long messages may still arrive after the last operation (default 2500, with --p2p-loss 8000)
  --world-out FILE     write what every peer knows at the end; `rm-load worlds FILE...` then gives delivery and
                       agreement over several processes, which none of them can tell alone
"
    }

    pub fn from_args(args: &rescuemesh::util::Args) -> Option<PeerLoad> {
        let peers: usize = args.num("peers", 0);
        if peers == 0 {
            return None;
        }
        let weights = args.list("peer-mix");
        let mut mix = [70, 10, 10, 10, 0];
        if !weights.is_empty() {
            let parsed: Option<Vec<u64>> = weights.iter().map(|v| v.parse().ok()).collect();
            match parsed.as_deref() {
                Some(v) if (4..=5).contains(&v.len()) && v.iter().try_fold(0u64, |sum, w| sum.checked_add(*w)).is_some_and(|sum| sum > 0) => {
                    mix[..v.len()].copy_from_slice(v);
                }
                _ => {
                    eprintln!("--peer-mix requires four or five nonnegative weights with a positive total that fits in u64");
                    std::process::exit(2);
                }
            }
        }
        Some(PeerLoad {
            peers,
            zones: args.num::<u16>("peer-zones", 16).clamp(1, rescuemesh::planner::ZONES),
            think_ms: args.num("peer-think-ms", 500.0),
            mix,
            offline_ms: args.num("peer-offline-ms", 3_000),
            crash_share: args.num("crash-before-take", 0.0),
            crash_retry_ms: args.num("crash-retry-ms", 4_000),
            fanout: args.num("fanout", 8),
            gossip: match args.string("gossip", "split").parse() {
                Ok(m) => m,
                Err(_) => {
                    eprintln!("--gossip is split or random");
                    std::process::exit(2);
                }
            },
            hop_limit: args.num("hop-limit", 4),
            ack_timeout_ms: args.num("ack-timeout-ms", 7_000),
            loss_permille: (args.num::<f64>("p2p-loss", 0.0) * 10.0) as u32,
            transport: match args.string("p2p", "sim").as_str() {
                "tcp" => Transport::Tcp { listen: args.string("p2p-listen", "127.0.0.1:0"), advertise: args.get("p2p-advertise").map(|a| a.to_string()) },
                "sim" => Transport::Sim,
                other => {
                    eprintln!("--p2p is sim or tcp, not {other}");
                    std::process::exit(2);
                }
            },
            threads: match args.num("peer-threads", 1usize) {
                0 => 1,
                k if k > 1 && args.string("p2p", "sim") != "tcp" => {
                    eprintln!("--peer-threads needs --p2p tcp: the fake network is one thread's");
                    std::process::exit(2);
                }
                k => k.min(peers),
            },
            settle_ms: args.get("peer-settle-ms").map(|s| s.parse().expect("peer-settle-ms")),
            world_out: args.get("world-out").map(PathBuf::from),
        })
    }
}

/// One peer operation, for `peers.csv`.
#[derive(Clone)]
struct Rec {
    /// Milliseconds from the end of the warm-up.
    t_ms: f64,
    peer: u64,
    op: &'static str,
    ok: bool,
    latency_ms: f64,
    /// For a report: the attempt of the plan taken; for a crash: the retry's attempt.
    attempt: u32,
}

/// What the peers did in one run, in `summary.json` (`peers`) and at the end of `runs.csv`.
#[derive(serde::Serialize, Default, Clone, Debug)]
pub struct PeerSummary {
    pub resource_offers_sent: u64,
    pub resource_offers_received: u64,
    pub claims_from_peer_offers: u64,
    /// "sim" or "tcp".
    pub transport: String,
    pub peers: usize,
    pub zones: u16,
    pub ops: BTreeMap<String, u64>,
    pub reports: u64,
    pub reports_failed: u64,
    /// Reports answered inside the measured window, per second: the cloud load the peers add.
    pub report_rps: f64,
    /// Time from a report to its plan, through the cloud.
    pub report_ms: Summary,
    /// Time from a summary's creation to its receipt by a peer, P2P: straight from its sender, and
    /// through the pending store (the receiver was offline).
    pub p2p_ms: Summary,
    pub p2p_held_ms: Summary,
    /// Clients that crashed before `Take` (D150), and the time from the plan they never took to the
    /// plan their retry got; the highest attempt a retry got.
    pub crashes: u64,
    pub crash_retry_ms: Summary,
    pub crash_retry_attempt_max: u32,
    pub crash_retries_failed: u64,
    /// Plans refused by the cloud after they were taken (TakeRefused), and those asked again.
    pub takes_refused: u64,
    pub refused_retried: u64,
    pub claims: u64,
    pub claims_granted: u64,
    pub claims_refused: u64,
    pub claims_no_resource: u64,
    pub moves: u64,
    pub offline: u64,
    /// The `changes_since` read on return, and the incidents it brought.
    pub reconnect_ms: Summary,
    pub changes_received: u64,
    // The P2P layer (`peer::workload::WorldStats`, `SimCounters`).
    pub summaries_sent: u64,
    pub acks_sent: u64,
    pub received: u64,
    pub news: u64,
    pub duplicates: u64,
    /// Summaries received that were not news, per summary received.
    pub duplicate_rate: f64,
    /// P2P frames on the wire (each copy, acks of the link included) per summary that was news.
    pub frames_per_news: f64,
    pub delivered: u64,
    pub gave_up: u64,
    pub held: u64,
    pub held_obsolete: u64,
    pub held_dropped: u64,
    pub held_resent: u64,
    pub held_received: u64,
    pub held_left: u64,
    /// Zone dissemination: the mode, every envelope its cores asked the link to send, further copies
    /// received, repairs from the origin, and listeners still unacknowledged when the origin stopped waiting.
    pub gossip: String,
    pub gossip_envelopes: u64,
    pub gossip_listeners: u64,
    pub gossip_duplicates: u64,
    pub gossip_repairs: u64,
    pub gossip_unreached: u64,
    pub p2p_frames: u64,
    pub p2p_bytes: u64,
    pub p2p_lost: u64,
    /// `p2p_lost` by reason, on links that tell them apart (TCP: a full queue, a connection down, ...).
    pub p2p_drops: BTreeMap<String, u64>,
    /// After a quiet period at the end: of every (incident, peer its summary was sent to) pair, how many
    /// peers hold it at the version sent or later (the delivery ratio); and of every (incident, peer of
    /// its zone) pair, how many show the zone's newest version and plan (with one hop and a fanout
    /// smaller than the zone, this is low by design: forwarding is student 2's).
    pub delivered_to: u64,
    pub sent_to: u64,
    pub delivery_ratio: f64,
    pub agree: u64,
    pub pairs: u64,
    pub agreement: f64,
    pub speculative_at_end: u64,
    pub view_conflicts: u64,
}

/// The column names this adds to `runs.csv`.
pub const RUN_COLUMNS: &str = "peers,peer_report_rps,peer_reports,peer_report_p99_ms,p2p_p50_ms,p2p_p99_ms,p2p_delivery_ratio,p2p_duplicate_rate,p2p_frames_per_news,held,held_dropped,crashes,crash_retry_p99_ms,peer_takes_refused,reconnect_p99_ms,claims_granted,claims_refused";

pub fn run_columns(p: Option<&PeerSummary>) -> String {
    let Some(p) = p else { return ",0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0".into() };
    format!(
        ",{},{:.2},{},{:.3},{:.3},{:.3},{:.4},{:.4},{:.2},{},{},{},{:.1},{},{:.1},{},{}",
        p.peers,
        p.report_rps,
        p.reports,
        p.report_ms.p99,
        p.p2p_ms.p50,
        p.p2p_ms.p99,
        p.delivery_ratio,
        p.duplicate_rate,
        p.frames_per_news,
        p.held,
        p.held_dropped,
        p.crashes,
        p.crash_retry_ms.p99,
        p.takes_refused,
        p.reconnect_ms.p99,
        p.claims_granted,
        p.claims_refused
    )
}

/// What the peers' tasks ask of the P2P world. The world runs on a thread of its own and takes these
/// from a channel (design log D157): an async task never waits for it, so a busy P2P layer cannot stall
/// the runtime that also serves the users and the resource owners. (The first build shared the world
/// behind a mutex; a task waiting for it blocked a runtime thread, and with enough of them the resource
/// owners answered claims 47 times slower.)
enum Cmd {
    Advertise(u64, tokio::sync::oneshot::Sender<usize>),
    Offers(u64, tokio::sync::oneshot::Sender<Vec<(ResourceRef, String)>>),
    OfferRefused(u64, ResourceRef),
    Cloud(u64, IncidentChange),
    Refuse(u64, RequestId, NodeId, u32),
    Zone(u64, ZoneId),
    Online(u64, bool),
    Listeners(ZoneId, Vec<(u64, String)>),
    Finish(std::sync::mpsc::Sender<Finished>),
}

/// The world's results, sent back by `Cmd::Finish`.
struct Finished {
    stats: rescuemesh::peer::workload::WorldStats,
    /// Frames and bytes on the wire, and frames lost or dropped (`Net::wire`).
    wire: (u64, u64, u64),
    drops: BTreeMap<String, u64>,
    direct: Vec<u64>,
    held: Vec<u64>,
    snapshot: WorldSnapshot,
    at_ms: u64,
    speculative: u64,
    conflicts: u64,
    held_left: u64,
    gossip: rescuemesh::peer::gossip::GossipStats,
}

/// A handle on the P2P worlds' threads: a peer lives in the world of its number (`peer_id`).
#[derive(Clone)]
struct World(Vec<std::sync::mpsc::Sender<Cmd>>);

impl World {
    /// To the world of peer `id`.
    fn send(&self, id: u64, c: Cmd) {
        let _ = self.0[world_of(id, self.0.len())].send(c);
    }
    fn send_all(&self, c: impl Fn() -> Cmd) {
        for tx in &self.0 {
            let _ = tx.send(c());
        }
    }
}

/// The world of peer `id`, of `n`: the peer's number in this process, in turn.
fn world_of(id: u64, n: usize) -> usize {
    (id & 0x00FF_FFFF) as usize % n
}

/// What the workload needs of a P2P link beyond the contract: the peers' rows too, so that a peer's row
/// and its place on the link change together (D103), in the world's thread.
trait Net: PeerLink + Send + 'static {
    fn owner_row(&self, id: u64) -> Option<Row>;
    /// Host the peer of `row`: its row goes to the servers and the link serves it. Returns the row's
    /// incarnation and address (the peer's P2P endpoint, D141).
    fn admit(&mut self, row: Row) -> (u64, String);
    /// The peer moved to `zone`, and listens there.
    fn moved(&mut self, peer: u64, zone: ZoneId);
    /// The peer leaves coverage (`false`) while its process keeps running, or comes back: its row stops
    /// and returns, and the link drops what is for it or from it, keeping its memory.
    fn online(&mut self, peer: u64, on: bool);
    /// Frames and bytes put on the wire, and frames lost or dropped.
    fn wire(&self) -> (u64, u64, u64);
    /// The frames lost or dropped, by reason (empty if the link does not tell them apart).
    fn drops(&self) -> BTreeMap<String, u64> {
        BTreeMap::new()
    }
    /// The longest wait between two polls of the world's thread.
    fn poll_ms(&self) -> u64;
    /// The run is over: the peers say goodbye, if their rows are this link's own.
    fn shutdown(self)
    where
        Self: Sized,
    {
    }
}

/// The fake network, with the peers' rows in the resource clients' host (which `rm-load` shuts down).
struct SimNet {
    links: SimLinks,
    rows: Arc<ClientHost>,
}

impl PeerLink for SimNet {
    fn send(&mut self, out: Outgoing) {
        self.links.send(out);
    }
    fn poll(&mut self, now_ms: u64) -> Vec<LinkEvent> {
        self.links.poll(now_ms)
    }
}

impl Net for SimNet {
    fn owner_row(&self, id: u64) -> Option<Row> {
        self.rows.row(id)
    }
    fn admit(&mut self, row: Row) -> (u64, String) {
        let id = self.rows.add(row);
        let addr = self.rows.addr().to_string();
        self.links.add_peer(id, &addr);
        (self.rows.row(id).map_or(1, |r| r.incarnation), addr)
    }
    fn moved(&mut self, peer: u64, zone: ZoneId) {
        self.rows.change(peer, |r| {
            r.zone = zone;
            r.subscribed = vec![zone];
        });
    }
    fn online(&mut self, peer: u64, on: bool) {
        if on {
            self.rows.reconnect(peer);
        } else {
            self.rows.disconnect(peer);
        }
        self.links.set_online(peer, on);
    }
    fn wire(&self) -> (u64, u64, u64) {
        let c = self.links.counters();
        (c.delivers_sent + c.acks_sent, c.bytes_sent, c.lost + c.dropped_offline + c.misrouted)
    }
    fn poll_ms(&self) -> u64 {
        5
    }
}

/// Student 1's `PeerHost` (D103): the peers' rows and the TCP link behind one address. A peer that goes
/// offline is out of coverage on both (`set_online`), as on the fake network: its own sends end in
/// `GaveUp` and the store holds them, so `PeerWorld::stop_peer` is no longer needed here.
impl Net for PeerHost {
    fn owner_row(&self, id: u64) -> Option<Row> {
        self.host().row(id)
    }
    fn admit(&mut self, row: Row) -> (u64, String) {
        let id = self.add(row);
        (self.host().row(id).map_or(1, |r| r.incarnation), self.addr().to_string())
    }
    fn moved(&mut self, peer: u64, zone: ZoneId) {
        self.change(peer, |r| {
            r.zone = zone;
            r.subscribed = vec![zone];
        });
    }
    fn online(&mut self, peer: u64, on: bool) {
        self.set_online(peer, on);
    }
    fn wire(&self) -> (u64, u64, u64) {
        let c = self.links().counters();
        (c.delivers_out + c.acks_out, c.bytes_out, self.drops().values().sum())
    }
    fn drops(&self) -> BTreeMap<String, u64> {
        let c = self.links().counters();
        let all = [
            ("queue_full", c.dropped_queue_full),
            ("down", c.dropped_down),
            ("no_link", c.dropped_no_link),
            ("stale_queue", c.dropped_stale_queue),
            ("stale_inbox", c.dropped_stale_inbox),
            ("inbox_full", c.dropped_inbox_full),
            ("offline", c.dropped_offline),
            ("reply", c.dropped_reply),
        ];
        all.into_iter().filter(|(_, n)| *n > 0).map(|(k, n)| (k.to_string(), n)).collect()
    }
    /// `Ack`s go out when the receiver polls (D102), so it polls often.
    fn poll_ms(&self) -> u64 {
        2
    }
    /// Every peer says goodbye (their rows are gone at once), then the listener and the link stop.
    fn shutdown(self) {
        PeerHost::shutdown(self);
    }
}

/// The world on either link.
enum AnyWorld {
    Sim(PeerWorld<SimNet>),
    Tcp(PeerWorld<PeerHost>),
}

/// The P2P world's thread: commands as they come, a poll at least every few ms on the wall clock, and
/// expiry every second; on `Finish`, a last poll and the results.
fn world_thread<L: Net>(mut w: PeerWorld<L>, rx: std::sync::mpsc::Receiver<Cmd>) {
    use std::sync::mpsc::RecvTimeoutError;
    let mut last_expire = 0;
    let wait = Duration::from_millis(w.link().poll_ms());
    loop {
        let first = match rx.recv_timeout(wait) {
            Ok(c) => Some(c),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        for c in first.into_iter().chain(std::iter::from_fn(|| rx.try_recv().ok())) {
            match c {
                Cmd::Advertise(peer, reply) => {
                    let sent = w.link().owner_row(peer).map_or(0, |row| w.publish_resources(&row, now_ms()));
                    let _ = reply.send(sent);
                }
                Cmd::Offers(peer, reply) => {
                    let _ = reply.send(w.offered_resources(peer, now_ms()));
                }
                Cmd::OfferRefused(peer, item) => w.offer_refused(peer, item),
                Cmd::Cloud(peer, change) => {
                    w.cloud(peer, &change, now_ms());
                }
                Cmd::Refuse(peer, request, worker, attempt) => w.refuse(peer, request, worker, attempt),
                Cmd::Zone(peer, zone) => {
                    w.link_mut().moved(peer, zone);
                    w.set_zone(peer, zone);
                }
                Cmd::Online(peer, on) => {
                    w.link_mut().online(peer, on);
                    w.set_online(peer, on);
                }
                Cmd::Listeners(zone, who) => w.set_listeners(zone, who),
                Cmd::Finish(reply) => {
                    let now = now_ms();
                    w.poll(now);
                    w.expire(now);
                    let (direct, held) = w.take_latencies();
                    let ids = w.peer_ids();
                    let views: Vec<_> = ids.iter().filter_map(|id| w.view(*id)).collect();
                    let speculative = views.iter().map(|v| v.speculative() as u64).sum();
                    let conflicts = views.iter().map(|v| v.stats().conflicts).sum();
                    let _ = reply.send(Finished {
                        stats: w.stats(),
                        wire: w.link().wire(),
                        drops: w.link().drops(),
                        direct,
                        held,
                        snapshot: w.snapshot(),
                        at_ms: now,
                        speculative,
                        conflicts,
                        held_left: w.held_now() as u64,
                        gossip: w.gossip_stats(),
                    });
                    w.into_link().shutdown();
                    return;
                }
            }
        }
        let now = now_ms();
        w.poll(now);
        if now >= last_expire + 1_000 {
            w.expire(now);
            last_expire = now;
        }
    }
}

/// The peers, registered and subscribed, before the measured window starts.
pub struct Prepared {
    worlds: Vec<AnyWorld>,
    subs: Vec<(ZoneId, Subscription)>,
    zone_of: Vec<ZoneId>,
    watcher: Client,
}

/// What runs during the measured window, and what `finish` collects.
pub struct PeerRun {
    world: World,
    threads: Vec<std::thread::JoinHandle<()>>,
    tasks: Vec<tokio::task::JoinHandle<Vec<Rec>>>,
    helpers: Vec<tokio::task::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    helpers_stop: Arc<AtomicBool>,
    refused: Arc<AtomicU64>,
    refused_retried: Arc<AtomicU64>,
    load: PeerLoad,
}

/// The ID of the `i`-th peer of a run.
fn peer_id(run_nonce: u64, i: usize) -> u64 {
    run_nonce | 0x4000_0000 | i as u64
}

/// Add the peers to their worlds, with their rows, whose address is their P2P endpoint.
fn add_peers<L: Net>(worlds: &mut [PeerWorld<L>], p: &PeerLoad, run_nonce: u64, rng: &mut SplitMix64) -> Vec<ZoneId> {
    let mut zone_of = Vec::new();
    let n = worlds.len();
    for i in 0..p.peers {
        let id = peer_id(run_nonce, i);
        let zone = rng.below(p.zones as u64) as ZoneId;
        zone_of.push(zone);
        let mut row = Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: vec![zone] };
        if p.mix[4] > 0 {
            let kind = ResourceKind::ALL[i % ResourceKind::ALL.len()];
            row.role = Role::Resource;
            row.caps = Caps::kind(kind);
            row.resources.push(ResourceItem { item: 0, kind, quantity: 1, available: true });
        }
        let world = &mut worlds[world_of(id, n)];
        let (incarnation, addr) = world.link_mut().admit(row);
        world.add_peer(id, incarnation, zone, &addr);
    }
    zone_of
}

/// `addr` with its port `k` higher (port 0, any free one, stays).
fn nth_port(addr: &str, k: usize) -> String {
    match addr.rsplit_once(':').and_then(|(h, p)| Some((h, p.parse::<u16>().ok()?))) {
        Some((host, port)) if port > 0 => format!("{host}:{}", port + k as u16),
        _ => addr.to_string(),
    }
}

/// Register the peers (their rows, each subscribed to its zone) and subscribe to every zone; returns
/// once every zone's subscription lists its peers, or after 10 s. `host` is the resource clients'
/// host, which holds the peers' rows on the fake network; over TCP they live in a `PeerHost` (D103).
pub async fn register(p: &PeerLoad, nodes: &[String], host: Arc<ClientHost>, heartbeat_ms: u64, run_nonce: u64, seed: u64) -> Prepared {
    let mut rng = SplitMix64::new(seed ^ 0x9EE3);
    let cfg = WorldConfig { fanout: p.fanout, hop_limit: p.hop_limit, ack_timeout_ms: p.ack_timeout_ms, mode: p.gossip, ..WorldConfig::default() };
    let (worlds, zone_of) = match &p.transport {
        Transport::Sim => {
            let faults = SimFaults { loss_permille: p.loss_permille, ..SimFaults::default() };
            let mut links = SimLinks::with(seed ^ 0x9EE2, faults, LinkTimers::default());
            // A link on the wall clock polls once before its first send.
            links.poll(now_ms());
            let mut worlds = [PeerWorld::new(SimNet { links, rows: host }, cfg)];
            let zone_of = add_peers(&mut worlds, p, run_nonce, &mut rng);
            (worlds.into_iter().map(AnyWorld::Sim).collect::<Vec<_>>(), zone_of)
        }
        Transport::Tcp { listen, advertise } => {
            // Claims and peer envelopes reach the same advertised listener.
            let hc = HostConfig { heartbeat_ms, lease_ms: SharedConfig::default().lease_ms, retain_ms: 60_000, record_grants: false };
            let mut worlds = Vec::new();
            for k in 0..p.threads {
                let (listen, advertise) = (nth_port(listen, k), advertise.as_deref().map(|a| nth_port(a, k)));
                let servers = Client::connect(nodes, ClientConfig::default());
                let mut peers = PeerHost::start(&listen, advertise.as_deref(), servers, hc.clone(), TcpConfig::default()).await.unwrap_or_else(|e| {
                    eprintln!("cannot listen for peers on {listen}: {e}");
                    std::process::exit(1)
                });
                peers.poll(now_ms());
                worlds.push(PeerWorld::new(peers, cfg.clone()));
            }
            let zone_of = add_peers(&mut worlds, p, run_nonce, &mut rng);
            (worlds.into_iter().map(AnyWorld::Tcp).collect(), zone_of)
        }
    };
    // One subscription per zone: its view is the zone's listeners.
    let watcher = Client::connect(nodes, ClientConfig::default());
    let subs: Vec<(ZoneId, Subscription)> = (0..p.zones).map(|z| (z, watcher.dir_subscribe(Filter { listening: Some(z), ..Filter::default() }))).collect();
    let want: BTreeMap<ZoneId, usize> = zone_of.iter().fold(BTreeMap::new(), |mut m, z| {
        *m.entry(*z).or_default() += 1;
        m
    });
    for _ in 0..200 {
        if subs.iter().all(|(z, s)| s.rows().len() >= *want.get(z).unwrap_or(&0)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let listed: usize = subs.iter().map(|(_, s)| s.rows().len()).sum();
    if listed < p.peers {
        eprintln!("warning: the zone subscriptions list {listed} of {} peers", p.peers);
    }
    Prepared { worlds, subs, zone_of, watcher }
}

/// Start the peers' loops and their helpers: the P2P clock, the listeners' refresh, and refusals.
#[allow(clippy::too_many_arguments)]
pub fn launch(prep: Prepared, p: &PeerLoad, clients: &[Client], run_nonce: u64, seed: u64, t0: Instant, warmup: Duration, stop: Arc<AtomicBool>) -> PeerRun {
    let Prepared { worlds, subs, zone_of, watcher } = prep;
    let (mut txs, mut threads) = (Vec::new(), Vec::new());
    for w in worlds {
        let (tx, rx) = std::sync::mpsc::channel();
        let named = std::thread::Builder::new().name("p2p-world".into());
        let thread = match w {
            AnyWorld::Sim(w) => named.spawn(move || world_thread(w, rx)),
            AnyWorld::Tcp(w) => named.spawn(move || world_thread(w, rx)),
        };
        threads.push(thread.expect("start the P2P world's thread"));
        txs.push(tx);
    }
    let world = World(txs);
    let helpers_stop = Arc::new(AtomicBool::new(false));
    let mut helpers = Vec::new();
    // The listeners of each zone, from the subscriptions, every 250 ms (peers move). The events are
    // drained so that the subscriptions' channels stay small.
    {
        let (world, halt) = (world.clone(), helpers_stop.clone());
        helpers.push(tokio::spawn(async move {
            let mut subs = subs;
            let _watcher = watcher;
            while !halt.load(Ordering::Relaxed) {
                for (z, s) in subs.iter_mut() {
                    while s.try_recv().is_some() {}
                    let who: Vec<(u64, String)> = s.rows().into_iter().map(|r| (r.id, r.addr)).collect();
                    world.send_all(|| Cmd::Listeners(*z, who.clone()));
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }));
    }
    // Refusals (TakeRefused, D150): the peer's view forgets the plan, and the peer asks again.
    let refused = Arc::new(AtomicU64::new(0));
    let refused_retried = Arc::new(AtomicU64::new(0));
    let specs: Arc<Mutex<HashMap<RequestId, IncidentSpec>>> = Arc::new(Mutex::new(HashMap::new()));
    {
        let (world, halt, clients, specs, refused, retried) = (world.clone(), helpers_stop.clone(), clients.to_vec(), specs.clone(), refused.clone(), refused_retried.clone());
        helpers.push(tokio::spawn(async move {
            while !halt.load(Ordering::Relaxed) {
                for c in &clients {
                    for (request, worker, attempt) in c.take_refusals() {
                        refused.fetch_add(1, Ordering::Relaxed);
                        world.send(request.client, Cmd::Refuse(request.client, request, worker, attempt));
                        let Some(spec) = specs.lock().unwrap().get(&request).cloned() else { continue };
                        let (c, world, retried) = (c.clone(), world.clone(), retried.clone());
                        tokio::spawn(async move {
                            if let Ok(r) = c.request(request, ClientOp::SubmitIncident(spec.clone())).await {
                                if let OpResult::Plan { plan, worker, attempt } = r.result {
                                    retried.fetch_add(1, Ordering::Relaxed);
                                    world.send(request.client, Cmd::Cloud(request.client, planned(request, spec, worker, attempt, plan)));
                                }
                            }
                        });
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }));
    }
    let mut tasks = Vec::new();
    for (i, zone) in zone_of.into_iter().enumerate() {
        let id = peer_id(run_nonce, i);
        let client = clients[i % clients.len()].clone();
        let (world, stop, specs, p) = (world.clone(), stop.clone(), specs.clone(), p.clone());
        tasks.push(tokio::spawn(async move { peer_loop(id, zone, client, world, specs, stop, p, seed, t0, warmup).await }));
    }
    PeerRun { world, threads, tasks, helpers, stop, helpers_stop, refused, refused_retried, load: p.clone() }
}

/// The incident with the plan the cloud answered, as the cloud reports it before the log has it
/// (version 0: speculative).
fn planned(id: RequestId, spec: IncidentSpec, worker: NodeId, attempt: u32, plan: Plan) -> IncidentChange {
    IncidentChange { incident: Incident { id, spec, status: IncidentStatus::Planned }, changed_at: 0, outcome: Some(IncidentOutcome { worker, attempt, plan }) }
}

fn incident(rng: &mut SplitMix64, reporter: u64, zone: ZoneId) -> IncidentSpec {
    IncidentSpec { reporter, category: Category::ALL[rng.below(Category::ALL.len() as u64) as usize], zone, severity: 1 + rng.below(3) as u8, created_ms: now_ms(), ttl_ms: 30_000 }
}

#[allow(clippy::too_many_arguments)]
async fn peer_loop(
    id: u64,
    mut zone: ZoneId,
    client: Client,
    world: World,
    specs: Arc<Mutex<HashMap<RequestId, IncidentSpec>>>,
    stop: Arc<AtomicBool>,
    p: PeerLoad,
    seed: u64,
    t0: Instant,
    warmup: Duration,
) -> Vec<Rec> {
    let mut rng = SplitMix64::new(seed ^ mix(id));
    let mut out = Vec::new();
    let mut seq = 0u64;
    // `changes_since` uses a client ID of its own (docs/directory-design.md, section 9).
    let changes_id = id ^ 0x2000_0000;
    let changes_seq = AtomicU64::new(1);
    let mut upto: Index = 0;
    let total: u64 = p.mix.iter().sum::<u64>().max(1);
    let t = |t0: Instant| t0.elapsed().as_secs_f64() * 1e3 - warmup.as_secs_f64() * 1e3;
    while !stop.load(Ordering::Relaxed) {
        if p.think_ms > 0.0 {
            // In slices, so that a peer stops soon after the window ends: with a 5 s mean, the longest of
            // 1,000 think times is about 35 s, and the incidents would expire before the end of the run
            // is measured (design log D157). An operation under way (a crash's retry, an offline
            // period) is always finished, so that it is recorded whole.
            let until = Instant::now() + Duration::from_secs_f64(rng.exp(p.think_ms) / 1e3);
            while !stop.load(Ordering::Relaxed) && Instant::now() < until {
                tokio::time::sleep(until.saturating_duration_since(Instant::now()).min(Duration::from_millis(100))).await;
            }
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let mut pick = rng.below(total);
        let mut op = 0;
        while op + 1 < OPS.len() && pick >= p.mix[op] {
            pick -= p.mix[op];
            op += 1;
        }
        let at = t(t0);
        let started = Instant::now();
        match OPS[op] {
            "report" => {
                seq += 1;
                let request = RequestId { client: id, seq };
                let spec = incident(&mut rng, id, zone);
                specs.lock().unwrap().insert(request, spec.clone());
                let crash = rng.next_f64() < p.crash_share;
                if crash {
                    // The client crashes between the plan and `Take`, restarts, and asks again (D150).
                    let first = client.request_without_take(request, ClientOp::SubmitIncident(spec.clone())).await;
                    let got_at = Instant::now();
                    out.push(Rec { t_ms: at, peer: id, op: "crash", ok: first.is_ok(), latency_ms: started.elapsed().as_secs_f64() * 1e3, attempt: 0 });
                    tokio::time::sleep(Duration::from_millis(p.crash_retry_ms)).await;
                    let retry = client.request(request, ClientOp::SubmitIncident(spec.clone())).await;
                    let (ok, attempt) = match retry {
                        Ok(r) => match r.result {
                            OpResult::Plan { plan, worker, attempt } => {
                                world.send(id, Cmd::Cloud(id, planned(request, spec, worker, attempt, plan)));
                                (true, attempt)
                            }
                            _ => (false, 0),
                        },
                        Err(_) => (false, 0),
                    };
                    let since_plan = got_at.elapsed().as_secs_f64() * 1e3;
                    out.push(Rec { t_ms: at, peer: id, op: "crash_retry", ok, latency_ms: since_plan, attempt });
                } else {
                    let r = client.request(request, ClientOp::SubmitIncident(spec.clone())).await;
                    let (ok, attempt) = match r {
                        Ok(r) => match r.result {
                            OpResult::Plan { plan, worker, attempt } => {
                                world.send(id, Cmd::Cloud(id, planned(request, spec, worker, attempt, plan)));
                                (true, attempt)
                            }
                            _ => (false, 0),
                        },
                        Err(_) => (false, 0),
                    };
                    out.push(Rec { t_ms: at, peer: id, op: "report", ok, latency_ms: started.elapsed().as_secs_f64() * 1e3, attempt });
                }
            }
            "offer" => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                world.send(id, Cmd::Advertise(id, tx));
                let sent = rx.await.unwrap_or(0);
                out.push(Rec { t_ms: at, peer: id, op: "offer", ok: sent > 0, latency_ms: started.elapsed().as_secs_f64() * 1e3, attempt: 0 });
            }
            "claim" => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                world.send(id, Cmd::Offers(id, tx));
                let mut free = rx.await.unwrap_or_default();
                let from_offer = !free.is_empty();
                if !from_offer {
                    let rows = client.dir_query(Query::InZone(zone)).await.map(|a| a.rows).unwrap_or_default();
                    free = rows.iter().filter(|r| r.id != id && r.role == Role::Resource)
                        .flat_map(|r| r.resources.iter().filter(|it| it.available).map(move |it| (ResourceRef { owner: r.id, item: it.item }, r.addr.clone())))
                        .collect();
                }
                if free.is_empty() {
                    out.push(Rec { t_ms: at, peer: id, op: "claim_none", ok: true, latency_ms: started.elapsed().as_secs_f64() * 1e3, attempt: 0 });
                } else {
                    seq += 1;
                    let item = free[rng.below(free.len() as u64) as usize].clone();
                    let wanted = item.0;
                    let mut c = DirectClaim::run(id, RequestId { client: id, seq }, 1, &[item], RoundConfig::default()).await;
                    let granted = c.round.state() == RoundState::Held;
                    if from_offer && !granted {
                        world.send(id, Cmd::OfferRefused(id, wanted));
                    }
                    out.push(Rec {
                        t_ms: at,
                        peer: id,
                        op: match (granted, from_offer) {
                            (true, true) => "claim_from_offer",
                            (true, false) => "claim",
                            (false, _) => "claim_refused",
                        },
                        ok: granted,
                        latency_ms: started.elapsed().as_secs_f64() * 1e3,
                        attempt: 1,
                    });
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    c.release().await;
                }
            }
            "move" => {
                let to = ((zone as u64 + 1 + rng.below(p.zones.max(2) as u64 - 1)) % p.zones.max(1) as u64) as ZoneId;
                zone = to;
                // The world's thread changes the row and the P2P layer together.
                world.send(id, Cmd::Zone(id, to));
                out.push(Rec { t_ms: at, peer: id, op: "move", ok: true, latency_ms: 0.0, attempt: 0 });
            }
            _ => {
                // Offline and back: the row stops, the P2P link drops everything; on return the row comes
                // back, the held updates are sent again, and the peer reads what changed meanwhile.
                world.send(id, Cmd::Online(id, false));
                tokio::time::sleep(Duration::from_millis(p.offline_ms)).await;
                world.send(id, Cmd::Online(id, true));
                let read = Instant::now();
                match client.changes_since(changes_id, &changes_seq, upto, &[zone]).await {
                    Ok(a) => {
                        let n = a.changes.len();
                        for ch in a.changes {
                            world.send(id, Cmd::Cloud(id, ch));
                        }
                        upto = a.upto;
                        out.push(Rec { t_ms: at, peer: id, op: "offline", ok: true, latency_ms: read.elapsed().as_secs_f64() * 1e3, attempt: n as u32 });
                    }
                    Err(_) => out.push(Rec { t_ms: at, peer: id, op: "offline", ok: false, latency_ms: read.elapsed().as_secs_f64() * 1e3, attempt: 0 }),
                }
            }
        }
    }
    out
}

/// `rm-load worlds FILE...`: delivery and agreement over the peers of several processes (`--world-out`).
pub fn merge(files: &[String]) -> Result<String, String> {
    let (mut all, mut now) = (Vec::new(), 0);
    for f in files {
        let bytes = std::fs::read(f).map_err(|e| format!("{f}: {e}"))?;
        let (at, worlds): (u64, Vec<WorldSnapshot>) = bincode::deserialize(&bytes).map_err(|e| format!("{f}: {e}"))?;
        now = now.max(at);
        all.extend(worlds);
    }
    let (got, sent) = WorldSnapshot::delivery(&all, now);
    let (agree, pairs) = WorldSnapshot::agreement(&all);
    let peers: usize = all.iter().map(WorldSnapshot::peers).sum();
    Ok(format!("{{\"files\":{},\"peers\":{peers},\"delivered_to\":{got},\"sent_to\":{sent},\"agree\":{agree},\"pairs\":{pairs}}}", files.len()))
}

/// Stop the peers, let the P2P layer settle for a second, and collect what they did. Writes `peers.csv`.
pub async fn finish(run: PeerRun, out_dir: &Path, measured_s: f64) -> PeerSummary {
    let mode = run.load.gossip;
    run.stop.store(true, Ordering::Relaxed);
    let mut recs = Vec::new();
    for t in run.tasks {
        if let Ok(v) = t.await {
            recs.extend(v);
        }
    }
    // A quiet second (more with loss): what is in flight arrives, held envelopes are tried again.
    let quiet = run.load.settle_ms.unwrap_or(if run.load.loss_permille > 0 { 8_000 } else { 2_500 });
    tokio::time::sleep(Duration::from_millis(quiet)).await;
    run.helpers_stop.store(true, Ordering::Relaxed);
    for h in run.helpers {
        let _ = h.await;
    }
    let mut waiting = Vec::new();
    for tx in &run.world.0 {
        let (done, rx) = std::sync::mpsc::channel();
        let _ = tx.send(Cmd::Finish(done));
        waiting.push(rx);
    }
    let ends: Vec<Finished> = tokio::task::spawn_blocking(move || waiting.into_iter().map(|rx| rx.recv().expect("a P2P world's results")).collect()).await.expect("join");
    // Each world's thread shuts its peers' host down (over TCP) before it ends.
    let threads = run.threads;
    let _ = tokio::task::spawn_blocking(move || threads.into_iter().for_each(|t| drop(t.join()))).await;
    let mut st = rescuemesh::peer::workload::WorldStats::default();
    let mut gossip = rescuemesh::peer::gossip::GossipStats::default();
    let (mut frames, mut bytes, mut lost, mut speculative, mut conflicts, mut held_left) = (0, 0, 0, 0, 0, 0);
    let (mut direct, mut held, mut drops, mut snapshots, mut now) = (Vec::new(), Vec::new(), BTreeMap::new(), Vec::new(), 0);
    for e in ends {
        st.add(&e.stats);
        gossip.add(&e.gossip);
        frames += e.wire.0;
        bytes += e.wire.1;
        lost += e.wire.2;
        speculative += e.speculative;
        conflicts += e.conflicts;
        held_left += e.held_left;
        direct.extend(e.direct);
        held.extend(e.held);
        for (why, n) in e.drops {
            *drops.entry(why).or_default() += n;
        }
        snapshots.push(e.snapshot);
        now = now.max(e.at_ms);
    }
    if let Some(path) = &run.load.world_out {
        if let Err(e) = bincode::serialize(&(now, &snapshots)).map_err(|e| e.to_string()).and_then(|b| std::fs::write(path, b).map_err(|e| e.to_string())) {
            eprintln!("{}: {e}", path.display());
        }
    }
    let (delivered_to, sent_to) = WorldSnapshot::delivery(&snapshots, now);
    let (agree, pairs) = WorldSnapshot::agreement(&snapshots);
    let p2p: Vec<f64> = direct.into_iter().map(|x| x as f64).collect();
    let p2p_held: Vec<f64> = held.into_iter().map(|x| x as f64).collect();
    let lat = |op: &str| -> Vec<f64> { recs.iter().filter(|r| r.op == op && r.ok).map(|r| r.latency_ms).collect() };
    let count = |op: &str| recs.iter().filter(|r| r.op == op).count() as u64;
    let mut ops = BTreeMap::new();
    for r in &recs {
        *ops.entry(r.op.to_string()).or_default() += 1;
    }
    let s = PeerSummary {
        resource_offers_sent: st.resource_offers_sent,
        resource_offers_received: st.resource_offers_received,
        claims_from_peer_offers: count("claim_from_offer"),
        transport: run.load.transport.name().to_string(),
        peers: run.load.peers,
        zones: run.load.zones,
        ops,
        reports: count("report"),
        reports_failed: recs.iter().filter(|r| r.op == "report" && !r.ok).count() as u64,
        report_rps: recs.iter().filter(|r| r.op == "report" && r.ok && r.t_ms >= 0.0 && r.t_ms + r.latency_ms <= measured_s * 1e3 + 1.0).count() as f64 / measured_s.max(1e-9),
        report_ms: summarize(&lat("report")),
        p2p_ms: summarize(&p2p),
        p2p_held_ms: summarize(&p2p_held),
        crashes: count("crash"),
        crash_retry_ms: summarize(&lat("crash_retry")),
        crash_retry_attempt_max: recs.iter().filter(|r| r.op == "crash_retry").map(|r| r.attempt).max().unwrap_or(0),
        crash_retries_failed: recs.iter().filter(|r| r.op == "crash_retry" && !r.ok).count() as u64,
        takes_refused: run.refused.load(Ordering::Relaxed),
        refused_retried: run.refused_retried.load(Ordering::Relaxed),
        claims: count("claim") + count("claim_from_offer") + count("claim_refused") + count("claim_none"),
        claims_granted: count("claim") + count("claim_from_offer"),
        claims_refused: count("claim_refused"),
        claims_no_resource: count("claim_none"),
        moves: count("move"),
        offline: count("offline"),
        reconnect_ms: summarize(&lat("offline")),
        changes_received: recs.iter().filter(|r| r.op == "offline").map(|r| r.attempt as u64).sum(),
        summaries_sent: st.summaries_sent,
        acks_sent: st.acks_sent,
        received: st.received,
        news: st.news,
        duplicates: st.duplicates,
        duplicate_rate: st.duplicates as f64 / (st.news + st.duplicates).max(1) as f64,
        frames_per_news: frames as f64 / st.news.max(1) as f64,
        delivered: st.delivered,
        gave_up: st.gave_up,
        held: st.held,
        held_obsolete: st.held_obsolete,
        held_dropped: st.held_dropped,
        held_resent: st.held_resent,
        held_received: st.held_received,
        held_left,
        gossip: mode.as_str().to_string(),
        gossip_envelopes: gossip.envelopes(),
        gossip_listeners: gossip.targets,
        gossip_duplicates: gossip.duplicates,
        gossip_repairs: gossip.repairs,
        gossip_unreached: gossip.unreached,
        p2p_frames: frames,
        p2p_bytes: bytes,
        p2p_lost: lost,
        p2p_drops: drops,
        delivered_to,
        sent_to,
        delivery_ratio: delivered_to as f64 / sent_to.max(1) as f64,
        agree,
        pairs,
        agreement: agree as f64 / pairs.max(1) as f64,
        speculative_at_end: speculative,
        view_conflicts: conflicts,
    };
    let mut f = std::io::BufWriter::new(std::fs::File::create(out_dir.join("peers.csv")).expect("create peers.csv"));
    use std::io::Write;
    writeln!(f, "t_ms,peer,op,ok,latency_ms,attempt").unwrap();
    for r in &recs {
        writeln!(f, "{:.3},{},{},{},{:.3},{}", r.t_ms, r.peer, r.op, r.ok as u8, r.latency_ms, r.attempt).unwrap();
    }
    s
}

pub fn print(s: &PeerSummary) {
    if s.resource_offers_sent > 0 || s.resource_offers_received > 0 {
        println!("P2P resource offers: {} sent, {} received, {} claims granted from peer offers", s.resource_offers_sent, s.resource_offers_received, s.claims_from_peer_offers);
    }
    println!(
        "peers: {} in {} zones over {}; {} reports (p99 {:.1} ms through the cloud), P2P p50 {:.1} / p99 {:.1} ms (held p50 {:.0} ms); delivered to {}/{} ({:.4}); zone agreement {:.3}; duplicates {:.3} of received, {:.2} frames per news; held {} (obsolete {}, dropped {}, received {}); {} offline (changes_since p99 {:.1} ms, {} incidents); {} moves; claims {} granted / {} refused / {} none free",
        s.peers,
        s.zones,
        s.transport,
        s.reports,
        s.report_ms.p99,
        s.p2p_ms.p50,
        s.p2p_ms.p99,
        s.p2p_held_ms.p50,
        s.delivered_to,
        s.sent_to,
        s.delivery_ratio,
        s.agreement,
        s.duplicate_rate,
        s.frames_per_news,
        s.held,
        s.held_obsolete,
        s.held_dropped,
        s.held_received,
        s.offline,
        s.reconnect_ms.p99,
        s.changes_received,
        s.moves,
        s.claims_granted,
        s.claims_refused,
        s.claims_no_resource
    );
    if s.gossip == "random" {
        println!(
            "dissemination (random push, no acknowledgements or repair): {} envelopes for {} listeners ({:.2} per listener), {} duplicates",
            s.gossip_envelopes,
            s.gossip_listeners,
            s.gossip_envelopes as f64 / s.gossip_listeners.max(1) as f64,
            s.gossip_duplicates
        );
    } else if !s.gossip.is_empty() {
        println!(
            "dissemination ({}): {} envelopes for {} listeners ({:.2} per listener), {} duplicates, {} repairs, {} unacknowledged after the repair",
            s.gossip,
            s.gossip_envelopes,
            s.gossip_listeners,
            s.gossip_envelopes as f64 / s.gossip_listeners.max(1) as f64,
            s.gossip_duplicates,
            s.gossip_repairs,
            s.gossip_unreached
        );
    }
    if s.crashes > 0 || s.takes_refused > 0 {
        println!(
            "presumed abort (D150): {} clients crashed before Take; their retries got a plan after p50 {:.0} / p99 {:.0} ms (highest attempt {}, {} failed); {} taken plans refused, {} asked again",
            s.crashes, s.crash_retry_ms.p50, s.crash_retry_ms.p99, s.crash_retry_attempt_max, s.crash_retries_failed, s.takes_refused, s.refused_retried
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_world_gets_its_share_of_the_peers_and_its_own_port() {
        let mut n = [0; 4];
        for i in 0..1_000 {
            n[world_of(peer_id(0xABCD_0000_0000, i), 4)] += 1;
        }
        assert_eq!(n, [250; 4]);
        assert_eq!(world_of(peer_id(7 << 32, 123), 1), 0);
        assert_eq!((nth_port("0.0.0.0:7500", 0), nth_port("10.0.0.1:7500", 3)), ("0.0.0.0:7500".into(), "10.0.0.1:7503".into()));
        assert_eq!(nth_port("127.0.0.1:0", 2), "127.0.0.1:0", "any free port stays any free port");
    }
}
