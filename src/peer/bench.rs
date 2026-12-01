//! The bench that shows the servers carry no P2P (student 1, design log D104), behind `rm-p2pbench`.
//!
//! Pairs of peers, a pinger and an echoer in zones of their own, find each other through the
//! directory. Then three windows of the same length run in turn: **idle** (only heartbeats),
//! **direct** (pings and their answers over the P2P link) and **via the servers** (the same exchange
//! as directory row changes, pushed by the servers to the partner's subscription). Every server's
//! byte counters (`NetCounters::wire_in`, `wire_out`, `p2p_in`) are read before and after each window.
//! The verdict: no P2P frame reached a server, and the servers' bytes during the direct window grew
//! by at most `MARGIN` of the P2P bytes. The via-servers window shows what the same exchange costs
//! the servers when it does go through them.
//!
//! Both paths are timed as round trips on the pinger's clock, so no two machines' clocks need agree.

use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::client::{self, Client, ClientConfig};
use crate::directory::msg::{Caps, ClientId, Filter, Query, Role, Row};
use crate::directory::net::HostConfig;
use crate::directory::watch::SubEvent;
use crate::peer::host::PeerHost;
use crate::peer::msg::{Body, Envelope, MsgIds, PeerId};
use crate::peer::net::TcpConfig;
use crate::peer::{LinkEvent, Outgoing, PeerLink};
use crate::planner::ZONES;
use crate::stats::percentile;
use crate::types::{Category, Incident, IncidentChange, IncidentSpec, IncidentStatus, NodeStatus, RequestId, ZoneId};
use crate::util::{now_ms, Clock};

/// Pinger *i* is `ID_BASE + 2i`, its echoer `ID_BASE + 2i + 1`. A bench on another machine (`--echo`)
/// uses the same numbers, so each side knows the other's IDs.
pub const ID_BASE: ClientId = 7_000_000;
/// How much the servers' bytes may grow during the direct window, as a share of that window's P2P
/// bytes: room for the timing noise of heartbeats between two windows.
pub const MARGIN: f64 = 0.05;

#[derive(Clone, Debug)]
pub struct BenchConfig {
    pub pairs: u16,
    /// Pings per second per pair, at most: a pair waits for each answer (`Pacer`).
    pub rate: u32,
    pub window_ms: u64,
    /// Pair *i* uses zones `zone_base + 2i` (pinger) and `zone_base + 2i + 1` (echoer).
    pub zone_base: ZoneId,
    /// A ping not answered in this time is lost.
    pub lost_after_ms: u64,
    /// How long to wait for the echoers to be found, and for the warm-up.
    pub find_timeout_ms: u64,
    pub listen: String,
    pub advertise: Option<String>,
    pub host: HostConfig,
    pub link: TcpConfig,
}

impl Default for BenchConfig {
    fn default() -> Self {
        BenchConfig {
            pairs: 10,
            rate: 20,
            window_ms: 30_000,
            zone_base: 200,
            lost_after_ms: 5_000,
            find_timeout_ms: 30_000,
            listen: "127.0.0.1:0".to_string(),
            advertise: None,
            host: HostConfig::default(),
            link: TcpConfig::default(),
        }
    }
}

impl BenchConfig {
    pub fn check(&self) -> Result<(), &'static str> {
        if self.pairs == 0 {
            return Err("at least one pair");
        }
        if self.rate == 0 {
            return Err("a rate of at least one ping per second");
        }
        if self.window_ms == 0 {
            return Err("windows of at least 1 ms");
        }
        if self.lost_after_ms == 0 {
            return Err("a ping needs time to be answered");
        }
        if self.zone_base as u32 + 2 * self.pairs as u32 > ZONES as u32 {
            return Err("the pairs' zones go past the last zone (255): fewer pairs or a lower zone base");
        }
        Ok(())
    }

    /// For the two-PC modes (`--echo`, `--remote-echo`): the other PC reaches these peers at the address
    /// in their rows, which is `advertise`, or else the address bound on `listen`. A loopback or
    /// unspecified host (127.x, ::1, localhost, 0.0.0.0, ::) would lead the other PC back to itself,
    /// and an advertised port must be a real one, not 0.
    pub fn check_remote(&self) -> Result<(), String> {
        let addr = self.advertise.as_deref().unwrap_or(&self.listen);
        let refused = |why: &str| Err(format!("the peers' rows would carry {addr}, {why}. Give --advertise with this PC's network address and the port of --listen (that works on one PC too)"));
        let Some((host, port)) = addr.rsplit_once(':') else { return refused("which has no port") };
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if host.eq_ignore_ascii_case("localhost") || host.parse::<IpAddr>().map_or(false, |ip| ip.is_loopback() || ip.is_unspecified()) {
            return refused("which the other PC cannot reach");
        }
        match port.parse::<u16>() {
            Err(_) => refused("whose port is not a number"),
            Ok(0) if self.advertise.is_some() => refused("and port 0 is not the port listened on"),
            Ok(_) => Ok(()),
        }
    }

    pub fn pinger(&self, i: u16) -> (ClientId, ZoneId) {
        (ID_BASE + 2 * i as ClientId, self.zone_base + 2 * i)
    }

    pub fn echoer(&self, i: u16) -> (ClientId, ZoneId) {
        (ID_BASE + 2 * i as ClientId + 1, self.zone_base + 2 * i + 1)
    }
}

/// One pair's pings, one at a time: the next is sent `interval` after the previous one, or when its
/// answer arrives, whichever is later. Only the answer to the outstanding ping counts, so a late
/// answer to a ping already lost is never taken for the next one's. Times in µs, from one monotonic
/// clock.
#[derive(Clone, Debug)]
pub struct Pacer {
    interval_us: u64,
    lost_after_us: u64,
    next_us: u64,
    /// The outstanding ping and when it was sent.
    out: Option<(u64, u64)>,
}

impl Pacer {
    pub fn new(interval_us: u64, lost_after_us: u64) -> Pacer {
        Pacer { interval_us, lost_after_us, next_us: 0, out: None }
    }

    pub fn due(&self, now_us: u64) -> bool {
        self.out.is_none() && now_us >= self.next_us
    }

    pub fn sent(&mut self, ping: u64, now_us: u64) {
        self.out = Some((ping, now_us));
        self.next_us = now_us.saturating_add(self.interval_us);
    }

    /// The round trip in µs, if `ping` is the outstanding one.
    pub fn answered(&mut self, ping: u64, now_us: u64) -> Option<u64> {
        match self.out {
            Some((p, at)) if p == ping => {
                self.out = None;
                Some(now_us.saturating_sub(at))
            }
            _ => None,
        }
    }

    /// True once, when the outstanding ping has waited `lost_after` for its answer.
    pub fn expire(&mut self, now_us: u64) -> bool {
        match self.out {
            Some((_, at)) if now_us.saturating_sub(at) >= self.lost_after_us => {
                self.out = None;
                true
            }
            _ => false,
        }
    }

    pub fn outstanding(&self) -> Option<u64> {
        self.out.map(|(p, _)| p)
    }
}

/// One window. Server figures are summed over the servers.
#[derive(Clone, Debug, Default, Serialize)]
pub struct WindowReport {
    /// How long the window lasted.
    pub ms: u64,
    pub server_in: u64,
    pub server_out: u64,
    /// P2P frames that reached a server during the window.
    pub p2p_at_servers: u64,
    /// Every P2P byte of the pairs (the pingers' link, in and out).
    pub p2p_bytes: u64,
    pub sent: u64,
    pub answered: u64,
    pub lost: u64,
    /// Round trips of the answered pings, in ms: p50, p95, p99.
    pub rtt_ms: [f64; 3],
}

impl WindowReport {
    pub fn server_bytes(&self) -> u64 {
        self.server_in + self.server_out
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct BenchReport {
    /// Servers that answered every status read.
    pub servers: usize,
    pub idle: WindowReport,
    pub direct: WindowReport,
    pub via_servers: WindowReport,
    /// P2P frames that reached a server since it started, summed over the servers.
    pub p2p_at_servers_total: u64,
}

/// The servers carried no P2P: a direct exchange took place (at least one ping answered: without one
/// nothing was shown), no P2P frame reached them, and their bytes did not grow with the P2P bytes.
pub fn verdict(r: &BenchReport) -> bool {
    let grew = r.direct.server_bytes().saturating_sub(r.idle.server_bytes());
    r.direct.answered > 0 && r.p2p_at_servers_total == 0 && grew as f64 <= MARGIN * r.direct.p2p_bytes as f64
}

/// What `rm-p2pbench --json` writes: the report's figures at the top level, the settings of the run
/// under `settings` (so a figure can be traced to how it was made), and the verdict.
pub fn to_json(cfg: &BenchConfig, servers: &[String], remote_echo: bool, r: &BenchReport) -> serde_json::Value {
    let mut v = serde_json::to_value(r).expect("the report serializes");
    v["settings"] = serde_json::json!({
        "servers": servers,
        "remote_echo": remote_echo,
        "pairs": cfg.pairs,
        "rate": cfg.rate,
        "window_ms": cfg.window_ms,
        "zone_base": cfg.zone_base,
        "lost_after_ms": cfg.lost_after_ms,
        "heartbeat_ms": cfg.host.heartbeat_ms,
        "listen": cfg.listen,
        "advertise": cfg.advertise,
        "margin": MARGIN,
    });
    v["verdict"] = verdict(r).into();
    v
}

/// Runs the bench against `servers`: finds the echoers through the directory, warms up (one answered
/// ping per pair on each path, not counted), then the idle, direct and via-servers windows. With
/// `local_echo` the echoers run here, on a host of their own (`echo`); otherwise another process runs
/// them (`rm-p2pbench --echo`). Any server that does not answer a status read stops the bench with an
/// error: a verdict from the others' sums would prove nothing.
pub async fn run(cfg: &BenchConfig, servers: &[String], local_echo: bool) -> io::Result<BenchReport> {
    cfg.check().map_err(invalid)?;
    statuses(servers).await?;
    let mut echoers = None;
    if local_echo {
        // On this machine, so on a port of its own whatever `listen` says.
        let ecfg = BenchConfig { listen: "127.0.0.1:0".to_string(), advertise: None, ..cfg.clone() };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(echo(ecfg, servers.to_vec(), async move {
            let _ = stopped.await;
        }));
        echoers = Some((stop, task));
    }
    let client = Client::connect(servers, ClientConfig::default());
    let side = Side::start(cfg, &client, |i| cfg.pinger(i), |i| cfg.echoer(i)).await?;
    let mut pingers = Pingers::new(cfg, side, client);
    let report = pingers.measure(cfg, servers).await;
    pingers.side.shutdown();
    if let Some((stop, task)) = echoers {
        let _ = stop.send(());
        let _ = task.await;
    }
    report
}

/// Hosts the echoers and answers pings on both paths until `until` completes: a direct ping with the
/// same body sent back, a change of the pinger's row with a change of its own row whose `caps` name
/// the version answered.
pub async fn echo(cfg: BenchConfig, servers: Vec<String>, until: impl Future<Output = ()> + Send) -> io::Result<()> {
    cfg.check().map_err(invalid)?;
    let client = Client::connect(&servers, ClientConfig::default());
    let mut side = Side::start(&cfg, &client, |i| cfg.echoer(i), |i| cfg.pinger(i)).await?;
    let n = cfg.pairs as usize;
    let mut ids: Vec<MsgIds> = (0..cfg.pairs).map(|i| cfg.echoer(i).0).map(|id| MsgIds::new(id, side.row(id).incarnation)).collect();
    let mut pinger_rows: Vec<Option<Row>> = vec![None; n];
    let mut answered: Vec<(u64, u64)> = vec![(0, 0); n];
    let wake = side.host.wake();
    tokio::pin!(until);
    let mut pending: Option<(u16, SubEvent)> = None;
    loop {
        let changes: Vec<(u16, SubEvent)> = pending.take().into_iter().chain(std::iter::from_fn(|| side.subs.try_recv().ok())).collect();
        for (i, ev) in changes {
            let SubEvent::Up(row) = ev else { continue };
            let i = i as usize;
            if row.id != cfg.pinger(i as u16).0 {
                continue;
            }
            if pinger_rows[i].as_ref().map_or(true, |r| row.key() > r.key()) {
                pinger_rows[i] = Some(row.clone());
            }
            if row.key() > answered[i] {
                answered[i] = row.key();
                let version = row.version;
                side.host.change(cfg.echoer(i as u16).0, |r| r.caps = Caps(version));
            }
        }
        for ev in side.host.poll(side.clock.ms()) {
            let LinkEvent::Received(env) = ev else { continue };
            let Some(i) = pair_of(&cfg, env.to, true) else { continue };
            let i = i as usize;
            if env.from != cfg.pinger(i as u16).0 || !matches!(env.body, Body::Summary(_)) {
                continue;
            }
            let Some(addr) = pinger_rows[i].as_ref().map(|r| r.addr.clone()) else { continue };
            let back = Envelope { id: ids[i].fresh(), from: env.to, to: env.from, hops: 0, created_ms: now_ms(), body: env.body };
            side.host.send(Outgoing { addr, env: back });
        }
        tokio::select! {
            _ = &mut until => break,
            _ = wake.notified() => {}
            ev = side.subs.recv() => pending = ev,
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
    }
    side.shutdown();
    Ok(())
}

fn invalid(why: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

/// Every server's status, or an error naming the first that does not answer.
async fn statuses(servers: &[String]) -> io::Result<Vec<NodeStatus>> {
    let mut all = Vec::new();
    for a in servers {
        match client::status(a).await {
            Some(s) => all.push(s),
            None => return Err(io::Error::new(io::ErrorKind::Other, format!("server {a} did not answer a status read"))),
        }
    }
    Ok(all)
}

fn sum(st: &[NodeStatus], f: impl Fn(&NodeStatus) -> u64) -> u64 {
    st.iter().map(f).sum()
}

/// How much one counter grew, summed over the servers, between two reads of the same servers (in the
/// same order). A counter that went down means the server restarted in between: summed with the
/// others', its drop would hide their growth, so it is an error naming it (review of D104).
fn growth(before: &[NodeStatus], after: &[NodeStatus], f: fn(&NodeStatus) -> u64) -> Result<u64, String> {
    let mut total = 0;
    for (b, a) in before.iter().zip(after) {
        if a.id != b.id || f(a) < f(b) {
            return Err(format!("server {} restarted during the bench (its counters went back), so the figures cannot be trusted", a.id));
        }
        total += f(a) - f(b);
    }
    Ok(total)
}

fn other(why: String) -> io::Error {
    io::Error::new(io::ErrorKind::Other, why)
}

/// Which pair `id` belongs to, as its echoer (`echoer`) or its pinger.
fn pair_of(cfg: &BenchConfig, id: PeerId, echoer: bool) -> Option<u16> {
    let off = id.checked_sub(ID_BASE + echoer as ClientId)?;
    (off % 2 == 0 && off / 2 < cfg.pairs as ClientId).then(|| (off / 2) as u16)
}

/// A direct ping: an incident summary, the type the workload sends, whose ID carries the ping number.
fn ping_body(pinger: PeerId, zone: ZoneId, n: u64) -> Body {
    let spec = IncidentSpec { reporter: pinger, category: Category::BlockedRoad, zone, severity: 3, created_ms: now_ms(), ttl_ms: 60_000 };
    let incident = Incident { id: RequestId { client: pinger, seq: n }, spec, status: IncidentStatus::Open };
    Body::Summary(IncidentChange { incident, changed_at: n, outcome: None })
}

/// One side of the bench: a `PeerHost` with one peer per pair, each subscribed to its partner's zone;
/// the subscriptions' changes arrive on `subs`, tagged with the pair.
struct Side {
    host: PeerHost,
    clock: Clock,
    subs: mpsc::UnboundedReceiver<(u16, SubEvent)>,
    /// Kept so that `subs` never reports closed while the side runs.
    _keep: mpsc::UnboundedSender<(u16, SubEvent)>,
    forwarders: Vec<JoinHandle<()>>,
}

impl Side {
    async fn start(cfg: &BenchConfig, client: &Client, me: impl Fn(u16) -> (ClientId, ZoneId), partner: impl Fn(u16) -> (ClientId, ZoneId)) -> io::Result<Side> {
        let mut host = PeerHost::start(&cfg.listen, cfg.advertise.as_deref(), client.clone(), cfg.host.clone(), cfg.link).await?;
        let clock = Clock::new();
        // A send counts from the last poll: poll once before the first (D103).
        host.poll(clock.ms());
        let (tx, subs) = mpsc::unbounded_channel();
        let mut forwarders = Vec::new();
        for i in 0..cfg.pairs {
            let (id, zone) = me(i);
            host.add(Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: Vec::new() });
            let mut sub = client.dir_subscribe(Filter { zone: Some(partner(i).1), caps: Caps::NONE, listening: None });
            let tx = tx.clone();
            forwarders.push(tokio::spawn(async move {
                while let Some(ev) = sub.recv().await {
                    if tx.send((i, ev)).is_err() {
                        return;
                    }
                }
            }));
        }
        Ok(Side { host, clock, subs, _keep: tx, forwarders })
    }

    fn row(&self, id: ClientId) -> Row {
        self.host.host().row(id).expect("a hosted peer has a row")
    }

    /// Every peer leaves, and the subscriptions end.
    fn shutdown(self) {
        for f in &self.forwarders {
            f.abort();
        }
        self.host.shutdown();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Path {
    Direct,
    ViaServers,
}

struct Pair {
    id: PeerId,
    zone: ZoneId,
    ids: MsgIds,
    echoer: ClientId,
    /// The newest row of the echoer seen, from the directory query or the subscription.
    echoer_row: Option<Row>,
    pacer: Pacer,
    next: u64,
}

#[derive(Default)]
struct Tally {
    sent: u64,
    answered: u64,
    lost: u64,
    rtts_us: Vec<u64>,
    answered_by: Vec<bool>,
}

struct Pingers {
    side: Side,
    client: Client,
    pairs: Vec<Pair>,
}

impl Pingers {
    fn new(cfg: &BenchConfig, side: Side, client: Client) -> Pingers {
        let pairs = (0..cfg.pairs)
            .map(|i| {
                let (id, zone) = cfg.pinger(i);
                let ids = MsgIds::new(id, side.row(id).incarnation);
                Pair { id, zone, ids, echoer: cfg.echoer(i).0, echoer_row: None, pacer: Pacer::new(0, 0), next: 0 }
            })
            .collect();
        Pingers { side, client, pairs }
    }

    async fn measure(&mut self, cfg: &BenchConfig, servers: &[String]) -> io::Result<BenchReport> {
        self.find(cfg).await?;
        for path in [Path::Direct, Path::ViaServers] {
            self.exchange(cfg, Some(path), cfg.find_timeout_ms, true).await?;
        }
        let first = statuses(servers).await?;
        let idle = self.window(cfg, servers, None).await?;
        let direct = self.window(cfg, servers, Some(Path::Direct)).await?;
        let via_servers = self.window(cfg, servers, Some(Path::ViaServers)).await?;
        let last = statuses(servers).await?;
        // A restart between two windows' reads would not show inside either window.
        growth(&first, &last, |s| s.sent.wire_in.1).map_err(other)?;
        Ok(BenchReport { servers: servers.len(), idle, direct, via_servers, p2p_at_servers_total: sum(&last, |s| s.sent.p2p_in.0) })
    }

    /// Each echoer's row, found by a zone query.
    async fn find(&mut self, cfg: &BenchConfig) -> io::Result<()> {
        let end = Instant::now() + Duration::from_millis(cfg.find_timeout_ms);
        for i in 0..cfg.pairs {
            let (id, zone) = cfg.echoer(i);
            loop {
                let rows = self.client.dir_query(Query::InZone(zone)).await.map(|a| a.rows).unwrap_or_default();
                if let Some(row) = rows.into_iter().find(|r| r.id == id) {
                    self.pairs[i as usize].echoer_row = Some(row);
                    break;
                }
                if Instant::now() >= end {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, format!("echoer {id} not found in zone {zone} within {} ms", cfg.find_timeout_ms)));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        Ok(())
    }

    fn p2p_bytes(&self) -> u64 {
        let c = self.side.host.links().counters();
        c.bytes_out + c.bytes_in
    }

    async fn window(&mut self, cfg: &BenchConfig, servers: &[String], path: Option<Path>) -> io::Result<WindowReport> {
        let before = statuses(servers).await?;
        let bytes = self.p2p_bytes();
        let start = Instant::now();
        let t = self.exchange(cfg, path, cfg.window_ms, false).await?;
        let ms = start.elapsed().as_millis() as u64;
        let after = statuses(servers).await?;
        let delta = |f: fn(&NodeStatus) -> u64| growth(&before, &after, f).map_err(other);
        let mut rtts: Vec<f64> = t.rtts_us.iter().map(|us| *us as f64 / 1_000.0).collect();
        rtts.sort_by(|a, b| a.total_cmp(b));
        Ok(WindowReport {
            ms,
            server_in: delta(|s| s.sent.wire_in.1)?,
            server_out: delta(|s| s.sent.wire_out.1)?,
            p2p_at_servers: delta(|s| s.sent.p2p_in.0)?,
            p2p_bytes: self.p2p_bytes().saturating_sub(bytes),
            sent: t.sent,
            answered: t.answered,
            lost: t.lost,
            rtt_ms: [percentile(&rtts, 50.0), percentile(&rtts, 95.0), percentile(&rtts, 99.0)],
        })
    }

    /// Pings on `path` (none: idle) for `ms`, or with `warm_up` until every pair has one answer (an
    /// error if that takes longer than `ms`). Pings still outstanding at the end are not counted.
    async fn exchange(&mut self, cfg: &BenchConfig, path: Option<Path>, ms: u64, warm_up: bool) -> io::Result<Tally> {
        let Pingers { side, pairs, .. } = self;
        let interval_us = 1_000_000 / cfg.rate as u64;
        for p in pairs.iter_mut() {
            p.pacer = Pacer::new(interval_us, cfg.lost_after_ms * 1_000);
        }
        let mut t = Tally { answered_by: vec![false; pairs.len()], ..Tally::default() };
        let wake = side.host.wake();
        let start = Instant::now();
        let mut pending: Option<(u16, SubEvent)> = None;
        loop {
            let now_us = start.elapsed().as_micros() as u64;
            let changes: Vec<(u16, SubEvent)> = pending.take().into_iter().chain(std::iter::from_fn(|| side.subs.try_recv().ok())).collect();
            for (i, ev) in changes {
                let SubEvent::Up(row) = ev else { continue };
                let (i, p) = (i as usize, &mut pairs[i as usize]);
                if row.id != p.echoer || p.echoer_row.as_ref().map_or(false, |r| row.key() < r.key()) {
                    continue;
                }
                p.echoer_row = Some(row.clone());
                if path == Some(Path::ViaServers) {
                    if let Some(rtt) = p.pacer.answered(row.caps.0, now_us) {
                        t.answered += 1;
                        t.rtts_us.push(rtt);
                        t.answered_by[i] = true;
                    }
                }
            }
            for ev in side.host.poll(side.clock.ms()) {
                let LinkEvent::Received(env) = ev else { continue };
                let (Some(i), Body::Summary(c)) = (pair_of(cfg, env.to, false), &env.body) else { continue };
                let p = &mut pairs[i as usize];
                if path == Some(Path::Direct) && env.from == p.echoer {
                    if let Some(rtt) = p.pacer.answered(c.incident.id.seq, now_us) {
                        t.answered += 1;
                        t.rtts_us.push(rtt);
                        t.answered_by[i as usize] = true;
                    }
                }
            }
            if warm_up && t.answered_by.iter().all(|a| *a) {
                return Ok(t);
            }
            if now_us >= ms * 1_000 {
                if warm_up {
                    let missing: Vec<ClientId> = pairs.iter().zip(&t.answered_by).filter(|(_, a)| !**a).map(|(p, _)| p.echoer).collect();
                    return Err(io::Error::new(io::ErrorKind::TimedOut, format!("warm-up: no answer within {ms} ms from echoers {missing:?}")));
                }
                return Ok(t);
            }
            if let Some(path) = path {
                for p in pairs.iter_mut() {
                    if p.pacer.expire(now_us) {
                        t.lost += 1;
                    }
                    if !p.pacer.due(now_us) {
                        continue;
                    }
                    let ping = match path {
                        Path::Direct => {
                            let Some(addr) = p.echoer_row.as_ref().map(|r| r.addr.clone()) else { continue };
                            p.next += 1;
                            let env = Envelope { id: p.ids.fresh(), from: p.id, to: p.echoer, hops: 0, created_ms: now_ms(), body: ping_body(p.id, p.zone, p.next) };
                            side.host.send(Outgoing { addr, env });
                            p.next
                        }
                        Path::ViaServers => {
                            side.host.change(p.id, |_| {});
                            side.row(p.id).version
                        }
                    };
                    p.pacer.sent(ping, now_us);
                    t.sent += 1;
                }
            }
            tokio::select! {
                _ = wake.notified() => {}
                ev = side.subs.recv() => pending = ev,
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{NetCounters, NodeId};

    fn d() -> BenchConfig {
        BenchConfig::default()
    }

    #[test]
    fn refused_settings() {
        assert!(d().check().is_ok());
        for bad in [
            BenchConfig { pairs: 0, ..d() },
            BenchConfig { rate: 0, ..d() },
            BenchConfig { window_ms: 0, ..d() },
            BenchConfig { lost_after_ms: 0, ..d() },
            BenchConfig { pairs: 29, ..d() },
        ] {
            assert!(bad.check().is_err(), "pairs {} rate {} window {} lost {}", bad.pairs, bad.rate, bad.window_ms, bad.lost_after_ms);
        }
        assert!(BenchConfig { pairs: 28, ..d() }.check().is_ok(), "200 + 56 = 256: zones 200 to 255");
    }

    /// In the two-PC modes the rows' address is how the other PC reaches these peers: `--advertise`, or
    /// else the address bound on `--listen`. One that leads back to the other PC itself is refused.
    #[test]
    fn the_two_pc_modes_refuse_an_address_the_other_pc_cannot_reach() {
        let at = |listen: &str, advertise: Option<&str>| BenchConfig { listen: listen.to_string(), advertise: advertise.map(str::to_string), ..d() };
        for (listen, advertise) in [
            ("127.0.0.1:0", None),
            ("0.0.0.0:7400", None),
            ("[::]:7400", None),
            ("0.0.0.0:7400", Some("127.0.0.1:7400")),
            ("0.0.0.0:7400", Some("127.8.9.10:7400")),
            ("0.0.0.0:7400", Some("localhost:7400")),
            ("0.0.0.0:7400", Some("LocalHost:7400")),
            ("0.0.0.0:7400", Some("[::1]:7400")),
            ("0.0.0.0:7400", Some("0.0.0.0:7400")),
            ("0.0.0.0:7400", Some("10.7.57.12:0")),
            ("0.0.0.0:7400", Some("10.7.57.12")),
            ("0.0.0.0:7400", Some("10.7.57.12:http")),
        ] {
            let err = at(listen, advertise).check_remote().expect_err(&format!("listen {listen}, advertise {advertise:?}"));
            assert!(err.contains(advertise.unwrap_or(listen)), "the error names the address in the rows: {err}");
        }
        for (listen, advertise) in [
            ("0.0.0.0:7400", Some("10.7.57.12:7400")),
            ("0.0.0.0:0", Some("10.7.57.12:7400")),
            ("0.0.0.0:7400", Some("pc2.lab:7400")),
            ("0.0.0.0:7400", Some("[fe80::1]:7400")),
            ("10.7.57.12:7400", None),
            ("10.7.57.12:0", None),
        ] {
            assert_eq!(at(listen, advertise).check_remote(), Ok(()), "listen {listen}, advertise {advertise:?}");
        }
    }

    /// What `--json` writes: the report's figures where they always were, the settings of the run, and
    /// the verdict.
    #[test]
    fn the_json_has_the_settings_and_the_verdict() {
        let cfg = BenchConfig { pairs: 3, rate: 50, window_ms: 1_500, zone_base: 100, listen: "0.0.0.0:7401".to_string(), advertise: Some("10.7.57.11:7401".to_string()), ..d() };
        let servers = ["10.7.57.1:7000".to_string(), "10.7.57.2:7000".to_string(), "10.7.57.3:7000".to_string()];
        let v = to_json(&cfg, &servers, true, &report(104_000, 0));
        assert_eq!(v["verdict"], true);
        assert_eq!(v["direct"]["answered"], 100, "the report's figures stay at the top level");
        assert_eq!(v["servers"], 3);
        let s = &v["settings"];
        assert_eq!(s["servers"], serde_json::json!(["10.7.57.1:7000", "10.7.57.2:7000", "10.7.57.3:7000"]));
        assert_eq!(s["remote_echo"], true);
        assert_eq!(s["pairs"], 3);
        assert_eq!(s["rate"], 50);
        assert_eq!(s["window_ms"], 1_500);
        assert_eq!(s["zone_base"], 100);
        assert_eq!(s["lost_after_ms"], 5_000);
        assert_eq!(s["heartbeat_ms"], 2_000);
        assert_eq!(s["listen"], "0.0.0.0:7401");
        assert_eq!(s["advertise"], "10.7.57.11:7401");
        assert_eq!(s["margin"], 0.05);
        let v = to_json(&BenchConfig { pairs: 3, ..d() }, &servers, false, &report(105_001, 0));
        assert_eq!(v["verdict"], false, "grew past 5%");
        assert_eq!(v["settings"]["remote_echo"], false);
        assert_eq!(v["settings"]["advertise"], serde_json::Value::Null);
    }

    #[test]
    fn ids_and_zones_of_a_pair() {
        assert_eq!(d().pinger(0), (7_000_000, 200));
        assert_eq!(d().echoer(0), (7_000_001, 201));
        assert_eq!(d().pinger(3), (7_000_006, 206));
    }

    #[test]
    fn the_next_ping_waits_for_the_answer_and_the_rate() {
        let mut p = Pacer::new(50_000, 5_000_000);
        assert!(p.due(0));
        p.sent(1, 0);
        assert!(!p.due(60_000), "still outstanding");
        assert_eq!(p.answered(1, 70_000), Some(70_000));
        assert!(p.due(70_000));
        p.sent(2, 70_000);
        assert_eq!(p.answered(2, 71_000), Some(1_000));
        assert!(!p.due(100_000), "the rate");
        assert!(p.due(120_000));
    }

    #[test]
    fn a_late_answer_to_a_lost_ping_is_ignored() {
        let mut p = Pacer::new(50_000, 5_000_000);
        p.sent(1, 0);
        assert!(!p.expire(4_999_999));
        assert!(p.expire(5_000_000));
        assert!(!p.expire(5_000_001), "lost once");
        assert!(p.due(5_000_000));
        p.sent(2, 5_000_000);
        assert_eq!(p.answered(1, 5_000_100), None, "the answer to the lost ping");
        assert_eq!(p.outstanding(), Some(2));
        assert_eq!(p.answered(2, 5_000_200), Some(200));
    }

    /// Idle: 100_000 server bytes (40_000 in, 60_000 out). Direct: `direct` server bytes, 100_000 P2P
    /// bytes, and 100 pings answered.
    fn report(direct: u64, p2p_at_servers_total: u64) -> BenchReport {
        BenchReport {
            servers: 3,
            idle: WindowReport { server_in: 40_000, server_out: 60_000, ..WindowReport::default() },
            direct: WindowReport { server_in: direct / 2, server_out: direct - direct / 2, p2p_bytes: 100_000, sent: 100, answered: 100, ..WindowReport::default() },
            via_servers: WindowReport::default(),
            p2p_at_servers_total,
        }
    }

    #[test]
    fn the_verdict() {
        assert!(verdict(&report(104_000, 0)), "grew 4_000, under 5% of 100_000");
        assert!(verdict(&report(105_000, 0)), "exactly 5%");
        assert!(!verdict(&report(105_001, 0)));
        assert!(verdict(&report(99_000, 0)), "fewer bytes than idle");
        assert!(!verdict(&report(100_000, 1)), "one P2P frame reached a server");
        // Review of D104: with no ping answered there was no direct exchange, so nothing was shown.
        let r = report(99_000, 0);
        assert!(!verdict(&BenchReport { direct: WindowReport { answered: 0, ..r.direct.clone() }, ..r }), "no direct exchange took place");
    }

    fn status(id: NodeId, wire_in: u64) -> NodeStatus {
        NodeStatus { id, sent: NetCounters { wire_in: (1, wire_in), ..NetCounters::default() }, ..NodeStatus::default() }
    }

    /// Review of D104: a server that restarted between two reads has smaller counters. Summed with the
    /// others', its drop would hide their growth; it is an error naming the server instead.
    #[test]
    fn a_server_that_restarted_is_an_error_not_a_smaller_sum() {
        let f = |s: &NodeStatus| s.sent.wire_in.1;
        assert_eq!(growth(&[status(1, 100), status(2, 200)], &[status(1, 150), status(2, 260)], f), Ok(110));
        let err = growth(&[status(1, 100), status(2, 200)], &[status(1, 150), status(2, 10)], f).unwrap_err();
        assert!(err.contains("server 2"), "{err}");
    }
}
