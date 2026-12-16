//! The lab test of the P2P link (student 1, design log D105), behind `rm-p2pcheck`: the link's promises
//! checked across the client PCs, under real faults, from logs.
//!
//! **Run.** Each client PC runs one process (`run_host`) with `peers` peers behind one `PeerHost`. Host
//! *h*'s peers are in zone `zone_base + h`, so each process finds the other hosts' peers with a zone query.
//! From `t0_ms` (an epoch time all hosts are given) for `send_ms`, every peer sends numbered messages, at
//! `rate` a second, to the other hosts' peers in turn. Then nothing is sent for `quiet_ms`, so that every
//! send ends. Each process writes, per incarnation, `meta.json` and `events.csv`: every send, ending
//! (`delivered`, `gave_up`) and receipt, with its epoch time. A process that is killed leaves a log with no
//! end; one that starts again has a new incarnation (its start time) and a log of its own.
//!
//! **Verify.** `verify` reads every incarnation's log and the fault windows (`faults.csv`, written by the
//! lab script, plus the cuts the processes made themselves), and checks the promises of `PeerLink`:
//!
//! 1. **At most once:** no receiver incarnation received the same `(from, to, id)` twice.
//! 2. **One ending per send:** a send of a process that ended cleanly ended exactly once; one of a killed
//!    process at most once (promise 6: its pending sends end with no event).
//! 3. **Delivered while reachable:** a send ended `delivered` if, from just before it until the give-up
//!    time after it, no cut, stop or kill touched either host, and the receiver's incarnation the sender
//!    aimed at was running the whole time. Loss and delay do not excuse a send: the ends stay reachable.
//! 4. **Delivered means received:** a send that ended `delivered` appears in a receiver's log, unless the
//!    receiver was killed (its log may end early).
//!
//! The times come from three or four PCs' clocks (NTP keeps the lab's within ~35 ms): `margin_ms` widens
//! every window to cover that. Delivery latency is send to `Delivered` on the sender's own clock.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::client::{Client, ClientConfig};
use crate::directory::msg::{Caps, ClientId, Query, Role, Row};
use crate::directory::net::HostConfig;
use crate::peer::host::PeerHost;
use crate::peer::msg::{Body, Envelope, MsgId, MsgIds, PeerId};
use crate::peer::net::TcpConfig;
use crate::peer::{LinkEvent, Outgoing, PeerLink};
use crate::planner::ZONES;
use crate::stats::percentile;
use crate::types::{Category, Incident, IncidentChange, IncidentSpec, IncidentStatus, RequestId, ZoneId};
use crate::util::{now_ms, Clock};

/// Peer *i* of host *h* is `CHECK_BASE + 1000 h + i` (the bench uses 7,000,000 and up).
pub const CHECK_BASE: ClientId = 7_100_000;
/// Most peers on one host.
pub const MAX_PEERS: u16 = 999;
pub const EVENTS_HEADER: &str = "kind,t_ms,from,to,origin,inc,seq,peer_inc";
/// A gap this long between two turns of a process's loop (normally 1 ms apart) is recorded as a stall.
pub const STALL_MS: u64 = 500;

pub fn peer_id(host: u16, i: u16) -> PeerId {
    CHECK_BASE + 1_000 * host as ClientId + i as ClientId
}

/// The host of a peer of this test.
pub fn host_of(p: PeerId) -> Option<u16> {
    p.checked_sub(CHECK_BASE).map(|o| (o / 1_000) as u16)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    Send,
    Delivered,
    GaveUp,
    Received,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Send => "send",
            Kind::Delivered => "delivered",
            Kind::GaveUp => "gave_up",
            Kind::Received => "received",
        }
    }

    fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "send" => Kind::Send,
            "delivered" => Kind::Delivered,
            "gave_up" => Kind::GaveUp,
            "received" => Kind::Received,
            _ => return None,
        })
    }
}

/// One line of `events.csv`. `peer_inc` is, for a send, the receiver's row incarnation the sender aimed
/// at (from the directory); for a receipt, the receiving peer's own row incarnation; 0 for an ending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    pub kind: Kind,
    pub t_ms: u64,
    pub from: PeerId,
    pub to: PeerId,
    pub id: MsgId,
    pub peer_inc: u64,
}

impl Event {
    pub fn to_csv(&self) -> String {
        format!("{},{},{},{},{},{},{},{}", self.kind.as_str(), self.t_ms, self.from, self.to, self.id.origin, self.id.incarnation, self.id.seq, self.peer_inc)
    }

    pub fn parse(line: &str) -> Option<Event> {
        let f: Vec<&str> = line.trim().split(',').collect();
        if f.len() != 8 {
            return None;
        }
        let n = |i: usize| f[i].parse::<u64>().ok();
        Some(Event { kind: Kind::parse(f[0])?, t_ms: n(1)?, from: n(2)?, to: n(3)?, id: MsgId { origin: n(4)?, incarnation: n(5)?, seq: n(6)? }, peer_inc: n(7)? })
    }

    /// The send this event is about: `(from, to, id)`.
    pub fn key(&self) -> (PeerId, PeerId, MsgId) {
        (self.from, self.to, self.id)
    }
}

/// One process's description of itself, `meta.json`. Times are epoch ms.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Meta {
    pub host: u16,
    /// The process's own incarnation: its start time.
    pub incarnation: u64,
    pub peers: Vec<PeerId>,
    /// Each peer's row incarnation, which the host gives it when the peer is added (`ClientHost::add`),
    /// a few ms apart: the incarnation senders see in the row, and the one in its message IDs.
    #[serde(default)]
    pub peer_incs: BTreeMap<PeerId, u64>,
    pub start_ms: u64,
    /// Its peers were hosted and listening.
    pub listening_ms: u64,
    /// It knew every other host's peers (`None`: not before it ended).
    pub found_ms: Option<u64>,
    pub t0_ms: u64,
    pub send_end_ms: u64,
    /// Set when the process ended on its own; `None`: it was killed.
    pub end_ms: Option<u64>,
    /// The cuts it made itself (`--app-cut`), as `(start_ms, end_ms)`.
    pub app_cuts: Vec<(u64, u64)>,
    /// Times its loop did not run for more than `STALL_MS` (the machine or the process stood still), as
    /// `(start_ms, end_ms)`. A process that does not run cannot be reached, as when it is frozen.
    #[serde(default)]
    pub stalls: Vec<(u64, u64)>,
    /// The link's counters at the end, and the highest resident memory seen.
    pub counters: BTreeMap<String, u64>,
    pub max_rss_kb: Option<u64>,
    pub settings: BTreeMap<String, String>,
}

/// A fault window from `faults.csv` (`host,kind,start_ms,end_ms`). Host 0: no one client host (a server
/// fault, or every client host).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    pub host: u16,
    pub kind: String,
    pub start_ms: u64,
    pub end_ms: u64,
}

impl Fault {
    pub fn parse(line: &str) -> Option<Fault> {
        let f: Vec<&str> = line.trim().split(',').collect();
        if f.len() != 4 {
            return None;
        }
        Some(Fault { host: f[0].parse().ok()?, kind: f[1].to_string(), start_ms: f[2].parse().ok()?, end_ms: f[3].parse().ok()? })
    }

    /// Whether the fault makes a host unreachable, so that its sends and those to it may give up. Loss
    /// and delay do not: the link must carry its messages through them. Server faults do not either:
    /// once peers have found each other, P2P does not need the cloud.
    pub fn excuses(&self) -> bool {
        matches!(self.kind.as_str(), "cut" | "app_cut" | "stop" | "kill" | "stall")
    }

    fn touches(&self, host: u16, from_ms: u64, to_ms: u64) -> bool {
        (self.host == host || self.host == 0) && self.start_ms < to_ms && from_ms < self.end_ms
    }
}

/// One incarnation of one host's process: its `meta.json` and its events.
#[derive(Clone, Debug, Default)]
pub struct Incarnation {
    pub meta: Meta,
    pub events: Vec<Event>,
}

impl Incarnation {
    /// While it could receive: from listening until it ended, or until its last event if it was killed.
    fn alive(&self) -> (u64, u64) {
        let last = self.events.iter().map(|e| e.t_ms).max().unwrap_or(self.meta.listening_ms);
        (self.meta.listening_ms, self.meta.end_ms.unwrap_or(last))
    }

    fn clean(&self) -> bool {
        self.meta.end_ms.is_some()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct VerifyParams {
    /// The link's give-up time (`LinkTimers::give_up_ms`).
    pub give_up_ms: u64,
    /// Added on both sides of every window, for clock offsets between the PCs and scheduling.
    pub margin_ms: u64,
    /// The frozen-receiver run (a known limit of the TCP link): duplicates are counted, not failures.
    pub allow_duplicates: bool,
}

impl Default for VerifyParams {
    fn default() -> Self {
        VerifyParams { give_up_ms: TcpConfig::default().timers.give_up_ms, margin_ms: 1_000, allow_duplicates: false }
    }
}

/// A restarted process: how long after it was listening it first received and first had a send delivered.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Resume {
    pub host: u16,
    pub incarnation: u64,
    pub first_received_ms: Option<u64>,
    pub first_delivered_ms: Option<u64>,
}

/// What `verify` found. `pass` is true when no rule was broken and rule 3 applied to at least one send.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct VerifyReport {
    pub pass: bool,
    pub incarnations: usize,
    pub killed: usize,
    pub sends: u64,
    pub delivered: u64,
    pub gave_up: u64,
    /// Sends of killed processes that never ended (promise 6).
    pub no_ending: u64,
    /// Sends rule 3 applies to, and how many of them were delivered.
    pub required: u64,
    pub required_delivered: u64,
    pub received: u64,
    /// Second and later copies of a `(from, to, id)` at one receiver incarnation.
    pub duplicates: u64,
    /// Receipts with a lower `seq` than one already received from the same sender (promise 5 allows it).
    pub reordered: u64,
    /// Send to `Delivered`, ms: p50, p95, p99; overall, for sends made inside a fault window, and outside.
    pub latency_ms: [f64; 3],
    pub latency_in_faults_ms: [f64; 3],
    pub latency_outside_ms: [f64; 3],
    pub delivered_in_faults: u64,
    /// Stalls the processes recorded (`Meta::stalls`), and their total length.
    pub stalls: u64,
    pub stalled_ms: u64,
    /// Per incarnation `(host, incarnation, ms from listening to knowing every partner)`.
    pub find_ms: Vec<(u16, u64, Option<u64>)>,
    pub resumes: Vec<Resume>,
    pub violation_counts: BTreeMap<String, u64>,
    /// The first violations, in words.
    pub violations: Vec<String>,
}

const MAX_LISTED: usize = 50;

fn three(sorted: &[f64]) -> [f64; 3] {
    [percentile(sorted, 50.0), percentile(sorted, 95.0), percentile(sorted, 99.0)]
}

/// Checks the four rules of the module doc over every incarnation's log and the fault windows.
pub fn verify(incs: &[Incarnation], faults: &[Fault], p: &VerifyParams) -> VerifyReport {
    let mut r = VerifyReport { incarnations: incs.len(), killed: incs.iter().filter(|i| !i.clean()).count(), ..VerifyReport::default() };
    let violate = |r: &mut VerifyReport, rule: &str, what: String| {
        *r.violation_counts.entry(rule.to_string()).or_default() += 1;
        if r.violations.len() < MAX_LISTED {
            r.violations.push(format!("{rule}: {what}"));
        }
    };
    // The cuts processes made themselves count as faults of their host.
    let mut faults = faults.to_vec();
    for inc in incs {
        for (s, e) in &inc.meta.app_cuts {
            faults.push(Fault { host: inc.meta.host, kind: "app_cut".into(), start_ms: *s, end_ms: *e });
        }
        for (s, e) in &inc.meta.stalls {
            r.stalls += 1;
            r.stalled_ms += e.saturating_sub(*s);
            faults.push(Fault { host: inc.meta.host, kind: "stall".into(), start_ms: *s, end_ms: *e });
        }
    }
    let excused = |host: u16, a: u64, b: u64| faults.iter().any(|f| f.excuses() && f.touches(host, a, b));
    let in_fault = |a: u64, b: u64| faults.iter().any(|f| f.start_ms < b && a < f.end_ms);
    // A peer's row incarnation names the process incarnation that hosted it.
    let by_peer: HashMap<(PeerId, u64), &Incarnation> = incs.iter().flat_map(|i| i.meta.peer_incs.iter().map(move |(p, inc)| ((*p, *inc), i))).collect();

    // Receipts, by receiver incarnation; endings, by send.
    let mut receipts: HashMap<(PeerId, u64, PeerId, MsgId), u32> = HashMap::new();
    let mut received_any: BTreeSet<(PeerId, PeerId, MsgId)> = BTreeSet::new();
    let mut endings: HashMap<(PeerId, PeerId, MsgId), Vec<(Kind, u64)>> = HashMap::new();
    for inc in incs {
        for e in &inc.events {
            match e.kind {
                Kind::Received => {
                    r.received += 1;
                    *receipts.entry((e.to, e.peer_inc, e.from, e.id)).or_default() += 1;
                    received_any.insert(e.key());
                }
                Kind::Delivered | Kind::GaveUp => endings.entry(e.key()).or_default().push((e.kind, e.t_ms)),
                Kind::Send => {}
            }
        }
    }
    // Rule 1: at most once per receiver incarnation.
    let mut twice: Vec<_> = receipts.iter().filter(|(_, n)| **n > 1).collect();
    twice.sort();
    for ((to, inc, from, id), n) in twice {
        r.duplicates += u64::from(*n - 1);
        if !p.allow_duplicates {
            violate(&mut r, "at most once", format!("{to} (incarnation {inc}) received {id:?} from {from} {n} times"));
        }
    }
    // Rules 2, 3 and 4, send by send.
    let (mut lat, mut lat_in, mut lat_out) = (Vec::new(), Vec::new(), Vec::new());
    for inc in incs {
        for s in inc.events.iter().filter(|e| e.kind == Kind::Send) {
            r.sends += 1;
            let ends = endings.get(&s.key()).map_or(&[][..], |v| &v[..]);
            if inc.clean() {
                if ends.len() != 1 {
                    violate(&mut r, "one ending", format!("{}->{} {:?} sent at {} ended {} times", s.from, s.to, s.id, s.t_ms, ends.len()));
                }
            } else if ends.len() > 1 {
                violate(&mut r, "one ending", format!("{}->{} {:?} of a killed process ended {} times", s.from, s.to, s.id, ends.len()));
            }
            if ends.is_empty() {
                r.no_ending += u64::from(!inc.clean());
            }
            let delivered = ends.iter().find(|(k, _)| *k == Kind::Delivered).map(|(_, t)| *t);
            r.delivered += u64::from(delivered.is_some());
            r.gave_up += ends.iter().filter(|(k, _)| *k == Kind::GaveUp).count() as u64;
            if let Some(t) = delivered {
                let d = t.saturating_sub(s.t_ms) as f64;
                lat.push(d);
                if in_fault(s.t_ms, t.max(s.t_ms + 1)) {
                    r.delivered_in_faults += 1;
                    lat_in.push(d);
                } else {
                    lat_out.push(d);
                }
            }
            // Rule 3: delivered while reachable.
            let (Some(to_host), from_host) = (host_of(s.to), inc.meta.host) else { continue };
            let (a, b) = (s.t_ms.saturating_sub(p.margin_ms), s.t_ms + p.give_up_ms + p.margin_ms);
            let receiver = by_peer.get(&(s.to, s.peer_inc));
            let receiver_up = receiver.is_some_and(|i| {
                let (up, down) = i.alive();
                up <= s.t_ms && down >= s.t_ms + p.give_up_ms + p.margin_ms
            });
            if inc.clean() && receiver_up && !excused(from_host, a, b) && !excused(to_host, a, b) {
                r.required += 1;
                if delivered.is_some() {
                    r.required_delivered += 1;
                } else {
                    violate(&mut r, "delivered while reachable", format!("{}->{} {:?} sent at {} ended {:?}", s.from, s.to, s.id, s.t_ms, ends));
                }
            }
            // Rule 4: delivered means received, unless the receiver was killed.
            if delivered.is_some() && !received_any.contains(&s.key()) && receiver.is_some_and(|i| i.clean()) {
                violate(&mut r, "delivered means received", format!("{}->{} {:?} was acknowledged but is in no receiver's log", s.from, s.to, s.id));
            }
        }
    }
    for v in [&mut lat, &mut lat_in, &mut lat_out] {
        v.sort_by(|a, b| a.total_cmp(b));
    }
    (r.latency_ms, r.latency_in_faults_ms, r.latency_outside_ms) = (three(&lat), three(&lat_in), three(&lat_out));
    // Out of order: per receiver incarnation and sender incarnation, a seq below one already received.
    for inc in incs {
        let mut highest: HashMap<(PeerId, PeerId, u64), u64> = HashMap::new();
        let mut got: Vec<&Event> = inc.events.iter().filter(|e| e.kind == Kind::Received).collect();
        got.sort_by_key(|e| e.t_ms);
        for e in got {
            let h = highest.entry((e.to, e.from, e.id.incarnation)).or_insert(0);
            if e.id.seq < *h {
                r.reordered += 1;
            }
            *h = (*h).max(e.id.seq);
        }
    }
    // Discovery, and what a restarted process did first.
    let first_start: HashMap<u16, u64> = incs.iter().fold(HashMap::new(), |mut m, i| {
        let s = m.entry(i.meta.host).or_insert(u64::MAX);
        *s = (*s).min(i.meta.start_ms);
        m
    });
    for inc in incs {
        let m = &inc.meta;
        r.find_ms.push((m.host, m.incarnation, m.found_ms.map(|f| f.saturating_sub(m.listening_ms))));
        if inc.clean() && m.found_ms.is_none() {
            violate(&mut r, "partners found", format!("host {} incarnation {} never knew every other host's peers", m.host, m.incarnation));
        }
        if m.start_ms > first_start[&m.host] {
            let first = |k: Kind| inc.events.iter().filter(|e| e.kind == k).map(|e| e.t_ms).min().map(|t| t.saturating_sub(m.listening_ms));
            r.resumes.push(Resume { host: m.host, incarnation: m.incarnation, first_received_ms: first(Kind::Received), first_delivered_ms: first(Kind::Delivered) });
        }
    }
    // A run where every send was excused (faults, stalls) checked nothing, so it does not pass either.
    r.pass = r.violation_counts.is_empty() && r.required > 0;
    r
}

// ---------------------------------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------------------------------

/// Every incarnation under `dir`: each subdirectory with a `meta.json` and an `events.csv`.
pub fn load_dir(dir: &Path) -> io::Result<Vec<Incarnation>> {
    let mut out = Vec::new();
    let mut subs: Vec<PathBuf> = std::fs::read_dir(dir)?.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.join("meta.json").is_file()).collect();
    subs.sort();
    for sub in subs {
        let meta: Meta = serde_json::from_slice(&std::fs::read(sub.join("meta.json"))?).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", sub.display())))?;
        let mut events = Vec::new();
        if let Ok(f) = File::open(sub.join("events.csv")) {
            for line in BufReader::new(f).lines() {
                // A killed process may leave a cut-off last line: it does not parse, and is left out.
                if let Some(e) = Event::parse(&line?) {
                    events.push(e);
                }
            }
        }
        out.push(Incarnation { meta, events });
    }
    Ok(out)
}

/// The fault windows of a `faults.csv` (a header line and lines that do not parse are skipped).
pub fn load_faults(path: &Path) -> io::Result<Vec<Fault>> {
    Ok(std::fs::read_to_string(path)?.lines().filter_map(Fault::parse).collect())
}

/// `events.csv`, written as the run goes and flushed every 100 ms, so a killed process loses little.
struct EventLog {
    w: BufWriter<File>,
    flushed: Instant,
}

impl EventLog {
    fn create(path: &Path) -> io::Result<EventLog> {
        let mut w = BufWriter::new(File::create(path)?);
        writeln!(w, "{EVENTS_HEADER}")?;
        Ok(EventLog { w, flushed: Instant::now() })
    }

    fn log(&mut self, e: &Event) {
        let _ = writeln!(self.w, "{}", e.to_csv());
    }

    fn tick(&mut self) {
        if self.flushed.elapsed() >= Duration::from_millis(100) {
            let _ = self.w.flush();
            self.flushed = Instant::now();
        }
    }
}

fn write_meta(dir: &Path, m: &Meta) -> io::Result<()> {
    let tmp = dir.join("meta.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(m).expect("meta serializes"))?;
    std::fs::rename(tmp, dir.join("meta.json"))
}

/// This process's resident memory, where the system tells it (Linux).
fn rss_kb() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    s.lines().find(|l| l.starts_with("VmRSS:"))?.split_whitespace().nth(1)?.parse().ok()
}

// ---------------------------------------------------------------------------------------------------
// The run
// ---------------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct CheckConfig {
    /// This host, 1 to `hosts`.
    pub host: u16,
    pub hosts: u16,
    pub peers: u16,
    /// Messages a second per peer.
    pub rate: f64,
    pub t0_ms: u64,
    pub send_ms: u64,
    pub quiet_ms: u64,
    /// Windows with no sends, as `(from, to)` ms after `t0_ms` (the idle-close scenario).
    pub pauses: Vec<(u64, u64)>,
    /// Cuts this process makes itself (every peer out of coverage), as `(at, length)` ms after `t0_ms`:
    /// the stand-in for a network cut where `tc` needs a `sudo` the lab PC does not give.
    pub app_cuts: Vec<(u64, u64)>,
    pub zone_base: ZoneId,
    pub listen: String,
    pub advertise: Option<String>,
    pub out: PathBuf,
    pub host_cfg: HostConfig,
    pub link: TcpConfig,
}

impl Default for CheckConfig {
    fn default() -> Self {
        CheckConfig {
            host: 1,
            hosts: 3,
            peers: 20,
            rate: 5.0,
            t0_ms: 0,
            send_ms: 40_000,
            quiet_ms: 12_000,
            pauses: Vec::new(),
            app_cuts: Vec::new(),
            zone_base: 220,
            listen: "127.0.0.1:0".to_string(),
            advertise: None,
            out: PathBuf::from("results/p2-check"),
            host_cfg: HostConfig::default(),
            link: TcpConfig::default(),
        }
    }
}

impl CheckConfig {
    pub fn check(&self) -> Result<(), &'static str> {
        if self.hosts < 2 || self.host == 0 || self.host > self.hosts {
            return Err("at least two hosts, and --host between 1 and --hosts");
        }
        if self.peers == 0 || self.peers > MAX_PEERS {
            return Err("between 1 and 999 peers per host");
        }
        if !(self.rate > 0.0) || self.rate > 1_000.0 {
            return Err("a rate above 0 and at most 1,000 messages a second per peer");
        }
        if self.zone_base as u32 + self.hosts as u32 >= ZONES as u32 {
            return Err("the hosts' zones go past the last zone (255): a lower zone base");
        }
        Ok(())
    }

    pub fn zone(&self, host: u16) -> ZoneId {
        self.zone_base + host
    }

    fn settings(&self) -> BTreeMap<String, String> {
        let mut s = BTreeMap::new();
        for (k, v) in [
            ("hosts", self.hosts.to_string()),
            ("peers", self.peers.to_string()),
            ("rate", self.rate.to_string()),
            ("send_ms", self.send_ms.to_string()),
            ("quiet_ms", self.quiet_ms.to_string()),
            ("pauses", format!("{:?}", self.pauses)),
            ("app_cuts", format!("{:?}", self.app_cuts)),
            ("zone_base", self.zone_base.to_string()),
            ("listen", self.listen.clone()),
            ("advertise", self.advertise.clone().unwrap_or_default()),
            ("heartbeat_ms", self.host_cfg.heartbeat_ms.to_string()),
            ("give_up_ms", self.link.timers.give_up_ms.to_string()),
            ("remember_ms", self.link.timers.remember_ms.to_string()),
        ] {
            s.insert(k.to_string(), v);
        }
        s
    }
}

/// A message: an incident summary, the type peers send each other, numbered by the send.
fn message(from: PeerId, zone: ZoneId, n: u64) -> Body {
    let spec = IncidentSpec { reporter: from, category: Category::BlockedRoad, zone, severity: 3, created_ms: now_ms(), ttl_ms: 60_000 };
    let incident = Incident { id: RequestId { client: from, seq: n }, spec, status: IncidentStatus::Open };
    Body::Summary(IncidentChange { incident, changed_at: n, outcome: None })
}

/// The link's counters, by name, for `meta.json`.
fn counters(host: &PeerHost) -> BTreeMap<String, u64> {
    let c = host.links().counters();
    let l = c.link;
    [
        ("sent", l.sent),
        ("transmitted", l.transmitted),
        ("resent", l.resent),
        ("delivered", l.delivered),
        ("gave_up", l.gave_up),
        ("received", l.received),
        ("duplicates", l.duplicates),
        ("connects", c.connects),
        ("connect_failed", c.connect_failed),
        ("accepted", c.accepted),
        ("adopted", c.adopted),
        ("closed_idle", c.closed_idle),
        ("aborted_stalled", c.aborted_stalled),
        ("dropped_queue_full", c.dropped_queue_full),
        ("dropped_down", c.dropped_down),
        ("dropped_stale_queue", c.dropped_stale_queue),
        ("dropped_stale_inbox", c.dropped_stale_inbox),
        ("dropped_inbox_full", c.dropped_inbox_full),
        ("dropped_offline", c.dropped_offline),
        ("delivers_out", c.delivers_out),
        ("acks_out", c.acks_out),
        ("bytes_out", c.bytes_out),
        ("bytes_in", c.bytes_in),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// A partner as this host knows it from the directory.
struct Partner {
    addr: String,
    key: (u64, u64),
}

/// One host's process: hosts its peers, finds the others, sends from `t0_ms` for `send_ms`, waits
/// `quiet_ms`, and writes its incarnation's `meta.json` and `events.csv` under `out/h<host>-<incarnation>`.
/// Returns that directory.
pub async fn run_host(cfg: &CheckConfig, servers: &[String]) -> io::Result<PathBuf> {
    cfg.check().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let incarnation = now_ms();
    let dir = cfg.out.join(format!("h{}-{incarnation}", cfg.host));
    std::fs::create_dir_all(&dir)?;
    let mut log = EventLog::create(&dir.join("events.csv"))?;
    let client = Client::connect(servers, ClientConfig::default());
    // The host gives each peer its own clock as incarnation, not the process's above: a later
    // millisecond, so that a log that confuses the two never agrees by chance.
    tokio::time::sleep(Duration::from_millis(2)).await;
    let mut host = PeerHost::start(&cfg.listen, cfg.advertise.as_deref(), client.clone(), cfg.host_cfg.clone(), cfg.link).await?;
    let clock = Clock::new();
    // A send counts from the last poll: poll once before the first (D103).
    host.poll(clock.ms());
    let me: Vec<PeerId> = (0..cfg.peers).map(|i| peer_id(cfg.host, i)).collect();
    let mut peer_incs = BTreeMap::new();
    for &id in &me {
        host.add(Row { id, incarnation, version: 1, role: Role::User, zone: cfg.zone(cfg.host), caps: Caps::NONE, addr: String::new(), resources: Vec::new(), subscribed: Vec::new() });
        // The host gives the row its own incarnation (its clock when the peer was added).
        let inc = host.host().row(id).map_or(incarnation, |r| r.incarnation);
        peer_incs.insert(id, inc);
    }
    let mut meta = Meta {
        host: cfg.host,
        incarnation,
        peers: me.clone(),
        peer_incs: peer_incs.clone(),
        start_ms: incarnation,
        listening_ms: now_ms(),
        t0_ms: cfg.t0_ms,
        send_end_ms: cfg.t0_ms + cfg.send_ms,
        settings: cfg.settings(),
        ..Meta::default()
    };
    write_meta(&dir, &meta)?;
    // The other hosts' peers, found by zone queries every 500 ms for the whole run, so a partner that
    // restarts at a new address is found again.
    let expected: BTreeSet<PeerId> = (1..=cfg.hosts).filter(|h| *h != cfg.host).flat_map(|h| (0..cfg.peers).map(move |i| peer_id(h, i))).collect();
    let (rows_tx, mut rows) = tokio::sync::mpsc::unbounded_channel::<Row>();
    let mut finders = Vec::new();
    for h in (1..=cfg.hosts).filter(|h| *h != cfg.host) {
        let (client, tx, zone) = (client.clone(), rows_tx.clone(), cfg.zone(h));
        finders.push(tokio::spawn(async move {
            loop {
                if let Ok(a) = client.dir_query(Query::InZone(zone)).await {
                    for row in a.rows {
                        if tx.send(row).is_err() {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }));
    }
    let mut partners: BTreeMap<PeerId, Partner> = BTreeMap::new();
    let order: Vec<PeerId> = expected.iter().copied().collect();
    let mut ids: Vec<MsgIds> = me.iter().map(|id| MsgIds::new(*id, peer_incs[id])).collect();
    let interval_ms = (1_000.0 / cfg.rate).max(1.0);
    // The schedule (sends, pauses, cuts, the end) runs on this process's monotonic clock, in ms after t0,
    // with t0 converted once: a step of the wall clock (NTP, a virtual machine that was paused) does not
    // shorten the send window. Event times stay on the wall clock, which every PC's log shares.
    let t0 = clock.ms() as i64 + (cfg.t0_ms as i64 - now_ms() as i64);
    // Peers start a little apart, so the host does not send in bursts.
    let mut next: Vec<f64> = (0..me.len()).map(|i| interval_ms * i as f64 / me.len() as f64).collect();
    let mut turn: Vec<usize> = (0..me.len()).map(|i| i * order.len().max(1) / me.len()).collect();
    let mut n: Vec<u64> = vec![0; me.len()];
    let mut cut_at: Vec<(i64, i64)> = cfg.app_cuts.iter().map(|(at, len)| (*at as i64, (at + len) as i64)).collect();
    let mut cut_on: Option<(u64, i64)> = None;
    let (send_ms, end) = (cfg.send_ms as i64, (cfg.send_ms + cfg.quiet_ms) as i64);
    let wake = host.wake();
    let mut sampled = Instant::now() - Duration::from_secs(1);
    let (mut last_turn, mut last_wall) = (clock.ms(), now_ms());
    loop {
        let now = now_ms();
        let at = clock.ms() as i64 - t0;
        if clock.ms().saturating_sub(last_turn) > STALL_MS {
            meta.stalls.push((last_wall, now));
        }
        (last_turn, last_wall) = (clock.ms(), now);
        while let Ok(row) = rows.try_recv() {
            if !expected.contains(&row.id) || row.addr.is_empty() {
                continue;
            }
            let newer = partners.get(&row.id).map_or(true, |p| row.key() > p.key);
            if newer {
                partners.insert(row.id, Partner { addr: row.addr.clone(), key: row.key() });
            }
        }
        if meta.found_ms.is_none() && partners.len() == expected.len() {
            meta.found_ms = Some(now);
            write_meta(&dir, &meta)?;
        }
        // The process's own cuts: every peer out of coverage, then back.
        if cut_on.is_none() {
            if let Some(i) = cut_at.iter().position(|(s, _)| at >= *s) {
                let c = cut_at.remove(i);
                for &id in &me {
                    host.set_online(id, false);
                }
                cut_on = Some((now, c.1));
            }
        }
        if let Some((began, until)) = cut_on {
            if at >= until {
                for &id in &me {
                    host.set_online(id, true);
                }
                meta.app_cuts.push((began, now));
                cut_on = None;
            }
        }
        for ev in host.poll(clock.ms()) {
            let t = now_ms();
            match ev {
                LinkEvent::Received(env) => {
                    let peer_inc = peer_incs.get(&env.to).copied().unwrap_or(0);
                    log.log(&Event { kind: Kind::Received, t_ms: t, from: env.from, to: env.to, id: env.id, peer_inc })
                }
                LinkEvent::Delivered { from, to, id } => log.log(&Event { kind: Kind::Delivered, t_ms: t, from, to, id, peer_inc: 0 }),
                LinkEvent::GaveUp(env) => log.log(&Event { kind: Kind::GaveUp, t_ms: t, from: env.from, to: env.to, id: env.id, peer_inc: 0 }),
            }
        }
        let paused = cfg.pauses.iter().any(|(a, b)| at >= *a as i64 && at < *b as i64);
        if at >= 0 && at < send_ms && !order.is_empty() {
            for (i, &from) in me.iter().enumerate() {
                // A process that starts late (a restart) or was frozen sends from now on, not every
                // message it missed at once.
                if at as f64 - next[i] > 2.0 * interval_ms {
                    next[i] = at as f64;
                }
                while next[i] <= at as f64 {
                    next[i] += interval_ms;
                    if paused {
                        continue;
                    }
                    let to = order[turn[i] % order.len()];
                    turn[i] += 1;
                    let Some(p) = partners.get(&to) else { continue };
                    n[i] += 1;
                    let env = Envelope { id: ids[i].fresh(), from, to, hops: 0, created_ms: now, body: message(from, cfg.zone(cfg.host), n[i]) };
                    log.log(&Event { kind: Kind::Send, t_ms: now, from, to, id: env.id, peer_inc: p.key.0 });
                    host.send(Outgoing { addr: p.addr.clone(), env });
                }
            }
        }
        if sampled.elapsed() >= Duration::from_secs(1) {
            sampled = Instant::now();
            if let Some(kb) = rss_kb() {
                meta.max_rss_kb = Some(meta.max_rss_kb.unwrap_or(0).max(kb));
            }
        }
        log.tick();
        if at >= end {
            break;
        }
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
    }
    for f in finders {
        f.abort();
    }
    if let Some((began, _)) = cut_on {
        meta.app_cuts.push((began, now_ms()));
    }
    meta.counters = counters(&host);
    let _ = log.w.flush();
    meta.end_ms = Some(now_ms());
    write_meta(&dir, &meta)?;
    host.shutdown();
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    const H1: u16 = 1;
    const H2: u16 = 2;
    const A: PeerId = CHECK_BASE + 1_000; // host 1, peer 0
    const B: PeerId = CHECK_BASE + 2_000; // host 2, peer 0
    const INC_A: u64 = 100;
    const INC_B: u64 = 200;

    fn id(seq: u64) -> MsgId {
        MsgId { origin: A, incarnation: INC_A, seq }
    }

    fn ev(kind: Kind, t_ms: u64, seq: u64, peer_inc: u64) -> Event {
        Event { kind, t_ms, from: A, to: B, id: id(seq), peer_inc }
    }

    /// Host 1 hosts A, host 2 hosts B; each peer's row incarnation is the process's.
    fn meta(host: u16, incarnation: u64, end: Option<u64>) -> Meta {
        let peer = if host == H1 { A } else { B };
        Meta { host, incarnation, peer_incs: [(peer, incarnation)].into(), listening_ms: 1_000, found_ms: Some(1_500), start_ms: 900, end_ms: end, ..Meta::default() }
    }

    /// Host 1 sends message 1 to host 2 at 10 s and message 2 at 20 s; both run from 1 s to 60 s.
    fn world(a_events: Vec<Event>, b_events: Vec<Event>) -> Vec<Incarnation> {
        vec![Incarnation { meta: meta(H1, INC_A, Some(60_000)), events: a_events }, Incarnation { meta: meta(H2, INC_B, Some(60_000)), events: b_events }]
    }

    fn good() -> Vec<Incarnation> {
        world(
            vec![ev(Kind::Send, 10_000, 1, INC_B), ev(Kind::Delivered, 10_002, 1, 0), ev(Kind::Send, 20_000, 2, INC_B), ev(Kind::Delivered, 20_004, 2, 0)],
            vec![ev(Kind::Received, 10_001, 1, INC_B), ev(Kind::Received, 20_002, 2, INC_B)],
        )
    }

    fn p() -> VerifyParams {
        VerifyParams { give_up_ms: 6_000, margin_ms: 1_000, allow_duplicates: false }
    }

    fn rules(r: &VerifyReport) -> Vec<&str> {
        r.violation_counts.keys().map(|k| k.as_str()).collect()
    }

    #[test]
    fn a_clean_run_passes_with_its_latency() {
        let r = verify(&good(), &[], &p());
        assert!(r.pass, "{r:?}");
        assert_eq!((r.sends, r.delivered, r.required, r.required_delivered, r.received), (2, 2, 2, 2, 2));
        assert_eq!(r.latency_ms[0], 3.0, "p50 of 2 ms and 4 ms, interpolated");
        assert_eq!(r.find_ms, vec![(H1, INC_A, Some(500)), (H2, INC_B, Some(500))]);
    }

    #[test]
    fn a_copy_received_twice_by_one_incarnation_breaks_rule_1() {
        let mut w = good();
        w[1].events.push(ev(Kind::Received, 10_050, 1, INC_B));
        let r = verify(&w, &[], &p());
        assert_eq!(rules(&r), ["at most once"]);
        assert_eq!(r.duplicates, 1);
        let r = verify(&w, &[], &VerifyParams { allow_duplicates: true, ..p() });
        assert!(r.pass, "the frozen-receiver run counts duplicates without failing: {r:?}");
        assert_eq!(r.duplicates, 1);
    }

    #[test]
    fn a_receiver_that_restarted_may_receive_a_resend_again() {
        let mut w = good();
        w[1].meta.end_ms = None;
        let mut again = Incarnation { meta: Meta { start_ms: 30_000, listening_ms: 30_100, ..meta(H2, INC_B + 1, Some(60_000)) }, events: vec![] };
        again.events.push(Event { peer_inc: INC_B + 1, ..ev(Kind::Received, 30_200, 1, 0) });
        w.push(again);
        let r = verify(&w, &[], &p());
        assert!(!rules(&r).contains(&"at most once"), "{r:?}");
        assert_eq!(r.resumes, vec![Resume { host: H2, incarnation: INC_B + 1, first_received_ms: Some(100), first_delivered_ms: None }]);
    }

    #[test]
    fn a_send_of_a_clean_process_ends_exactly_once() {
        let mut w = good();
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        assert!(rules(&verify(&w, &[], &p())).contains(&"one ending"), "never ended");
        let mut w = good();
        w[0].events.push(ev(Kind::GaveUp, 26_000, 1, 0));
        assert!(rules(&verify(&w, &[], &p())).contains(&"one ending"), "ended twice");
    }

    #[test]
    fn a_killed_process_may_leave_sends_without_an_ending() {
        let mut w = good();
        w[0].meta.end_ms = None;
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        // Rule 3 applies to no send of a killed process, so this run checks nothing to pass on: only
        // that no rule is broken.
        let r = verify(&w, &[], &p());
        assert!(r.violation_counts.is_empty(), "{r:?}");
        assert_eq!(r.no_ending, 1);
        w[0].events.push(ev(Kind::Delivered, 20_004, 2, 0));
        w[0].events.push(ev(Kind::GaveUp, 26_000, 2, 0));
        assert!(rules(&verify(&w, &[], &p())).contains(&"one ending"), "but never two endings");
    }

    #[test]
    fn a_give_up_while_both_ends_were_reachable_breaks_rule_3() {
        let mut w = good();
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        w[0].events.push(ev(Kind::GaveUp, 26_000, 2, 0));
        let r = verify(&w, &[], &p());
        assert_eq!(rules(&r), ["delivered while reachable"]);
        assert_eq!((r.required, r.required_delivered), (2, 1));
    }

    #[test]
    fn a_cut_of_either_host_excuses_a_give_up_near_it_and_loss_does_not() {
        let mut w = good();
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        w[0].events.push(ev(Kind::GaveUp, 26_000, 2, 0));
        for (host, kind, s, e) in [(H2, "cut", 21_000, 22_000), (H1, "kill", 25_500, 30_000), (0, "stop", 19_500, 19_800), (H2, "app_cut", 26_500, 27_000)] {
            let f = Fault { host, kind: kind.into(), start_ms: s, end_ms: e };
            assert!(verify(&w, &[f.clone()], &p()).pass, "{f:?} excuses a send at 20 s (window 19-27 s)");
        }
        for (host, kind, s, e) in [(H2, "loss", 19_000, 30_000), (H2, "delay", 19_000, 30_000), (0, "server_silence", 19_000, 30_000), (H2, "cut", 27_500, 29_000), (3, "cut", 19_000, 30_000)] {
            let f = Fault { host, kind: kind.into(), start_ms: s, end_ms: e };
            assert!(!verify(&w, &[f.clone()], &p()).pass, "{f:?} does not excuse it");
        }
        // The process's own cut, from its meta, counts as a cut of its host; so does a stall it recorded.
        w[1].meta.app_cuts = vec![(20_500, 21_500)];
        assert!(verify(&w, &[], &p()).pass);
        w[1].meta.app_cuts.clear();
        w[0].meta.stalls = vec![(21_000, 27_000)];
        let r = verify(&w, &[], &p());
        assert!(r.pass, "a stall of the sender excuses it: {r:?}");
        assert_eq!((r.stalls, r.stalled_ms), (1, 6_000));
    }

    #[test]
    fn a_send_to_an_incarnation_that_was_not_running_is_not_required() {
        let mut w = good();
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        w[0].events.push(ev(Kind::GaveUp, 26_000, 2, 0));
        // Aimed at an older incarnation of host 2 (a stale address).
        w[0].events.iter_mut().filter(|e| e.kind == Kind::Send && e.id.seq == 2).for_each(|e| e.peer_inc = INC_B - 1);
        let r = verify(&w, &[], &p());
        assert!(r.pass, "{r:?}");
        assert_eq!(r.required, 1);
        // Or the receiver ended before the give-up time was over.
        let mut w = good();
        w[0].events.retain(|e| !(e.kind == Kind::Delivered && e.id.seq == 2));
        w[0].events.push(ev(Kind::GaveUp, 26_000, 2, 0));
        w[1].meta.end_ms = Some(23_000);
        assert!(verify(&w, &[], &p()).pass);
    }

    #[test]
    fn an_acknowledged_send_missing_from_a_clean_receivers_log_breaks_rule_4() {
        let mut w = good();
        w[1].events.retain(|e| e.id.seq != 2);
        assert_eq!(rules(&verify(&w, &[], &p())), ["delivered means received"]);
        w[1].meta.end_ms = None;
        let r = verify(&w, &[], &p());
        assert!(r.violation_counts.is_empty(), "a killed receiver's log may end early: {r:?}");
    }

    #[test]
    fn a_clean_process_that_never_found_its_partners_fails() {
        let mut w = good();
        w[0].meta.found_ms = None;
        assert_eq!(rules(&verify(&w, &[], &p())), ["partners found"]);
    }

    #[test]
    fn a_run_where_nothing_was_delivered_does_not_pass() {
        assert!(!verify(&world(vec![], vec![]), &[], &p()).pass);
    }

    #[test]
    fn a_run_where_every_send_was_excused_does_not_pass() {
        let f = Fault { host: H2, kind: "stall".into(), start_ms: 5_000, end_ms: 30_000 };
        let r = verify(&good(), &[f], &p());
        assert_eq!((r.required, r.delivered, r.violation_counts.len()), (0, 2, 0));
        assert!(!r.pass, "it checked nothing");
    }

    #[test]
    fn latency_is_split_by_whether_the_send_met_a_fault() {
        let f = Fault { host: 0, kind: "server_silence".into(), start_ms: 19_000, end_ms: 21_000 };
        let r = verify(&good(), &[f], &p());
        assert_eq!((r.delivered_in_faults, r.latency_in_faults_ms[0], r.latency_outside_ms[0]), (1, 4.0, 2.0));
    }

    #[test]
    fn receipts_out_of_order_are_counted() {
        let mut w = good();
        w[1].events = vec![ev(Kind::Received, 20_002, 2, INC_B), ev(Kind::Received, 20_003, 1, INC_B)];
        assert_eq!(verify(&w, &[], &p()).reordered, 1);
    }

    #[test]
    fn events_and_faults_read_back() {
        let e = Event { kind: Kind::GaveUp, t_ms: 5, from: A, to: B, id: id(9), peer_inc: 0 };
        assert_eq!(Event::parse(&e.to_csv()), Some(e));
        assert_eq!(Event::parse(EVENTS_HEADER), None);
        assert_eq!(Event::parse("received,12,7101000,7102000,7101000,100"), None, "a line a kill cut short");
        assert_eq!(Fault::parse("3,cut,100,200"), Some(Fault { host: 3, kind: "cut".into(), start_ms: 100, end_ms: 200 }));
        assert_eq!(Fault::parse("host,kind,start_ms,end_ms"), None);
    }

    #[test]
    fn ids_and_hosts() {
        assert_eq!(peer_id(3, 7), 7_103_007);
        assert_eq!(host_of(7_103_007), Some(3));
        assert_eq!(host_of(7), None);
        assert!(CheckConfig::default().check().is_ok());
        for bad in [CheckConfig { hosts: 1, ..CheckConfig::default() }, CheckConfig { host: 4, ..CheckConfig::default() }, CheckConfig { peers: 1_000, ..CheckConfig::default() }, CheckConfig { rate: 0.0, ..CheckConfig::default() }, CheckConfig { zone_base: 253, ..CheckConfig::default() }] {
            assert!(bad.check().is_err(), "{bad:?}");
        }
    }
}
