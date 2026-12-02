//! Measurements of the directory (design log D83): query time, convergence, recovery after a
//! silence, heartbeat cost, and the time to claim a resource directly. The three nodes must be
//! running; the clients are simulated in this process behind one listener (D79).
//!
//! Each run is one sample: means and 95% confidence intervals are taken across runs, never across
//! the requests inside one run (they are correlated).

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use rescuemesh::client::{admin, status, Client, ClientConfig};
use rescuemesh::directory::claim::{RoundConfig, RoundState};
use rescuemesh::directory::msg::{Caps, ClientId, DirMsg, Query, ResourceItem, ResourceRef, Role, Row, Update};
use rescuemesh::directory::net::{ClientHost, DirectClaim, HostConfig};
use rescuemesh::directory::owner::Owner;
use rescuemesh::net::{encode, read_frame, write_frame};
use rescuemesh::planner::ZONES;
use rescuemesh::stats::{ci95, summarize};
use rescuemesh::types::*;
use rescuemesh::util::{now_ms, Args, Clock, SplitMix64};

const USAGE: &str = "\
rm-dirbench [--nodes a:p,b:p,c:p] <command> [options]

  query    --clients 100,1000,5000 --queries 200     discovery query time, by table size
  converge --clients 1000 --updates 40 --loss 0,20   update until all three copies hold it; LOSS is the
                                                     percent of the client's messages dropped per server
  recover  --clients 1000 --node 2 --silence-ms 20000   a silenced copy until it matches its peers
  overhead --clients 0,100,1000,5000 --seconds 20 [--pids p1,p2,p3]   heartbeat messages, bytes, CPU
  claim    --clients 1000 --claims 200               a user client claims a free resource directly
  push     --subscribers 10,100,1000 --changes 100 [--clients 1000] [--interval-ms 50] [--per-conn 50]
           [--pids p1,p2,p3]                         a row changes; how long until each subscriber of
                                                     its zone has it, and what each change costs a server
                                                     (design log D140, D144)
  expiry   --clients 1000 --seconds 60 [--hosts H] [--during CMD --after CMD]
                                                     clients that never stop: every expiry counted is a
                                                     false one. CMD (sh -c) starts and ends a fault for
                                                     the window, e.g. sim6.sh link u1 loss 10 / heal.
                                                     --hosts H: the clients on H hosts, each with its own
                                                     connections (default 1: all share one per server)

common: --runs R (default 5)  --heartbeat-ms MS (default 2000, as the nodes)  --out DIR (raw CSV)
        --seed S
";

struct Bench {
    nodes: Vec<String>,
    runs: usize,
    heartbeat_ms: u64,
    out: std::path::PathBuf,
    seed: u64,
}

impl Bench {
    fn raw(&self, name: &str, header: &str, line: &str) {
        let _ = std::fs::create_dir_all(&self.out);
        let path = self.out.join(name);
        let new = !path.exists();
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
        if new {
            writeln!(f, "{header}").unwrap();
        }
        writeln!(f, "{line}").unwrap();
    }

    fn servers(&self) -> Client {
        Client::connect(&self.nodes, ClientConfig { timeout_ms: 500, max_timeout_ms: 2_000, deadline_ms: 10_000 })
    }

    async fn statuses(&self) -> Vec<Option<NodeStatus>> {
        let mut v = Vec::new();
        for n in &self.nodes {
            v.push(status(n).await);
        }
        v
    }

    /// Wait until every node that is not silent has a settled copy matching `cond`, for up to 60 s.
    async fn wait_copies(&self, what: &str, cond: impl Fn(&NodeStatus) -> bool) {
        let started = Instant::now();
        let mut st = Vec::new();
        while started.elapsed() < Duration::from_secs(60) {
            st = self.statuses().await;
            let up: Vec<&NodeStatus> = st.iter().flatten().filter(|s| !s.silent).collect();
            if up.len() == self.nodes.len() && up.iter().all(|s| s.dir_settled && cond(s)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let seen: Vec<String> = st.iter().map(|s| s.as_ref().map_or("no status".into(), |s| format!("{} rows, settled {}", s.dir_rows, s.dir_settled))).collect();
        eprintln!("gave up waiting for {what}: {seen:?} (no status: unreachable, or built from other sources than this tool)");
        std::process::exit(1);
    }

    /// `n` clients in this process: nine in ten own one resource (every kind, any zone), one in ten
    /// is a user. They come online over one heartbeat period, so their heartbeats are spread out.
    async fn host(&self, n: usize, salt: u64) -> ClientHost {
        let cfg = HostConfig { heartbeat_ms: self.heartbeat_ms, ..HostConfig::default() };
        let host = ClientHost::start("127.0.0.1:0", None, self.servers(), cfg).await.expect("listener");
        let base = (SplitMix64::new(self.seed ^ salt ^ now_ms()).next_u64() & 0xFFFF_FFFF) << 32;
        let mut rng = SplitMix64::new(self.seed ^ salt);
        let rows: Vec<Row> = (0..n as u64).map(|i| population_row(base | i, i, &mut rng)).collect();
        for chunk in rows.chunks(n.div_ceil(20).max(1)) {
            for r in chunk {
                host.add(r.clone());
            }
            tokio::time::sleep(Duration::from_millis(self.heartbeat_ms / 20)).await;
        }
        self.wait_copies("every copy to hold the clients", |s| s.dir_rows >= n as u64).await;
        host
    }

    /// `n` clients spread over `count` hosts, each with its own listener and its own connection to
    /// every server, so that a stalled connection takes only its own clients (design log D145; with one
    /// host, as in campaign 1, a stall took a third of all clients). Rows are added in 20 rounds over
    /// one heartbeat period, as `host` does.
    async fn hosts(&self, n: usize, count: usize, salt: u64) -> Vec<ClientHost> {
        let cfg = HostConfig { heartbeat_ms: self.heartbeat_ms, ..HostConfig::default() };
        let mut hosts = Vec::new();
        for _ in 0..count {
            hosts.push(ClientHost::start("127.0.0.1:0", None, self.servers(), cfg.clone()).await.expect("listener"));
        }
        let base = (SplitMix64::new(self.seed ^ salt ^ now_ms()).next_u64() & 0xFFFF_FFFF) << 32;
        let mut rng = SplitMix64::new(self.seed ^ salt);
        let rows: Vec<Row> = (0..n as u64).map(|i| population_row(base | i, i, &mut rng)).collect();
        let size = n.div_ceil(20).max(1);
        for (round, chunk) in rows.chunks(size).enumerate() {
            for (j, r) in chunk.iter().enumerate() {
                hosts[(round * size + j) % count].add(r.clone());
            }
            tokio::time::sleep(Duration::from_millis(self.heartbeat_ms / 20)).await;
        }
        self.wait_copies("every copy to hold the clients", |s| s.dir_rows >= n as u64).await;
        hosts
    }

    /// The clients leave, and the copies are empty again.
    async fn drop_host(&self, host: ClientHost) {
        host.shutdown();
        self.wait_copies("the clients to leave", |s| s.dir_rows == 0).await;
    }
}

fn population_row(id: ClientId, i: u64, rng: &mut SplitMix64) -> Row {
    let zone = rng.below(ZONES as u64) as ZoneId;
    if i % 10 == 9 {
        return Row { id, incarnation: 1, version: 1, role: Role::User, zone, caps: Caps::bit(12), addr: String::new(), resources: Vec::new(), subscribed: vec![] };
    }
    // Counted among resource clients only, so every kind comes round equally often.
    let kind = ResourceKind::ALL[((i - (i + 1) / 10) % 10) as usize];
    let item = ResourceItem { item: 0, kind, quantity: 1 + rng.below(4) as u32, available: true };
    Row { id, incarnation: 1, version: 1, role: Role::Resource, zone, caps: Caps::kind(kind), addr: String::new(), resources: vec![item], subscribed: vec![] }
}

/// Mean and 95% interval across runs, as "12.3 ± 0.4".
fn pm(values: &[f64]) -> String {
    let (m, h) = ci95(values);
    if m.abs() >= 100.0 {
        format!("{m:.0} ± {h:.0}")
    } else if m.abs() >= 10.0 {
        format!("{m:.1} ± {h:.1}")
    } else {
        format!("{m:.2} ± {h:.2}")
    }
}

/// A connection to one node's copy, kept open: many queries, one answer each.
struct CopyConn {
    stream: TcpStream,
    qid: u64,
}

impl CopyConn {
    async fn open(addr: &str) -> io::Result<CopyConn> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        Ok(CopyConn { stream, qid: 0 })
    }

    async fn ask(&mut self, query: Query) -> io::Result<Vec<Row>> {
        self.qid += 1;
        let qid = self.qid;
        write_frame(&mut self.stream, &encode(&Frame::Client(ClientMsg::Dir(DirMsg::Query { qid, query })))).await?;
        self.stream.flush().await?;
        let read = async {
            loop {
                let bytes = read_frame(&mut self.stream).await?;
                if let Ok(Frame::Reply(NodeReply::Dir(DirMsg::QueryResult { qid: q, rows, .. }))) = bincode::deserialize::<Frame>(&bytes) {
                    if q == qid {
                        return Ok(rows);
                    }
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), read).await.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
    }
}

// ---------------------------------------------------------------------------
// query: how long a discovery query takes, by table size
// ---------------------------------------------------------------------------

async fn query(b: &Bench, args: &Args) {
    let sizes: Vec<usize> = args.list("clients").iter().map(|x| x.parse().expect("clients")).collect();
    let sizes = if sizes.is_empty() { vec![100, 1_000, 5_000] } else { sizes };
    let per: usize = args.num("queries", 200);
    println!("| clients | query | rows | p50 ms | p95 ms | p99 ms | mean ms |");
    println!("|---|---|---|---|---|---|---|");
    for n in sizes {
        let host = b.host(n, 1).await;
        let client = b.servers();
        let mut rng = SplitMix64::new(b.seed ^ n as u64);
        // name -> per run: (rows, p50, p95, p99, mean)
        let mut res: BTreeMap<&str, Vec<[f64; 5]>> = BTreeMap::new();
        for run in 1..=b.runs {
            for name in ["online", "zone", "kind", "kind+zone"] {
                let (mut lat, mut rows) = (Vec::new(), 0usize);
                for _ in 0..per {
                    let (zone, kind) = (rng.below(ZONES as u64) as ZoneId, ResourceKind::ALL[rng.below(10) as usize]);
                    let q = match name {
                        "online" => Query::Online,
                        "zone" => Query::InZone(zone),
                        "kind" => Query::WithCaps { caps: Caps::kind(kind), zone: None },
                        _ => Query::WithCaps { caps: Caps::kind(kind), zone: Some(zone) },
                    };
                    let a = client.dir_query(q).await.expect("a copy answers");
                    lat.push(a.latency_us as f64 / 1e3);
                    rows += a.rows.len();
                }
                let s = summarize(&lat);
                let avg_rows = rows as f64 / per as f64;
                b.raw(
                    "query.csv",
                    "clients,run,query,queries,rows,mean_ms,p50_ms,p95_ms,p99_ms,max_ms",
                    &format!("{n},{run},{name},{per},{avg_rows:.1},{:.3},{:.3},{:.3},{:.3},{:.3}", s.mean, s.p50, s.p95, s.p99, s.max),
                );
                res.entry(name).or_default().push([avg_rows, s.p50, s.p95, s.p99, s.mean]);
            }
        }
        for (name, v) in &res {
            let col = |i: usize| v.iter().map(|x| x[i]).collect::<Vec<f64>>();
            println!("| {n} | {name} | {:.0} | {} | {} | {} | {} |", ci95(&col(0)).0, pm(&col(1)), pm(&col(2)), pm(&col(3)), pm(&col(4)));
        }
        b.drop_host(host).await;
    }
}

// ---------------------------------------------------------------------------
// converge: from a client's update until all three copies hold it
// ---------------------------------------------------------------------------

/// The client whose updates are timed. It sends to each node on its own link, and drops each
/// message to each node with probability `loss_permille` / 1000: loss on the client's side, which
/// is where directory updates travel (`rm-ctl chaos` acts on the links between nodes only).
struct Probe {
    owner: Owner,
    links: Vec<Client>,
    rng: SplitMix64,
    loss_permille: u64,
    clock: Clock,
    sent: u64,
    dropped: u64,
}

impl Probe {
    fn send(&mut self, u: &Update) {
        let Probe { links, rng, loss_permille, sent, dropped, .. } = self;
        for l in links.iter() {
            *sent += 1;
            if rng.below(1_000) < *loss_permille {
                *dropped += 1;
                continue;
            }
            l.dir_send(u);
        }
    }

    fn poll(&mut self) {
        let now = self.clock.ms();
        if let Some(u) = self.owner.poll(now) {
            self.send(&u);
        }
    }
}

async fn converge(b: &Bench, args: &Args) {
    let n: usize = args.num("clients", 1_000);
    let updates: usize = args.num("updates", 40);
    let losses: Vec<u64> = args.list("loss").iter().map(|x| x.parse().expect("loss")).collect();
    let losses = if losses.is_empty() { vec![0, 20] } else { losses };
    let host = b.host(n, 2).await;
    println!("| loss | updates | all three within 50 ms | mean ms | p50 ms | p95 ms | p99 ms | max ms |");
    println!("|---|---|---|---|---|---|---|---|");
    for loss in losses {
        let mut runs: Vec<[f64; 6]> = Vec::new();
        for run in 1..=b.runs {
            let id: ClientId = (0xC0u64 << 56) | ((run as u64) << 40) | (loss << 32) | (now_ms() & 0xFFFF_FFFF);
            let row = Row { id, incarnation: 1, version: 1, role: Role::User, zone: 0, caps: Caps::NONE, addr: "probe".into(), resources: Vec::new(), subscribed: vec![] };
            let links = b.nodes.iter().map(|a| Client::connect(std::slice::from_ref(a), ClientConfig::default())).collect();
            let probe = Probe {
                owner: Owner::new(row, now_ms(), b.heartbeat_ms),
                links,
                rng: SplitMix64::new(b.seed ^ run as u64 ^ loss << 8),
                loss_permille: loss * 10,
                clock: Clock::new(),
                sent: 0,
                dropped: 0,
            };
            let probe = Arc::new(Mutex::new(probe));
            let beat = {
                let p = probe.clone();
                tokio::spawn(async move {
                    loop {
                        p.lock().unwrap().poll();
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
            };
            let mut conns = Vec::new();
            for a in &b.nodes {
                conns.push(CopyConn::open(a).await.expect("connect"));
            }
            // Wait until every copy has the probe, so each timed update starts from a known state.
            for c in conns.iter_mut() {
                while !c.ask(Query::InZone(0)).await.expect("ask").iter().any(|r| r.id == id) {}
            }
            let mut zone: ZoneId = 0;
            let mut rng = SplitMix64::new(b.seed ^ 0xC0 ^ run as u64);
            let mut times = Vec::new();
            for _ in 0..updates {
                tokio::time::sleep(Duration::from_millis(20 + rng.below(80))).await;
                zone = (zone + 1 + rng.below(ZONES as u64 - 1) as ZoneId) % ZONES;
                let (key, started) = {
                    let mut p = probe.lock().unwrap();
                    p.owner.move_to(zone);
                    let key = p.owner.row().key();
                    p.poll();
                    (key, Instant::now())
                };
                let mut seen = Vec::new();
                for c in conns.iter_mut() {
                    seen.push(async move {
                        loop {
                            if c.ask(Query::InZone(zone)).await.expect("ask").iter().any(|r| r.id == id && r.key() >= key) {
                                return started.elapsed();
                            }
                        }
                    });
                }
                let (a, bb, cc) = tokio::join!(seen.remove(0), seen.remove(0), seen.remove(0));
                let all = a.max(bb).max(cc).as_secs_f64() * 1e3;
                b.raw(
                    "converge.csv",
                    "clients,loss_pct,run,update,all_three_ms,first_ms",
                    &format!("{n},{loss},{run},{},{all:.3},{:.3}", times.len(), a.min(bb).min(cc).as_secs_f64() * 1e3),
                );
                times.push(all);
            }
            beat.abort();
            let (sent, dropped) = {
                let p = probe.lock().unwrap();
                (p.sent, p.dropped)
            };
            let s = summarize(&times);
            let fast = times.iter().filter(|t| **t <= 50.0).count() as f64 / times.len() as f64 * 100.0;
            eprintln!("converge loss {loss}% run {run}: {} updates, {dropped} of {sent} messages dropped, p50 {:.1} ms, max {:.0} ms", times.len(), s.p50, s.max);
            runs.push([fast, s.mean, s.p50, s.p95, s.p99, s.max]);
        }
        let col = |i: usize| runs.iter().map(|x| x[i]).collect::<Vec<f64>>();
        println!("| {loss}% | {} x {} | {}% | {} | {} | {} | {} | {} |", b.runs, updates, pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)), pm(&col(4)), pm(&col(5)));
    }
    b.drop_host(host).await;
}

// ---------------------------------------------------------------------------
// recover: a silenced copy, until it matches its peers again
// ---------------------------------------------------------------------------

async fn recover(b: &Bench, args: &Args) {
    let n: usize = args.num("clients", 1_000);
    let node: usize = args.num("node", 2);
    let silence_ms: u64 = args.num("silence-ms", 20_000);
    let (victim, others): (String, Vec<String>) = (b.nodes[node - 1].clone(), b.nodes.iter().enumerate().filter(|(i, _)| *i + 1 != node).map(|(_, a)| a.clone()).collect());
    let host = b.host(n, 3).await;
    println!("| clients | silence | rows left at its end | hash matches after | settled after | log caught up after |");
    println!("|---|---|---|---|---|---|");
    let mut res: Vec<[f64; 4]> = Vec::new();
    for run in 1..=b.runs {
        b.wait_copies("the copies to agree", |s| s.dir_rows == n as u64).await;
        let asked = Instant::now();
        if !matches!(admin(&victim, AdminReq::Silence { duration_ms: silence_ms }).await, Ok(AdminResp::Ok)) {
            eprintln!("node {node} refused the silence");
            std::process::exit(1);
        }
        // Rows still in the copy just before the silence ends (expired ones are gone).
        tokio::time::sleep(Duration::from_millis(silence_ms.saturating_sub(200))).await;
        let left = status(&victim).await.map_or(0, |s| s.dir_rows) as f64;
        let end = asked + Duration::from_millis(silence_ms);
        let restores_before = status(&victim).await.map_or(0, |s| s.dir.restores);
        let (mut hash_ms, mut settled_ms, mut ready_ms) = (None, None, None);
        while hash_ms.is_none() || settled_ms.is_none() || ready_ms.is_none() {
            if asked.elapsed() > Duration::from_millis(silence_ms + 30_000) {
                eprintln!("node {node} did not recover within 30 s");
                std::process::exit(1);
            }
            let v = status(&victim).await;
            let mut peers = Vec::new();
            for a in &others {
                peers.extend(status(a).await);
            }
            let since = Instant::now().saturating_duration_since(end).as_secs_f64() * 1e3;
            if let Some(v) = v.filter(|v| !v.silent) {
                if hash_ms.is_none() && peers.iter().all(|p| p.dir_hash == v.dir_hash) {
                    hash_ms = Some(since);
                }
                if settled_ms.is_none() && v.dir_settled && v.dir.restores > restores_before {
                    settled_ms = Some(since);
                }
                if ready_ms.is_none() && v.ready {
                    ready_ms = Some(since);
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (h, s, r) = (hash_ms.unwrap(), settled_ms.unwrap(), ready_ms.unwrap());
        b.raw("recover.csv", "clients,silence_ms,run,rows_left,hash_ms,settled_ms,ready_ms", &format!("{n},{silence_ms},{run},{left},{h:.1},{s:.1},{r:.1}"));
        eprintln!("recover run {run}: {left} rows left, hash after {h:.0} ms, settled after {s:.0} ms, log after {r:.0} ms");
        res.push([left, h, s, r]);
        // Let it become eligible again before the next run.
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let col = |i: usize| res.iter().map(|x| x[i]).collect::<Vec<f64>>();
    println!("| {n} | {} s | {} | {} ms | {} ms | {} ms |", silence_ms / 1_000, pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)));
    b.drop_host(host).await;
}

// ---------------------------------------------------------------------------
// overhead: what heartbeats cost the servers
// ---------------------------------------------------------------------------

/// CPU seconds a process has used, from `ps`.
fn ps_cpu_seconds(pid: &str) -> Option<f64> {
    let out = std::process::Command::new("ps").args(["-o", "time=", "-p", pid]).output().ok()?;
    parse_cpu_time(String::from_utf8_lossy(&out.stdout).trim())
}

/// `ps -o time=` output: `m:ss.cc` on macOS, `[[dd-]hh:]mm:ss` on Linux.
fn parse_cpu_time(text: &str) -> Option<f64> {
    let (days, rest) = match text.split_once('-') {
        Some((d, r)) => (d.parse::<f64>().ok()?, r),
        None => (0.0, text),
    };
    let secs = rest.split(':').try_fold(0.0, |acc, part| part.parse::<f64>().ok().map(|x| acc * 60.0 + x))?;
    Some(days * 86_400.0 + secs)
}

/// CPU seconds of each node: from its own counter where it can read one, else from `ps`.
fn cpu_of(st: &[Option<NodeStatus>], pids: &[String]) -> Vec<f64> {
    st.iter()
        .enumerate()
        .map(|(i, s)| match s.as_ref().map(|s| s.cpu_centis) {
            Some(c) if c > 0 => c as f64 / 100.0,
            _ => pids.get(i).and_then(|p| ps_cpu_seconds(p)).unwrap_or(0.0),
        })
        .collect()
}

async fn overhead(b: &Bench, args: &Args) {
    let sizes: Vec<usize> = args.list("clients").iter().map(|x| x.parse().expect("clients")).collect();
    let sizes = if sizes.is_empty() { vec![0, 100, 1_000, 5_000] } else { sizes };
    let seconds: f64 = args.num("seconds", 20.0);
    let pids = args.list("pids");
    println!("| clients | messages/s per server | bytes/s per server | bytes per message | messages/s per client (all servers) | CPU per server (% of a core) |");
    println!("|---|---|---|---|---|---|");
    for n in sizes {
        let host = if n > 0 { Some(b.host(n, 4).await) } else { None };
        // One heartbeat period with the full table before measuring.
        tokio::time::sleep(Duration::from_millis(b.heartbeat_ms)).await;
        let mut res: Vec<[f64; 5]> = Vec::new();
        for run in 1..=b.runs {
            let (s0, t0) = (b.statuses().await, Instant::now());
            let c0 = cpu_of(&s0, &pids);
            tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
            let (s1, dt) = (b.statuses().await, t0.elapsed().as_secs_f64());
            let c1 = cpu_of(&s1, &pids);
            let per: Vec<(f64, f64, f64)> = s0
                .iter()
                .zip(&s1)
                .zip(c0.iter().zip(&c1))
                .filter_map(|((a, z), (ca, cz))| {
                    let (a, z) = (a.as_ref()?, z.as_ref()?);
                    let (m, by) = (z.sent.dir_in.0.saturating_sub(a.sent.dir_in.0), z.sent.dir_in.1.saturating_sub(a.sent.dir_in.1));
                    Some((m as f64 / dt, by as f64 / dt, (cz - ca) / dt * 100.0))
                })
                .collect();
            let k = per.len().max(1) as f64;
            let msgs = per.iter().map(|x| x.0).sum::<f64>() / k;
            let bytes = per.iter().map(|x| x.1).sum::<f64>() / k;
            let cpu = per.iter().map(|x| x.2).sum::<f64>() / k;
            let per_client = if n > 0 { msgs * k / n as f64 } else { 0.0 };
            let bpm = if msgs > 0.0 { bytes / msgs } else { 0.0 };
            b.raw(
                "overhead.csv",
                "clients,run,seconds,msgs_per_s_per_server,bytes_per_s_per_server,bytes_per_msg,msgs_per_s_per_client,cpu_pct_per_server",
                &format!("{n},{run},{dt:.2},{msgs:.2},{bytes:.1},{bpm:.1},{per_client:.4},{cpu:.3}"),
            );
            res.push([msgs, bytes, bpm, per_client, cpu]);
        }
        let col = |i: usize| res.iter().map(|x| x[i]).collect::<Vec<f64>>();
        println!("| {n} | {} | {} | {} | {} | {} |", pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)), pm(&col(4)));
        if let Some(h) = host {
            b.drop_host(h).await;
        }
    }
}

// ---------------------------------------------------------------------------
// claim: a user client claims a free resource straight from its owner
// ---------------------------------------------------------------------------

async fn claim(b: &Bench, args: &Args) {
    let n: usize = args.num("clients", 1_000);
    let per: usize = args.num("claims", 200);
    let host = b.host(n, 5).await;
    let client = b.servers();
    let me: ClientId = (0xC1u64 << 56) | (now_ms() & 0xFFFF_FFFF);
    let mut rng = SplitMix64::new(b.seed ^ 0xC1);
    println!("| clients | claims | granted | p50 ms | p95 ms | p99 ms | mean ms |");
    println!("|---|---|---|---|---|---|---|");
    let mut res: Vec<[f64; 5]> = Vec::new();
    let mut seq = 0;
    for run in 1..=b.runs {
        let (mut lat, mut granted) = (Vec::new(), 0usize);
        for _ in 0..per {
            // Find a free resource through the directory, as a user would, then claim it.
            let kind = ResourceKind::ALL[rng.below(10) as usize];
            let found = client.dir_query(Query::WithCaps { caps: Caps::kind(kind), zone: None }).await.expect("a copy answers");
            let free: Vec<&Row> = found.rows.iter().filter(|r| r.resources.iter().any(|it| it.available)).collect();
            let Some(row) = free.get(rng.below(free.len().max(1) as u64) as usize) else { continue };
            let item = row.resources.iter().find(|it| it.available).unwrap();
            seq += 1;
            let started = Instant::now();
            let mut c = DirectClaim::run(me, RequestId { client: me, seq }, 1, &[(ResourceRef { owner: row.id, item: item.item }, row.addr.clone())], RoundConfig::default()).await;
            lat.push(started.elapsed().as_secs_f64() * 1e3);
            if c.round.state() == RoundState::Held {
                granted += 1;
            }
            c.release().await;
        }
        let s = summarize(&lat);
        b.raw(
            "claim.csv",
            "clients,run,claims,granted,mean_ms,p50_ms,p95_ms,p99_ms,max_ms",
            &format!("{n},{run},{},{granted},{:.3},{:.3},{:.3},{:.3},{:.3}", lat.len(), s.mean, s.p50, s.p95, s.p99, s.max),
        );
        res.push([granted as f64 / lat.len().max(1) as f64 * 100.0, s.p50, s.p95, s.p99, s.mean]);
    }
    let col = |i: usize| res.iter().map(|x| x[i]).collect::<Vec<f64>>();
    println!("| {n} | {} x {per} | {}% | {} | {} | {} | {} |", b.runs, pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)), pm(&col(4)));
    b.drop_host(host).await;
}

// ---------------------------------------------------------------------------
// push: a change, until every subscriber of its zone has it (design log D140, D144)
// ---------------------------------------------------------------------------

/// The zone every subscriber watches. A few background clients are in it too; they never change, so
/// they only make the first list a little longer.
const PUSH_ZONE: ZoneId = 7;

async fn push(b: &Bench, args: &Args) {
    let sizes: Vec<usize> = args.list("subscribers").iter().map(|x| x.parse().expect("subscribers")).collect();
    let sizes = if sizes.is_empty() { vec![10, 100, 1_000] } else { sizes };
    let changes: usize = args.num("changes", 100);
    let interval = Duration::from_millis(args.num("interval-ms", 50));
    let per_conn: usize = args.num::<usize>("per-conn", 50).max(1);
    let pids = args.list("pids");
    // A background table, as a running system would have, plus the one client that changes.
    let background = b.host(args.num("clients", 1_000), 7).await;
    let mover_host = ClientHost::start("127.0.0.1:0", None, b.servers(), HostConfig { heartbeat_ms: b.heartbeat_ms, ..HostConfig::default() }).await.expect("listener");
    let mover: ClientId = (0x9Fu64 << 56) | (now_ms() & 0xFFFF_FFFF);
    mover_host.add(Row { id: mover, incarnation: 1, version: 1, role: Role::User, zone: PUSH_ZONE, caps: Caps::bit(20), addr: "127.0.0.1:1".into(), resources: vec![], subscribed: vec![] });
    println!("| subscribers | changes | p50 ms | p95 ms | p99 ms | last subscriber p50 ms | pushes per change per server | server CPU ms per change |");
    println!("|---|---|---|---|---|---|---|---|");
    for s in sizes {
        // Subscriptions share client connections, `per_conn` to a client (each client has one
        // connection to each server), so that thousands fit in one process.
        let conns: Vec<Client> = (0..s.div_ceil(per_conn)).map(|_| b.servers()).collect();
        let seen: Arc<Mutex<Vec<(u64, Instant)>>> = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        let mut subs = Vec::new();
        for i in 0..s {
            subs.push(conns[i / per_conn].dir_subscribe(rescuemesh::directory::Filter { zone: Some(PUSH_ZONE), ..Default::default() }));
        }
        // Every subscription listed by every server, and holding the mover's row.
        let ready = Instant::now();
        while subs.iter().any(|x| x.stats().lists < 3 || !x.rows().iter().any(|r| r.id == mover)) {
            if ready.elapsed() > Duration::from_secs(60) {
                eprintln!("not every subscription was listed within 60 s");
                std::process::exit(1);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for mut sub in subs {
            let seen = seen.clone();
            tasks.push(tokio::spawn(async move {
                while let Some(ev) = sub.recv().await {
                    if let rescuemesh::directory::watch::SubEvent::Up(r) = ev {
                        if r.id == mover {
                            seen.lock().unwrap().push((r.version, Instant::now()));
                        }
                    }
                }
            }));
        }
        let mut res: Vec<[f64; 6]> = Vec::new();
        for run in 1..=b.runs {
            seen.lock().unwrap().clear();
            let (st0, c0) = { let st = b.statuses().await; let c = cpu_of(&st, &pids); (st, c) };
            let mut sent: BTreeMap<u64, Instant> = BTreeMap::new();
            for _ in 0..changes {
                let at = Instant::now();
                mover_host.change(mover, |r| r.caps = Caps(r.caps.0 ^ (1 << 21)));
                sent.insert(mover_host.row(mover).expect("hosted").version, at);
                tokio::time::sleep(interval).await;
            }
            // Let the last pushes arrive.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let (st1, c1) = { let st = b.statuses().await; let c = cpu_of(&st, &pids); (st, c) };
            let got = seen.lock().unwrap().clone();
            let mut lat = Vec::new();
            let mut last: BTreeMap<u64, f64> = BTreeMap::new();
            for (v, t) in &got {
                if let Some(at) = sent.get(v) {
                    let ms = t.duration_since(*at).as_secs_f64() * 1e3;
                    lat.push(ms);
                    let e = last.entry(*v).or_insert(0.0);
                    *e = e.max(ms);
                }
            }
            let delivered = lat.len();
            let missing = changes * s - delivered.min(changes * s);
            let lasts: Vec<f64> = last.values().copied().collect();
            let pushes: Vec<f64> = st0.iter().zip(&st1).filter_map(|(a, z)| Some((z.as_ref()?.dir_notifies_sent - a.as_ref()?.dir_notifies_sent) as f64 / changes as f64)).collect();
            let cpu: Vec<f64> = c0.iter().zip(&c1).map(|(a, z)| (z - a) * 1e3 / changes as f64).collect();
            let (ls, ll) = (summarize(&lat), summarize(&lasts));
            let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;
            b.raw(
                "push.csv",
                "subscribers,run,changes,delivered,missing,p50_ms,p95_ms,p99_ms,max_ms,last_p50_ms,last_p99_ms,pushes_per_change_per_server,cpu_ms_per_change_per_server",
                &format!("{s},{run},{changes},{delivered},{missing},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.4}", ls.p50, ls.p95, ls.p99, ls.max, ll.p50, ll.p99, mean(&pushes), mean(&cpu)),
            );
            if missing > 0 {
                eprintln!("run {run}: {missing} of {} deliveries missing", changes * s);
            }
            res.push([ls.p50, ls.p95, ls.p99, ll.p50, mean(&pushes), mean(&cpu)]);
        }
        let col = |i: usize| res.iter().map(|x| x[i]).collect::<Vec<f64>>();
        println!("| {s} | {} x {changes} | {} | {} | {} | {} | {} | {} |", b.runs, pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)), pm(&col(4)), pm(&col(5)));
        for t in tasks {
            t.abort();
        }
        drop(conns);
        // The servers end the subscriptions once the connections have closed (design log D144).
        b.wait_copies("the subscriptions to end", |st| st.dir_subscribers == 0).await;
    }
    mover_host.shutdown();
    b.drop_host(background).await;
}

// ---------------------------------------------------------------------------
// expiry: clients that never stop, so every expiry is a false one (design log D80, D144)
// ---------------------------------------------------------------------------

async fn expiry(b: &Bench, args: &Args) {
    let n: usize = args.num("clients", 1_000);
    let seconds: f64 = args.num("seconds", 60.0);
    let count: usize = args.num::<usize>("hosts", 1).clamp(1, n.max(1));
    let hosts = b.hosts(n, count, 8).await;
    if count > 1 {
        println!("{n} clients on {count} hosts, each with its own connection to every server");
    }
    println!("| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |");
    println!("|---|---|---|---|---|---|---|");
    let mut res: Vec<[f64; 4]> = Vec::new();
    let mut agreed = 0;
    // Shell commands run at the start and the end of each measured window: a fault on the clients'
    // link, and its end. The status is read before the fault and after its end, so that the
    // measurement itself does not cross the faulty link.
    let (during, after) = (args.get("during").map(str::to_string), args.get("after").map(str::to_string));
    let sh = |cmd: &Option<String>| {
        if let Some(c) = cmd {
            let ok = std::process::Command::new("sh").args(["-c", c]).status().map(|s| s.success()).unwrap_or(false);
            if !ok {
                eprintln!("command failed: {c}");
                std::process::exit(1);
            }
        }
    };
    for run in 1..=b.runs {
        let s0 = b.statuses().await;
        sh(&during);
        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
        sh(&after);
        // From the end of the fault until every copy holds every client again, with the same rows: up
        // to 120 s. A link that was lossy can stay silent for a while after it heals (TCP backs off).
        let healed = Instant::now();
        let mut s1 = b.statuses().await;
        let all_back = |st: &[Option<NodeStatus>]| {
            let up: Vec<&NodeStatus> = st.iter().flatten().collect();
            up.len() == b.nodes.len() && up.iter().all(|s| s.dir_rows == n as u64 && s.dir_hash == up[0].dir_hash)
        };
        while !all_back(&s1) && healed.elapsed() < Duration::from_secs(120) {
            tokio::time::sleep(Duration::from_millis(50)).await;
            s1 = b.statuses().await;
        }
        let agree = all_back(&s1);
        let recover_ms = healed.elapsed().as_secs_f64() * 1e3;
        let per: Vec<(f64, f64)> = s0.iter().zip(&s1).filter_map(|(a, z)| {
            let (a, z) = (a.as_ref()?, z.as_ref()?);
            Some(((z.dir.expired - a.dir.expired) as f64, (z.dir.added - a.dir.added) as f64))
        }).collect();
        let k = per.len().max(1) as f64;
        let expired = per.iter().map(|x| x.0).sum::<f64>() / k;
        let back = per.iter().map(|x| x.1).sum::<f64>() / k;
        b.raw(
            "expiry.csv",
            "clients,run,seconds,false_expiries_per_server,rows_back_per_server,agree,recover_ms",
            &format!("{n},{run},{seconds},{expired:.2},{back:.2},{},{recover_ms:.0}", agree as u8),
        );
        res.push([expired, expired / seconds * 60.0, back, recover_ms]);
        agreed += agree as usize;
        if !agree {
            let rows: Vec<u64> = s1.iter().flatten().map(|s| s.dir_rows).collect();
            eprintln!("run {run}: the copies still differ 120 s after the fault ended (rows {rows:?})");
        }
    }
    let col = |i: usize| res.iter().map(|x| x[i]).collect::<Vec<f64>>();
    println!("| {n} | {} x {seconds} | {} | {} | {} | {} | {agreed} of {} |", b.runs, pm(&col(0)), pm(&col(1)), pm(&col(2)), pm(&col(3)), b.runs);
    for h in hosts {
        h.shutdown();
    }
    b.wait_copies("the clients to leave", |s| s.dir_rows == 0).await;
}

#[tokio::main]
async fn main() {
    let args = Args::from_env();
    let mut nodes = args.list("nodes");
    if nodes.is_empty() {
        nodes = vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into(), "127.0.0.1:7003".into()];
    }
    let b =
        Bench { nodes, runs: args.num("runs", 5), heartbeat_ms: args.num("heartbeat-ms", 2_000), out: args.string("out", "results/dir-bench").into(), seed: args.num("seed", 1) };
    match args.positional.first().map(|s| s.as_str()) {
        Some("query") => query(&b, &args).await,
        Some("converge") => converge(&b, &args).await,
        Some("recover") => recover(&b, &args).await,
        Some("overhead") => overhead(&b, &args).await,
        Some("claim") => claim(&b, &args).await,
        Some("push") => push(&b, &args).await,
        Some("expiry") => expiry(&b, &args).await,
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_time_from_ps_in_both_formats() {
        let close = |t: &str, want: f64| (parse_cpu_time(t).unwrap() - want).abs() < 1e-9;
        assert!(close("0:01.25", 1.25), "macOS");
        assert!(close("01:02:03", 3_723.0), "Linux");
        assert!(close("1-00:00:01", 86_401.0), "Linux, over a day");
        assert_eq!(parse_cpu_time(""), None);
    }

    /// Every kind appears, one client in ten is a user, and every row passes the servers' input check.
    #[test]
    fn the_population_is_valid_and_mixed() {
        let mut rng = SplitMix64::new(1);
        let rows: Vec<Row> = (0..100).map(|i| population_row(i, i, &mut rng)).collect();
        assert!(rows.iter().all(|r| r.check().is_ok()));
        assert_eq!(rows.iter().filter(|r| r.role == Role::User).count(), 10);
        let kinds: std::collections::BTreeSet<_> = rows.iter().flat_map(|r| r.resources.iter().map(|it| format!("{:?}", it.kind))).collect();
        assert_eq!(kinds.len(), 10, "every kind");
    }
}
